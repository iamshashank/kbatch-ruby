# frozen_string_literal: true

require "securerandom"

module KBatch
  # Stateless Ruby Producer & Batch client.
  # WaterDrop (librdkafka) is initialized LAZILY on the first produce call so pure Ruby
  # pre-forked worker processes never spawn C producer threads unless #perform enqueues child jobs!
  class Client
    MAX_SCHEDULE_HORIZON_SEC = 14 * 86_400

    attr_reader :redis_pool, :rate_limit_redis_pool, :watcher, :telemetry

    def initialize(config: KBatch.config, producer: nil, redis_pool: nil, rate_limit_redis_pool: nil, watcher: nil, telemetry: nil)
      @config = config
      @producer = producer
      @prod_mutex = Mutex.new
      @redis_pool = redis_pool || ConnectionPool.new(size: config.redis_pool_size, timeout: 5) do
        Redis.new(url: config.redis_url)
      end
      @owns_rl_pool = false
      if rate_limit_redis_pool
        @rate_limit_redis_pool = rate_limit_redis_pool
      elsif config.rate_limit_redis_url && !config.rate_limit_redis_url.to_s.strip.empty?
        rl_url = config.rate_limit_redis_url.to_s.strip
        @rate_limit_redis_pool = ConnectionPool.new(size: config.rate_limit_redis_pool_size, timeout: 5) do
          Redis.new(url: rl_url)
        end
        @owns_rl_pool = true
      else
        @rate_limit_redis_pool = @redis_pool
      end
      @telemetry = telemetry || Telemetry.new(service_name: config.service_name, env: config.env)
      @watcher = watcher || RuntimeWatcher.new(@redis_pool, redis_url: config.redis_url)
    end

    def enqueue(job_type, args = {}, **opts)
      enqueue_many([{ job_type: job_type, args: args }.merge(opts)]).first
    end

    def enqueue_in(delay_sec, job_type, args = {}, **opts)
      enqueue(job_type, args, **opts, run_at: Time.now + delay_sec.to_f)
    end

    def enqueue_at(run_at_time, job_type, args = {}, **opts)
      enqueue(job_type, args, **opts, run_at: run_at_time)
    end

    def enqueue_many(items, batch_id: nil, seq_start: 1)
      return [] if items.nil? || items.empty?

      now = Time.now
      now_ms = (now.to_f * 1000).to_i
      tp, _ = @telemetry.current_or_new_traceparent

      @watcher.refresh_if_stale!
      envelopes = []
      results = Array.new(items.size) { {} }
      uniq_claims = [] # [idx, redis_key, job_id, ttl_sec, hex_fp]
      seen_uniq = {}
      encrypt_idx = {}

      items.each_with_index do |raw_item, i|
        jt = (raw_item[:job_type] || raw_item["job_type"]).to_s.strip
        raise ArgumentError, "job_type must not be empty" if jt.empty?

        args = Codec.stringify_deep(raw_item[:args] || raw_item["args"] || {})
        spec = @watcher.handler(jt) || Worker.registered_specs[jt] || {}

        rt = (raw_item[:runtime] || spec["runtime"] || (jt.include?("::") ? Keys::RUNTIME_RUBY : Keys::RUNTIME_GO)).to_s
        queue = Keys.sanitize_name(raw_item[:queue] || spec["queue"] || Keys::DEFAULT_QUEUE)
        prio = Integer(raw_item[:priority] || spec["priority"] || Keys::DEFAULT_PRIORITY)
        fair = (raw_item[:fairness] || spec["fairness"] || "").to_s
        tnt = (raw_item[:tenant_id] || raw_item[:tenant] || "").to_s
        max_att = Integer(raw_item[:max_attempts] || raw_item[:retries] || spec["max_attempts"] || 5)
        jid = (raw_item[:id] || SecureRandom.uuid).to_s

        run_at = raw_item[:run_at]
        run_at_ms = 0
        if run_at
          t = run_at.is_a?(Time) ? run_at : Time.at(run_at.to_f)
          if t > now
            raise ArgumentError, "run_at exceeds 14d max horizon" if (t - now) > MAX_SCHEDULE_HORIZON_SEC

            run_at_ms = (t.to_f * 1000).to_i
          end
        end

        exp_at = raw_item[:expire_at] || raw_item[:valid_till]
        exp_at_ms = exp_at ? ((exp_at.is_a?(Time) ? exp_at.to_f : exp_at.to_f) * 1000).to_i : 0

        raw_uniq = raw_item.key?(:uniq) ? raw_item[:uniq] : spec["uniq"]
        use_uniq = !!raw_uniq
        uniq_mode = (raw_item[:uniq_mode] || (raw_uniq.to_s == Keys::UNIQ_WHILE_EXECUTING ? Keys::UNIQ_WHILE_EXECUTING : spec["uniq_mode"]) || "").to_s
        use_uniq = true if uniq_mode == Keys::UNIQ_WHILE_EXECUTING
        uniq_ttl = Integer(raw_item[:uniq_ttl] || ((spec["uniq_ttl_ms"] || 86_400_000) / 1000))
        uniq_ttl = 86_400 if uniq_ttl <= 0

        env = {
          "v" => Keys::WIRE_VERSION,
          "id" => jid,
          "type" => jt,
          "rt" => rt,
          "q" => queue,
          "prio" => prio,
          "args" => args,
          "att" => 0,
          "max_att" => max_att,
          "enq_at" => now_ms,
          "tp" => tp
        }
        env["fair"] = fair unless fair.empty?
        env["tnt"] = tnt unless tnt.empty?
        env["bid"] = batch_id if batch_id && !batch_id.empty?
        env["run_at"] = run_at_ms if run_at_ms.positive?
        env["exp_at"] = exp_at_ms if exp_at_ms.positive?

        # Client middleware may mutate env or decline to yield (= skip this job).
        proceeded = false
        @config.client_middleware.invoke(env) { proceeded = true }
        envelopes << env
        results[i][:job_id] = env["id"]
        unless proceeded
          results[i][:skipped] = true
          next
        end
        jid = env["id"]
        args = env["args"]

        want_enc = raw_item.key?(:encrypt) ? !!raw_item[:encrypt] : !!spec["encrypt"]
        if want_enc
          raise ArgCrypt::NoKeys, "encrypted args requested but no keys configured (#{ArgCrypt::ENV_KEYS})" unless @config.crypt

          encrypt_idx[i] = true
        end

        if use_uniq
          raw16, hex_fp = Uniq.digest(jt, args) # plaintext args: dedupe must see the real args
          env["ufp"] = hex_fp
          if uniq_mode == Keys::UNIQ_WHILE_EXECUTING
            # 0 Redis bytes while queued on Kafka; claimed atomically right before worker #perform!
            env["um"] = Keys::UNIQ_WHILE_EXECUTING
            env["uttl"] = uniq_ttl
          else
            rkey = Uniq.redis_key_from_raw(raw16)
            if seen_uniq.key?(rkey)
              results[i][:deduped] = true
            else
              seen_uniq[rkey] = true
              uniq_claims << [i, rkey, jid, uniq_ttl]
            end
          end
        end
      end

      # Claim uniqueness locks in 500-item Redis pipelines (fail-open if Redis unreachable).
      unless uniq_claims.empty?
        uniq_claims.each_slice(500) do |slice|
          acquired = begin
            @redis_pool.with do |r|
              r.pipelined do |pipe|
                slice.each { |(_idx, rkey, jid, ttl)| pipe.set(rkey, Uniq.owner_token(jid), nx: true, ex: ttl) }
              end
            end
          rescue StandardError => e
            @telemetry.log_warn("uniq claim failed open", err: e.message)
            Array.new(slice.size, true)
          end

          slice.each_with_index do |(idx, _rkey, _jid, _ttl), k|
            unless acquired[k]
              results[idx][:deduped] = true
              @telemetry.inc_counter("kbatch.uniq.deduped", 1, job_type: envelopes[idx]["type"])
            end
          end
        end
      end

      messages = []
      msg_indices = []
      seq = seq_start

      envelopes.each_with_index do |env, i|
        next if results[i][:deduped] || results[i][:skipped]

        env["args"] = @config.crypt.encrypt(env["args"]) if encrypt_idx[i]
        if batch_id && !batch_id.empty?
          env["bseq"] = seq
          seq += 1
        end

        topic = resolve_topic(env, now_ms)
        results[i][:topic] = topic
        results[i][:deduped] = false
        key = env["tnt"].to_s.empty? ? env["id"] : env["tnt"]
        messages << { topic: topic, key: key, payload: Oj.dump(env, mode: :compat) }
        msg_indices << i
      end

      return results if messages.empty?

      errors = begin
        produce_messages_sync(messages)
      rescue StandardError => e
        Array.new(messages.size, e)
      end

      # Kafka rejected some records: spill them to the Redis callbacks outbox so the job is not lost.
      # The control plane forwards that outbox to the right job topic once Kafka recovers
      # (at-least-once: a produce that timed out but actually landed can run twice).
      spilled = @config.spill_to_redis ? spill_failed(messages, errors) : {}

      failed_uniq = []
      first_error = nil
      msg_indices.each_with_index do |idx, k|
        env = envelopes[idx]
        if spilled[k]
          results[idx][:spooled] = true
          @telemetry.inc_counter("kbatch.jobs.spooled", 1, queue: env["q"])
        elsif (err = errors[k])
          results[idx][:error] = err
          first_error ||= err
          failed_uniq << [env["ufp"], env["id"]] if env["ufp"] && env["um"] != Keys::UNIQ_WHILE_EXECUTING
        else
          @telemetry.inc_counter("kbatch.jobs.enqueued", 1, queue: env["q"], runtime: env["rt"])
        end
      end
      release_uniq_pairs(failed_uniq)
      raise ProduceError.new(results, first_error) if first_error

      results
    end

    # A result counts toward a batch once Kafka acknowledged it or it was durably spilled to the
    # Redis outbox (result[:spooled]).
    def self.delivered?(result)
      !result[:deduped] && !result[:skipped] && result[:topic] && !result[:error]
    end

    def resolve_topic(env, now_ms = (Time.now.to_f * 1000).to_i)
      return Keys.route_delayed_topic(env, now_ms) if env["run_at"].to_i > now_ms

      ft = Keys.fair_topic(env["fair"], env["rt"])
      return ft if ft

      Keys.jobs_topic(env["q"], env["rt"])
    end

    def close
      @watcher&.stop
      if @owns_rl_pool && @rate_limit_redis_pool
        @rate_limit_redis_pool.shutdown { |r| r.close rescue nil } rescue nil
      end
      @prod_mutex.synchronize do
        @producer&.close
        @producer = nil
      end
    end

    # ---------- Sidekiq-API-style state & operational helpers ----------

    def stats
      Stats.new(client: self)
    end

    def queues
      Queue.all(client: self)
    end

    def queue_names
      Queue.names(client: self)
    end

    def queue_counts
      Queue.counts(client: self)
    end

    def queue(name = Keys::DEFAULT_QUEUE)
      Queue.new(name, client: self)
    end

    def pause_queue(name, by: "ruby_api")
      queue(name).pause!(by: by)
    end

    def unpause_queue(name, by: "ruby_api")
      queue(name).unpause!(by: by)
    end
    alias resume_queue unpause_queue

    def queue_paused?(name)
      queue(name).paused?
    end

    def configure_queue(name, **opts)
      queue(name).configure!(**opts)
    end

    def purge_queue(name, wait: false, timeout: 30, by: "ruby_api")
      queue(name).purge!(wait: wait, timeout: timeout, by: by)
    end

    def create_batch(**opts, &block)
      Batch.create(**opts, client: self, &block)
    end

    def find_batch(batch_id)
      Batch.find(batch_id, client: self)
    end

    def batch_exists?(batch_id)
      Batch.exists?(batch_id, client: self)
    end

    def cancel_batch(batch_id)
      Batch.cancel!(batch_id, client: self)
    end

    def delete_batch(batch_id, by: "ruby_api")
      Batch.delete!(batch_id, by: by, client: self)
    end

    def batches(filter: :all)
      BatchSet.new(filter: filter, client: self)
    end

    def batch_counts
      Batch.counts(client: self)
    end

    def crons
      Cron.all(client: self)
    end

    def find_cron(name)
      Cron.find(name, client: self)
    end

    def upsert_cron(**opts)
      Cron.upsert(**opts, client: self)
    end
    alias create_cron upsert_cron

    def enable_cron(name, by: "ruby_api")
      Cron.enable!(name, by: by, client: self)
    end

    def disable_cron(name, by: "ruby_api")
      Cron.disable!(name, by: by, client: self)
    end

    def delete_cron(name, by: "ruby_api")
      Cron.delete!(name, by: by, client: self)
    end

    def trigger_cron(name, wait: false, timeout: 15, by: "ruby_api")
      Cron.trigger!(name, wait: wait, timeout: timeout, by: by, client: self)
    end

    def scheduled(kind: :all)
      ScheduledSet.new(kind: kind, client: self)
    end

    def retries
      RetrySet.new(client: self)
    end

    def dead
      DeadSet.new(client: self)
    end

    def processes
      ProcessSet.new(client: self)
    end

    def work
      WorkSet.new(client: self)
    end

    def tenants
      Tenants.all(client: self)
    end

    def pause_tenant(tenant_id, by: "ruby_api")
      Tenants.pause!(tenant_id, by: by, client: self)
    end

    def unpause_tenant(tenant_id, by: "ruby_api")
      Tenants.unpause!(tenant_id, by: by, client: self)
    end

    def set_tenant_weight(tenant_id, weight: :keep, max_in_flight: :keep, by: "ruby_api")
      Tenants.set_weight!(tenant_id, weight: weight, max_in_flight: max_in_flight, by: by, client: self)
    end

    def handlers
      Handlers.all(client: self)
    end

    def health
      Web::Queries.new(@redis_pool).health
    end

    def audit_log(limit = 100)
      AuditLog.recent(limit, client: self)
    end

    def wait_for_op(command_id, timeout: 30)
      Ops.wait(command_id, timeout: timeout, client: self)
    end

    private

    # Pushes the payloads of failed produces onto kb:outbox:callbacks via atomic spill_outbox.lua,
    # enforcing @config.max_spill_size (default 100,000) so a prolonged Kafka outage never exhausts
    # Redis coordinator memory. Returns { message_index => true } for accepted items.
    def spill_failed(messages, errors)
      failed = errors.each_index.select { |k| errors[k] }
      return {} if failed.empty?

      max_len = Integer(@config.max_spill_size || 100_000)
      return {} if max_len <= 0

      payloads = failed.map { |k| messages[k][:payload] }
      ok = {}

      @redis_pool.with do |r|
        if r.respond_to?(:evalsha)
          accepted = LuaScripts.eval_script(
            r, :spill_outbox,
            keys: [Keys::KEY_OUTBOX_CALLBACKS, Keys::KEY_STATS_TOTAL],
            argv: [max_len, *payloads]
          ).to_i
          failed.first(accepted).each { |k| ok[k] = true }
          if accepted < failed.size
            @telemetry.log_warn("spill outbox reached max_spill_size", max_spill_size: max_len, rejected: failed.size - accepted)
          end
        else
          replies = r.pipelined do |pipe|
            failed.each { |k| pipe.rpush(Keys::KEY_OUTBOX_CALLBACKS, messages[k][:payload]) }
          end
          failed.each_with_index { |k, n| ok[k] = true if replies[n].is_a?(Integer) }
          r.hincrby(Keys::KEY_STATS_TOTAL, "spooled", ok.size) unless ok.empty?
        end
      end
      ok
    rescue StandardError => e
      @telemetry.log_warn("spill to redis outbox failed", err: e.message)
      {}
    end

    def release_uniq_pairs(pairs)
      return if pairs.empty?

      @redis_pool.with do |r|
        r.pipelined do |pipe|
          pairs.each do |(hex_fp, jid)|
            rkey = Uniq.redis_key_from_hex(hex_fp)
            pipe.eval(Uniq::RELEASE_LUA, keys: [rkey], argv: [Uniq.owner_token(jid), jid]) if rkey
          end
        end
      end
    rescue StandardError
      nil
    end

    # Returns one entry per message: nil when Kafka acknowledged it, otherwise the error.
    def produce_messages_sync(messages)
      prod = ensure_producer
      errors = Array.new(messages.size)
      messages.each_slice(500).with_index do |chunk, ci|
        base = ci * 500
        if prod.respond_to?(:produce_many_async)
          handles = begin
            prod.produce_many_async(chunk)
          rescue StandardError => e
            dispatched = e.respond_to?(:dispatched) ? Array(e.dispatched) : []
            (dispatched.size...chunk.size).each { |k| errors[base + k] = e }
            dispatched
          end
          handles.each_with_index do |h, k|
            h.wait
          rescue StandardError => e
            errors[base + k] = e
          end
        elsif prod.respond_to?(:produce_many_sync)
          begin
            prod.produce_many_sync(chunk)
          rescue StandardError => e
            chunk.each_index { |k| errors[base + k] = e }
          end
        else
          chunk.each_with_index do |m, k|
            prod.produce_sync(**m)
          rescue StandardError => e
            errors[base + k] = e
          end
        end
      end
      errors
    end

    def ensure_producer
      return @producer if @producer

      @prod_mutex.synchronize do
        return @producer if @producer

        require "waterdrop"
        @producer = WaterDrop::Producer.new do |cfg|
          cfg.kafka = {
            "bootstrap.servers": @config.brokers.join(","),
            "request.required.acks": -1,
            "compression.codec": "lz4",
            "partitioner": "murmur2_random"
          }
        end
        @producer
      end
    end
  end
end
