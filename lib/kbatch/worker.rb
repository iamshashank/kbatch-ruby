# frozen_string_literal: true

require "etc"
require "securerandom"
require "socket"
require "timeout"

module KBatch
  # Mixin for Rails / Ruby background workers (zero YAML manifests!).
  #
  #   class Orders::SyncWorker
  #     include KBatch::Worker
  #     kbatch_options queue: :default, fairness: :time, retries: 5, uniq: true
  #
  #     def perform(args)
  #       ...
  #     end
  #   end
  module Worker
    @registry_mutex = Mutex.new
    @registered_classes = {}
    @registered_specs = {}

    class << self
      # Deterministic part of the retry delay: min(24h, 5s + attempt^4).
      def backoff_base(attempt)
        [5.0 + ([attempt.to_i, 1].max**4), 86_400.0].min
      end

      # backoff_base plus Sidekiq-style jitter, rand(0..9) * (attempt + 1) seconds, so jobs that
      # failed together (a downstream outage) do not all retry in the same second.
      def compute_backoff(attempt)
        a = [attempt.to_i, 1].max
        [backoff_base(a) + (rand(10) * (a + 1)), 86_400.0].min
      end

      def included(base)
        base.extend(ClassMethods)
        register_class(base.name, base) if base.name
      end

      def register_class(job_type, klass, opts = {})
        return if job_type.to_s.strip.empty?

        jt = job_type.to_s
        raw_uniq = opts[:uniq]
        uniq_mode = (opts[:uniq_mode] || (raw_uniq.to_s == Keys::UNIQ_WHILE_EXECUTING ? Keys::UNIQ_WHILE_EXECUTING : "")).to_s
        use_uniq = !!raw_uniq || uniq_mode == Keys::UNIQ_WHILE_EXECUTING
        uniq_mode = Keys::UNIQ_UNTIL_EXECUTED if use_uniq && uniq_mode.empty?
        spec = {
          "job_type" => jt,
          "runtime" => Keys::RUNTIME_RUBY,
          "queue" => Keys.sanitize_name(opts[:queue] || Keys::DEFAULT_QUEUE),
          "priority" => Integer(opts[:priority] || Keys::DEFAULT_PRIORITY),
          "fairness" => (opts[:fairness] || "").to_s,
          "max_attempts" => Integer(opts[:retries] || opts[:max_attempts] || 5),
          "uniq" => use_uniq,
          "encrypt" => !!opts[:encrypt],
          "uniq_ttl_ms" => Integer((opts[:uniq_ttl] || 86_400).to_f * 1000),
          "timeout_ms" => Integer((opts[:timeout] || 180).to_f * 1000),
          "updated_at_ms" => (Time.now.to_f * 1000).to_i
        }
        spec["uniq_mode"] = uniq_mode unless uniq_mode.empty?
        @registry_mutex.synchronize do
          @registered_classes[jt] = klass
          @registered_specs[jt] = spec
        end
      end

      def registered_classes
        @registry_mutex.synchronize { @registered_classes.dup }
      end

      def registered_specs
        @registry_mutex.synchronize { @registered_specs.dup }
      end

      def publish_specs_to_redis!(redis_pool)
        specs = registered_specs
        return if specs.empty?

        now_ms = (Time.now.to_f * 1000).to_i
        flat = []
        specs.each do |jt, sp|
          sp_copy = sp.merge("updated_at_ms" => now_ms)
          flat << jt << Oj.dump(sp_copy, mode: :compat)
        end
        redis_pool.with do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_HANDLERS, *flat)
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "handlers")
          end
        end
      end
    end

    module ClassMethods
      def kbatch_options(**opts)
        @kbatch_opts = opts
        jt = (opts[:job_type] || name).to_s
        Worker.register_class(jt, self, opts)
      end

      def kbatch_opts
        @kbatch_opts || {}
      end

      def perform_async(args = {}, **opts)
        jt = (kbatch_opts[:job_type] || name).to_s
        KBatch.client.enqueue(jt, args, **opts)
      end

      def perform_in(delay_sec, args = {}, **opts)
        jt = (kbatch_opts[:job_type] || name).to_s
        KBatch.client.enqueue_in(delay_sec, jt, args, **opts)
      end
    end

    attr_accessor :kbatch_envelope

    def job_id
      kbatch_envelope&.dig("id")
    end

    def batch_id
      kbatch_envelope&.dig("bid")
    end

    def tenant_id
      kbatch_envelope&.dig("tnt")
    end

    def attempt
      kbatch_envelope&.dig("att").to_i
    end

    # Multi-threaded Redis worker engine running inside one OS process (spawned N times by Supervisor).
    class Engine
      RUNNING_TTL_SEC  = 21 * 86_400 # > 14d schedule horizon + retry backoff
      FINISHED_TTL_SEC = 86_400

      def initialize(config: KBatch.config, redis_pool: nil, watcher: nil, telemetry: nil, worker_id: nil)
        @config = config
        @worker_id = worker_id || "ruby:#{Socket.gethostname}:#{Process.pid}:#{SecureRandom.hex(4)}"
        @redis_pool = redis_pool || ConnectionPool.new(size: [config.concurrency + 6, config.redis_pool_size].max, timeout: 5) do
          Redis.new(url: config.redis_url)
        end
        @telemetry = telemetry || Telemetry.new(service_name: config.service_name, env: config.env)
        @watcher = watcher || RuntimeWatcher.new(@redis_pool, redis_url: config.redis_url)
        @busy = 0
        @busy_mu = Mutex.new
        @inflight = {}
        @inf_mu = Mutex.new
        @ack_buf = []
        @ack_mu = Mutex.new
        @stopping = false
        @bg_stop = false # background loops (lease renewal, acks, heartbeat) outlive @stopping until drained
        @quiet = false
      end

      # Stops fetching new jobs while in-flight jobs keep running and keep their leases renewed
      # (Sidekiq's TSTP). Use it at the start of a rolling restart, then #stop! once drained.
      def quiet!
        @quiet = true
      end

      def resume!
        @quiet = false
      end

      def quiet?
        @quiet
      end

      # Jobs currently leased by this engine (checked out, running or waiting for a thread).
      def inflight_count
        busy_count
      end

      # Executes one polling & processing pass (great for deterministic RSpec tests and main loop!).
      def drain_once
        return 0 if @quiet

        idle_slots = @config.concurrency - busy_count
        return 0 if idle_slots <= 0

        pull_n = [idle_slots * [@config.prefetch, 1].max, 32].min
        now_ms = (Time.now.to_f * 1000).to_i
        lease_ms = (@config.lease_ttl_sec * 1000).to_i

        argv = [
          Keys::RUNTIME_RUBY,
          @worker_id,
          pull_n,
          lease_ms,
          now_ms,
          1.0,
          @config.global_fair_budget,
          0,
          @watcher.weight_sum_hint
        ]
        (@config.queues || []).each { |q| argv << q.to_s }

        raw = @redis_pool.with do |r|
          LuaScripts.eval_script(
            r, :checkout,
            keys: [
              Keys::KEY_ACTIVE_QUEUES_SET,
              Keys::KEY_CFG_PAUSED_QUEUES,
              Keys::KEY_CFG_PAUSED_TENANTS,
              Keys::KEY_CFG_TENANT_WEIGHTS,
              Keys::KEY_CFG_TENANT_CAPS,
              Keys::KEY_LEASES_ZSET,
              Keys::KEY_FENCE_SEQ
            ],
            argv: argv
          )
        end
        return 0 if raw.nil? || raw.empty?

        jobs = []
        i = 0
        while i + 2 < raw.size
          jobs << { job_id: raw[i], fence: raw[i + 1], payload: raw[i + 2] }
          i += 3
        end
        jobs.each { |j| register_inflight(j[:job_id], j[:fence]) }
        # Slots are reserved at checkout (released after execution) so queued-but-not-started
        # jobs count as busy and this pod never leases more than it can run.
        inc_busy(jobs.size)
        jobs
      end

      def run
        @stopping = false
        @bg_stop = false
        @watcher.start
        Worker.publish_specs_to_redis!(@redis_pool) rescue nil

        work_q = ::Thread::Queue.new
        workers = Array.new(@config.concurrency) do
          Thread.new do
            while (item = work_q.pop)
              break if item == :stop

              begin
                execute_checked_out(item)
              rescue Exception => e # rubocop:disable Lint/RescueException
                @telemetry.log_error("worker thread survived fatal job error", job_id: item[:job_id], err: "#{e.class}: #{e.message}")
              ensure
                inc_busy(-1)
              end
            end
          end
        end

        ack_thread = Thread.new { ack_flush_loop }
        bg_threads = [
          Thread.new { renew_loop },
          Thread.new { heartbeat_loop }
        ]

        until @stopping
          res = begin
            drain_once
          rescue StandardError => e
            @telemetry.log_warn("worker checkout error", err: e.message)
            sleep(0.1)
            0
          end

          if res.is_a?(Array) && !res.empty?
            res.each { |item| work_q << item }
          else
            sleep(0.025)
          end
        end

        @config.concurrency.times { work_q << :stop }
        drain_workers(workers)
        # Lease renewal, heartbeats and the ack flusher keep running through the whole drain
        # (a long job must not lose its lease after TERM); only now do they stop. The ack thread
        # exits on @bg_stop; never kill it mid-EVALSHA.
        @bg_stop = true
        ack_thread.join(5)
        bg_threads.each(&:kill)
        begin
          flush_acks_now!
        rescue StandardError => e
          @telemetry.log_error("final ack flush failed; unacked leases will be reclaimed", err: e.message)
        end
        @redis_pool.with { |r| r.del("#{Keys::KEY_LIVE_WORKER_PREFIX}#{@worker_id}") } rescue nil
        @watcher.stop
      end

      def stop!
        @stopping = true
      end

      def process_sync_once!
        Worker.publish_specs_to_redis!(@redis_pool) rescue nil
        items = drain_once
        return 0 unless items.is_a?(Array) && !items.empty?

        items.each do |it|
          execute_checked_out(it)
        ensure
          inc_busy(-1)
        end
        flush_acks_now!
        items.size
      end

      def flush_acks_now!
        loop do
          chunk = @ack_mu.synchronize do
            return if @ack_buf.empty?

            @ack_buf.shift(32)
          end

          now = Time.now
          now_ms = (now.to_f * 1000).to_i.to_s
          min_epoch = (now.to_i / 60).to_s
          argv = [now_ms, min_epoch, "1", RUNNING_TTL_SEC, FINISHED_TTL_SEC]

          chunk.each do |it|
            ukey = Uniq.format_ack_arg(it[:ufp], it[:job_id], it[:um])
            argv.concat([
              it[:job_id],
              it[:fence],
              it[:status],
              it[:dur_ms] || 1,
              ukey,
              it[:outbox] || "",
              it[:bid] || "",
              it[:bseq] || 0
            ])
          end

          begin
            @redis_pool.with do |r|
              LuaScripts.eval_script(
                r, :ack,
                keys: [
                  Keys::KEY_LEASES_ZSET,
                  Keys::KEY_CFG_TENANT_WEIGHTS,
                  Keys::KEY_BATCH_INDEX_RUN,
                  Keys::KEY_BATCH_INDEX_DONE,
                  Keys::KEY_BATCH_COUNTS,
                  Keys::KEY_OUTBOX_CALLBACKS,
                  Keys::KEY_OUTBOX_DELAYED,
                  Keys::KEY_OUTBOX_DLT
                ],
                argv: argv
              )
            end
          rescue StandardError
            # Put the chunk back in front so a Redis blip never drops retries / DLT records.
            @ack_mu.synchronize { @ack_buf.unshift(*chunk) }
            raise
          end
        end
      end

      private

      def execute_checked_out(item)
        jid = item[:job_id]
        fence = item[:fence]
        env = Codec.load_json(item[:payload])
        env["id"] = jid if env.is_a?(Hash)
        now_ms = (Time.now.to_f * 1000).to_i

        if env["bid"] && @watcher.batch_cancelled?(env["bid"])
          enqueue_ack(job_id: jid, fence: fence, status: "ok", ufp: env["ufp"], um: env["um"], bid: env["bid"], bseq: env["bseq"])
          return
        end

        # Like Sidekiq Pro expiring jobs: skipped, no DLT entry, settled as a batch SUCCESS.
        if env["exp_at"].to_i.positive? && now_ms > env["exp_at"].to_i
          @telemetry.inc_counter("kbatch.jobs.processed", 1, queue: env["q"], status: "expired")
          enqueue_ack(job_id: jid, fence: fence, status: "expired", ufp: env["ufp"], um: env["um"], bid: env["bid"], bseq: env["bseq"])
          return
        end

        klass = resolve_worker_class(env["type"])
        unless klass
          dlt = build_dlt(env, "unregistered_handler", "NameError", "unregistered Ruby worker #{env['type']}", nil)
          enqueue_ack(job_id: jid, fence: fence, status: "dlt", ufp: env["ufp"], um: env["um"], outbox: dlt, bid: env["bid"], bseq: env["bseq"])
          return
        end

        if env["um"] == Keys::UNIQ_WHILE_EXECUTING && !env["ufp"].to_s.empty?
          unless acquire_exec_uniq(env["type"], env["ufp"], jid, env["uttl"].to_i)
            @telemetry.inc_counter("kbatch.uniq.deduped", 1, job_type: env["type"])
            enqueue_ack(job_id: jid, fence: fence, status: "ok", ufp: env["ufp"], um: env["um"], bid: env["bid"], bseq: env["bseq"])
            return
          end
        end

        start_mono = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        @telemetry.trace_perform(env) do |_trace_id|
          worker_instance = klass.new
          @config.server_middleware.invoke(worker_instance, env) do
            run_env = env
            if ArgCrypt.encrypted?(env["args"])
              # Decrypt only for the job: middleware (logging!) and the retry / DLT envelopes built
              # from env keep the encrypted form.
              crypt = @config.crypt or raise ArgCrypt::NoKeys, "job args are encrypted but no keys are configured (#{ArgCrypt::ENV_KEYS})"
              run_env = env.merge("args" => crypt.decrypt(env["args"]))
            end
            worker_instance.kbatch_envelope = run_env if worker_instance.respond_to?(:kbatch_envelope=)
            worker_instance.perform(run_env["args"] || {})
          end
        end

        dur_ms = [((Process.clock_gettime(Process::CLOCK_MONOTONIC) - start_mono) * 1000).to_i, 1].max
        @telemetry.inc_counter("kbatch.jobs.processed", 1, queue: env["q"], status: "ok")
        @telemetry.observe_histogram("kbatch.jobs.duration_ms", dur_ms, job_type: env["type"], queue: env["q"])
        enqueue_ack(job_id: jid, fence: fence, status: "ok", dur_ms: dur_ms, ufp: env["ufp"], um: env["um"], bid: env["bid"], bseq: env["bseq"])
      rescue StandardError, ScriptError, SystemStackError, NoMemoryError => e
        dur_ms = start_mono ? [((Process.clock_gettime(Process::CLOCK_MONOTONIC) - start_mono) * 1000).to_i, 1].max : 1
        handle_failure(jid, fence, env, e, dur_ms)
      ensure
        unregister_inflight(jid)
      end

      def handle_failure(jid, fence, env, err, dur_ms)
        unless env.is_a?(Hash)
          dlt = Oj.dump({ "id" => jid, "reason" => "corrupt_envelope", "failed_at_ms" => (Time.now.to_f * 1000).to_i, "error_message" => err.message }, mode: :compat)
          enqueue_ack(job_id: jid, fence: fence, status: "dlt", outbox: dlt)
          return
        end

        # A rate limiter said "not yet": put the job back without consuming an attempt. After
        # MAX_RESCHEDULES the over-limit error falls through and counts as an ordinary failure.
        if err.is_a?(OverLimitError) && env["rs"].to_i < RateLimit::MAX_RESCHEDULES
          delay = [err.retry_in, 1.0].max
          delay += [env["rs"].to_i * 2.0, 30.0].min if err.poll?
          delay += rand * ((delay / 4.0) + 0.5)
          re = env.merge(
            "rs" => env["rs"].to_i + 1,
            "run_at" => ((Time.now.to_f + delay) * 1000).to_i,
            "err" => err.message,
            "err_cls" => "KBatch::OverLimitError"
          )
          @telemetry.inc_counter("kbatch.jobs.processed", 1, queue: env["q"], status: "resched")
          enqueue_ack(job_id: jid, fence: fence, status: "resched", dur_ms: dur_ms, ufp: env["ufp"], um: env["um"], outbox: Oj.dump(re, mode: :compat), bid: env["bid"], bseq: env["bseq"])
          return
        end

        next_att = env["att"].to_i + 1
        permanent = err.is_a?(PermanentError)

        if permanent || next_att > env["max_att"].to_i
          reason = permanent ? "permanent_error" : "retries_exhausted"
          dlt = build_dlt(env, reason, err.class.name, err.message, err.backtrace&.first(20)&.join("\n"))
          @telemetry.inc_counter("kbatch.jobs.processed", 1, queue: env["q"], status: "dlt")
          enqueue_ack(job_id: jid, fence: fence, status: "dlt", dur_ms: dur_ms, ufp: env["ufp"], um: env["um"], outbox: dlt, bid: env["bid"], bseq: env["bseq"])
        else
          delay_sec = err.is_a?(RetryAfterError) ? err.delay_sec : Worker.compute_backoff(next_att)
          retry_env = env.merge(
            "att" => next_att,
            "run_at" => ((Time.now.to_f + delay_sec) * 1000).to_i,
            "err" => err.message,
            "err_cls" => err.class.name
          )
          @telemetry.inc_counter("kbatch.jobs.processed", 1, queue: env["q"], status: "retry")
          enqueue_ack(job_id: jid, fence: fence, status: "retry", dur_ms: dur_ms, ufp: env["ufp"], um: env["um"], outbox: Oj.dump(retry_env, mode: :compat), bid: env["bid"], bseq: env["bseq"])
        end
      end

      def acquire_exec_uniq(job_type, hex_fp, job_id, ttl_sec)
        rkey = Uniq.redis_key_from_hex(hex_fp)
        return true unless rkey

        min_ttl = [@config.lease_ttl_sec.to_i + 30, 210].max
        ttl = [ttl_sec.to_i, min_ttl].max
        res = @redis_pool.with do |r|
          LuaScripts.eval_script(
            r, :acquire_uniq,
            keys: [rkey],
            argv: [Uniq.owner_token(job_id), ttl, job_id]
          )
        end
        res.to_i == 1
      rescue StandardError => e
        @telemetry.log_warn("while_executing uniq claim failed open", job_type: job_type, err: e.message)
        true
      end

      def build_dlt(env, reason, err_cls, err_msg, bt)
        Oj.dump({
          "id" => env["id"],
          "reason" => reason,
          "failed_at_ms" => (Time.now.to_f * 1000).to_i,
          "error_class" => err_cls,
          "error_message" => err_msg,
          "backtrace" => bt,
          "envelope" => env
        }, mode: :compat)
      end

      def resolve_worker_class(job_type)
        klass = Worker.registered_classes[job_type.to_s]
        return klass if klass

        Object.const_get(job_type.to_s)
      rescue NameError
        nil
      end

      def enqueue_ack(item)
        flush_now = false
        @ack_mu.synchronize do
          @ack_buf << item
          flush_now = @ack_buf.size >= 32
        end
        return unless flush_now

        begin
          flush_acks_now!
        rescue StandardError => e
          # The buffered acks stay queued; the flush loop retries them.
          @telemetry.log_warn("inline ack flush failed", err: e.message)
        end
      end

      def ack_flush_loop
        until @bg_stop
          sleep(0.05)
          begin
            flush_acks_now!
          rescue StandardError => e
            @telemetry.log_warn("ack flush failed; will retry", err: e.message)
            sleep(0.2)
          end
        end
      end

      def renew_loop
        interval = [@config.lease_ttl_sec / 3.0, 1.0].max
        until @bg_stop
          sleep(interval)
          pairs = @inf_mu.synchronize { @inflight.to_a }
          next if pairs.empty?

          exp_ms = ((Time.now.to_f + @config.lease_ttl_sec) * 1000).to_i
          argv = [exp_ms]
          pairs.each { |(jid, f)| argv << jid << f }
          @redis_pool.with { |r| LuaScripts.eval_script(r, :renew, keys: [Keys::KEY_LEASES_ZSET], argv: argv) } rescue nil
        end
      end

      def heartbeat_loop
        started_ms = (Time.now.to_f * 1000).to_i
        until @bg_stop
          hb = Oj.dump({
            "worker_id" => @worker_id,
            "runtime" => Keys::RUNTIME_RUBY,
            "hostname" => Socket.gethostname,
            "pid" => Process.pid,
            "busy_slots" => busy_count,
            "total_slots" => @config.concurrency,
            "queues" => @config.queues,
            "quiet" => @quiet,
            "started_ms" => started_ms,
            "updated_ms" => (Time.now.to_f * 1000).to_i
          }, mode: :compat)
          @redis_pool.with { |r| r.set("#{Keys::KEY_LIVE_WORKER_PREFIX}#{@worker_id}", hb, ex: 60) } rescue nil
          sleep(15)
        end
      end

      def busy_count
        @busy_mu.synchronize { @busy }
      end

      # Waits for the worker threads to finish their jobs. drain_timeout_sec: 0 means the default
      # 30s, negative means wait for every job however long it takes.
      def drain_workers(workers)
        limit = @config.drain_timeout_sec.to_f
        limit = 30.0 if limit.zero?
        if limit.negative?
          workers.each(&:join)
          return
        end

        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + limit
        workers.each do |t|
          left = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          t.join([left, 0].max)
        end
        return unless workers.any?(&:alive?)

        @telemetry.log_warn("drain timeout reached; unfinished leases will be reclaimed", seconds: limit)
      end

      def inc_busy(delta)
        @busy_mu.synchronize { @busy += delta }
      end

      def register_inflight(jid, fence)
        @inf_mu.synchronize { @inflight[jid] = fence }
      end

      def unregister_inflight(jid)
        @inf_mu.synchronize { @inflight.delete(jid) }
      end
    end
  end
end
