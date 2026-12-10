# frozen_string_literal: true

require "securerandom"

module KBatch
  # Sidekiq-Enterprise-compatible distributed Batch supporting mixed Ruby + Go jobs.
  class Batch
    RUNNING_TTL_SEC  = 21 * 86_400 # > 14d schedule horizon + retry backoff
    FINISHED_TTL_SEC = 86_400
    CANCEL_KEEP_MS   = 48 * 3_600 * 1_000
    ALL_INDEX_MAX    = 200_000

    # Hash-compatible read model for batch state: supports both `status[:status]` (Hash access)
    # and Sidekiq::Batch::Status-style predicate/attribute methods (`status.complete?`, etc.).
    class Status
      attr_reader :data

      def initialize(raw_hash)
        @data = {
          id: raw_hash["id"].to_s,
          description: raw_hash["description"].to_s,
          status: raw_hash["status"].to_s,
          total_jobs: raw_hash["total_jobs"].to_i,
          touched_count: raw_hash["touched_count"].to_i,
          completed_count: raw_hash["completed_count"].to_i,
          failed_count: raw_hash["failed_count"].to_i,
          created_at_ms: raw_hash["created_at_ms"].to_i,
          locked_at_ms: raw_hash["locked_at_ms"].to_i,
          finished_at_ms: raw_hash["finished_at_ms"].to_i,
          death_cb_at_ms: raw_hash["death_cb_at"].to_i
        }.freeze
      end

      def [](key)
        @data[key.to_sym]
      end

      def dig(*keys)
        first, *rest = keys
        val = self[first]
        rest.empty? || val.nil? ? val : val.dig(*rest)
      end

      def slice(*keys)
        keys.each_with_object({}) { |k, out| out[k] = self[k] }
      end

      def to_h
        @data.dup
      end

      def ==(other)
        other.is_a?(Status) ? @data == other.data : @data == other
      end

      def id = @data[:id]
      def description = @data[:description]
      def status = @data[:status]
      def total_jobs = @data[:total_jobs]
      def touched_count = @data[:touched_count]
      def completed_count = @data[:completed_count]
      def failed_count = @data[:failed_count]
      def created_at_ms = @data[:created_at_ms]
      def locked_at_ms = @data[:locked_at_ms]
      def finished_at_ms = @data[:finished_at_ms]

      def pending_count
        [@data[:total_jobs] - @data[:completed_count] - @data[:failed_count], 0].max
      end

      def progress
        return 1.0 if @data[:total_jobs] <= 0 && sealed?
        return 0.0 if @data[:total_jobs] <= 0

        ((@data[:completed_count] + @data[:failed_count]).to_f / @data[:total_jobs]).clamp(0.0, 1.0)
      end

      def running? = @data[:status] == "running"
      def success? = @data[:status] == "success"
      def complete? = @data[:status] == "complete" || @data[:status] == "success"
      def cancelled? = @data[:status] == "cancelled"
      def failures? = @data[:failed_count].positive?
      def sealed? = @data[:locked_at_ms].positive?
      def death_fired? = @data[:death_cb_at_ms].positive?

      def created_at = @data[:created_at_ms].positive? ? Time.at(@data[:created_at_ms] / 1000.0) : nil
      def locked_at = @data[:locked_at_ms].positive? ? Time.at(@data[:locked_at_ms] / 1000.0) : nil
      def finished_at = @data[:finished_at_ms].positive? ? Time.at(@data[:finished_at_ms] / 1000.0) : nil
    end

    attr_reader :id, :client

    # on_death fires once, as soon as the FIRST job of the batch is dead-lettered (Sidekiq Pro's :death),
    # without waiting for the rest of the batch. Expired jobs count as successes and never trigger it.
    # If a block is passed, yields the new batch and automatically seals it on block return.
    def self.create(description: "", on_complete: nil, on_success: nil, on_death: nil, id: nil, client: KBatch.client, &block)
      bid = (id || "b_#{SecureRandom.uuid}").to_s
      now_ms = (Time.now.to_f * 1000).to_i

      comp_json = build_callback_json(bid, "complete", on_complete, client)
      succ_json = build_callback_json(bid, "success", on_success, client)
      death_json = build_callback_json(bid, "death", on_death, client)

      created = client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :create_batch,
          keys: [
            Keys.batch_key(bid),
            Keys::KEY_BATCH_INDEX_ALL,
            Keys::KEY_BATCH_INDEX_RUN,
            Keys::KEY_BATCH_COUNTS
          ],
          argv: [bid, description.to_s, now_ms, RUNNING_TTL_SEC, ALL_INDEX_MAX, comp_json, succ_json, death_json]
        )
      end

      client.telemetry.inc_counter("kbatch.batches.created", 1) if created.to_i == 1
      batch = new(bid, client: client)
      batch.jobs(&block) if block
      batch
    end

    def self.find(batch_id, client: KBatch.client)
      b = new(batch_id, client: client)
      b.status # raises BatchNotFoundError if absent
      b
    end

    def self.exists?(batch_id, client: KBatch.client)
      bid = batch_id.to_s.strip
      return false if bid.empty?

      client.redis_pool.with { |r| r.exists?(Keys.batch_key(bid)) }
    end

    def self.counts(client: KBatch.client)
      raw = client.redis_pool.with { |r| r.hgetall(Keys::KEY_BATCH_COUNTS) } || {}
      {
        running: [raw["running"].to_i, 0].max,
        success: [raw["success"].to_i, 0].max,
        complete: [raw["complete"].to_i, 0].max,
        cancelled: [raw["cancelled"].to_i, 0].max
      }
    end

    def self.list(filter: :all, offset: 0, limit: 50, client: KBatch.client)
      BatchSet.new(filter: filter, client: client).page(offset: offset, limit: limit)
    end

    def self.cancel!(batch_id, client: KBatch.client)
      bid = batch_id.to_s.strip
      raise ArgumentError, "batch_id must not be empty" if bid.empty?

      client.watcher.mark_cancelled_local(bid)
      now_ms = (Time.now.to_f * 1000).to_i
      res = client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :cancel_batch,
          keys: [
            Keys.batch_key(bid),
            Keys::KEY_BATCH_INDEX_RUN,
            Keys::KEY_BATCH_INDEX_DONE,
            Keys::KEY_BATCH_CANCELLED,
            Keys::KEY_BATCH_COUNTS
          ],
          argv: [bid, now_ms, Keys::CHANNEL_CONFIG_CHANGED, FINISHED_TTL_SEC]
        )
      end
      res.to_i == 1
    end

    # Atomically deletes a batch and its bitmaps, adjusts kb:b:counts without drift, and records
    # a cancellation tombstone if the batch was still running so queued Kafka jobs skip execution.
    def self.delete!(batch_id, by: "ruby_api", client: KBatch.client)
      bid = batch_id.to_s.strip
      raise ArgumentError, "batch_id must not be empty" if bid.empty?

      client.watcher.mark_cancelled_local(bid)
      now_ms = (Time.now.to_f * 1000).to_i
      audit_json = Oj.dump({
        "op" => "delete_batch",
        "params" => { "batch_id" => bid },
        "by" => by.to_s[0, 200],
        "requested_ms" => now_ms,
        "result" => { "ok" => true }
      }, mode: :compat)

      res = client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :delete_batch,
          keys: [
            Keys.batch_key(bid),
            Keys.batch_seq_key(bid),
            Keys.batch_touchbit_key(bid),
            Keys.batch_okbit_key(bid),
            Keys.batch_failbit_key(bid),
            Keys::KEY_BATCH_INDEX_ALL,
            Keys::KEY_BATCH_INDEX_RUN,
            Keys::KEY_BATCH_INDEX_DONE,
            Keys::KEY_BATCH_CANCELLED,
            Keys::KEY_BATCH_COUNTS,
            Keys::KEY_AUDIT_LOG
          ],
          argv: [bid, now_ms, Keys::CHANNEL_CONFIG_CHANGED, CANCEL_KEEP_MS, ALL_INDEX_MAX, audit_json]
        )
      end
      res.to_i == 1
    end

    def initialize(id, client: KBatch.client)
      @id = id.to_s
      @client = client
    end

    # Optional block syntax:
    #   batch.jobs do
    #     batch.push("Orders::SyncWorker", order_id: 1)
    #     batch.push("segment.export", { id: 9 }, runtime: "go")
    #   end # <- automatically seals!
    def jobs
      yield(self)
      seal!
    end

    def push(job_type, args = {}, **opts)
      push_many([{ job_type: job_type, args: args }.merge(opts)]).first
    end

    def push_many(items)
      return [] if items.nil? || items.empty?

      res = add_batch_jobs(items.size)
      seq_start = res[1].to_i

      begin
        outcomes = @client.enqueue_many(items, batch_id: @id, seq_start: seq_start)
      rescue ProduceError => e
        # Only undelivered slots are released: delivered jobs will still ack into this batch.
        release_unused(items.size, e.results)
        raise
      rescue StandardError
        add_batch_jobs(-items.size) rescue nil
        raise
      end

      release_unused(items.size, outcomes)
      outcomes
    end

    def seal!
      now_ms = ((Time.now.to_f * 1000).to_i).to_s
      res = @client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :seal_batch,
          keys: [
            Keys.batch_key(@id),
            Keys.batch_touchbit_key(@id),
            Keys.batch_okbit_key(@id),
            Keys.batch_failbit_key(@id),
            Keys.batch_seq_key(@id),
            Keys::KEY_BATCH_INDEX_RUN,
            Keys::KEY_BATCH_INDEX_DONE,
            Keys::KEY_BATCH_COUNTS,
            Keys::KEY_OUTBOX_CALLBACKS
          ],
          argv: [@id, now_ms, RUNNING_TTL_SEC, FINISHED_TTL_SEC]
        )
      end
      raise_batch_err!(res[1].to_s) if res[0].to_i.zero?
      res[1].to_s
    end

    def cancel!
      self.class.cancel!(@id, client: @client)
    end

    def delete!(by: "ruby_api")
      self.class.delete!(@id, by: by, client: @client)
    end

    def exists?
      self.class.exists?(@id, client: @client)
    end

    def status
      raw = @client.redis_pool.with { |r| r.hgetall(Keys.batch_key(@id)) }
      raise BatchNotFoundError, "batch #{@id} not found" if raw.nil? || raw.empty?

      Status.new(raw)
    end
    alias info status

    def self.build_callback_json(bid, event, spec, client)
      return "" if spec.nil?

      jt = spec.is_a?(String) ? spec : (spec[:job_type] || spec["job_type"]).to_s
      return "" if jt.strip.empty?

      client.watcher.refresh_if_stale!
      h_spec = client.watcher.handler(jt) || Worker.registered_specs[jt] || {}
      rt = (h_spec["runtime"] || (jt.include?("::") ? Keys::RUNTIME_RUBY : Keys::RUNTIME_GO)).to_s
      cb_queue = spec.is_a?(Hash) ? (spec[:queue] || spec["queue"]).to_s.strip : ""
      q =
        if !cb_queue.empty?
          Keys.sanitize_name(cb_queue)
        elsif !h_spec["queue"].to_s.strip.empty?
          Keys.sanitize_name(h_spec["queue"])
        else
          Keys::CALLBACKS_QUEUE
        end
      extra_args = spec.is_a?(Hash) ? Codec.stringify_deep(spec[:args] || spec["args"] || {}) : {}

      env = {
        "v" => Keys::WIRE_VERSION,
        "id" => "#{bid}:on_#{event}",
        "type" => jt,
        "rt" => rt,
        "q" => q,
        "prio" => 10,
        "args" => { "batch_id" => bid, "event" => event }.merge(extra_args),
        "att" => 0,
        "max_att" => 5,
        "enq_at" => (Time.now.to_f * 1000).to_i
      }
      tnt = spec.is_a?(Hash) ? (spec[:tenant_id] || spec["tenant_id"]).to_s : ""
      env["tnt"] = tnt unless tnt.empty?
      env["fair"] = h_spec["fairness"].to_s unless h_spec["fairness"].to_s.empty?
      Oj.dump(env, mode: :compat)
    end

    private

    def release_unused(reserved, outcomes)
      unused = reserved - outcomes.count { |o| Client.delivered?(o) }
      add_batch_jobs(-unused) if unused.positive?
    end

    def add_batch_jobs(delta)
      res = @client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :add_jobs,
          keys: [Keys.batch_key(@id), Keys.batch_seq_key(@id)],
          argv: [delta, RUNNING_TTL_SEC]
        )
      end
      raise_batch_err!(res[1].to_s) if res[0].to_i.zero?
      res
    end

    def raise_batch_err!(code)
      case code
      when "not_found" then raise BatchNotFoundError, "batch #{@id} not found"
      when "cancelled" then raise BatchCancelledError, "batch #{@id} is cancelled"
      when "already_sealed" then raise BatchAlreadySealedError, "batch #{@id} is already sealed"
      else raise Error, "batch operation failed: #{code}"
      end
    end
  end
end
