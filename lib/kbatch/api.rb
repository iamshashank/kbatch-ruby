# frozen_string_literal: true

require "securerandom"

module KBatch
  # Validates 5-field cron expressions (matching Go control.ParseCron 1:1) and computes next fire
  # instants in pure Ruby so invalid schedules fail fast with ArgumentError before touching Redis.
  class CronSchedule
    MACROS = {
      "@hourly" => "0 * * * *",
      "@daily" => "0 0 * * *",
      "@midnight" => "0 0 * * *",
      "@weekly" => "0 0 * * 0",
      "@monthly" => "0 0 1 * *",
      "@every_minute" => "* * * * *"
    }.freeze
    MISFIRE_POLICIES = %w[fire_once skip backfill].freeze

    attr_reader :expr

    def self.parse(expr)
      new(expr)
    end

    def self.validate_timezone!(tz)
      name = tz.to_s.strip
      raise ArgumentError, "timezone must not be empty" if name.empty?
      return name if %w[UTC Etc/UTC GMT Z].include?(name)

      if defined?(::TZInfo::Timezone)
        ::TZInfo::Timezone.get(name)
        return name
      end
      if defined?(::ActiveSupport::TimeZone) && ::ActiveSupport::TimeZone[name]
        return ::ActiveSupport::TimeZone[name].tzinfo.name
      end

      raise ArgumentError, "unrecognized timezone #{name.inspect} (install tzinfo or use UTC)" unless name.match?(%r{\A[A-Za-z0-9_+-]+(/[A-Za-z0-9_+-]+)+\z})

      name
    rescue StandardError => e
      raise ArgumentError, "invalid timezone #{tz.inspect}: #{e.message}"
    end

    def self.validate_misfire_policy!(policy)
      p = (policy || "fire_once").to_s.strip
      p = "fire_once" if p.empty?
      raise ArgumentError, "invalid misfire_policy #{p.inspect} (expected #{MISFIRE_POLICIES.join(', ')})" unless MISFIRE_POLICIES.include?(p)

      p
    end

    def initialize(expr)
      @expr = expr.to_s.strip
      expanded = MACROS.fetch(@expr, @expr)
      fields = expanded.split(/\s+/)
      raise ArgumentError, "invalid cron #{@expr.inspect}: expected 5 fields" unless fields.size == 5

      @min   = parse_field(fields[0], 0, 59)
      @hour  = parse_field(fields[1], 0, 23)
      @dom   = parse_field(fields[2], 1, 31)
      @month = parse_field(fields[3], 1, 12)
      dow    = parse_field(fields[4], 0, 7)
      if (dow & (1 << 7)) != 0
        dow |= (1 << 0)
        dow &= ~(1 << 7)
      end
      @dow = dow
    end

    # Earliest matching instant strictly after `time` (minute granularity, evaluated in `time`'s zone).
    def next_after(time = Time.now.utc)
      cur = Time.at((time.to_i / 60 + 1) * 60, in: time.utc_offset)
      limit = cur + (366 * 86_400)
      while cur < limit
        if (@month & (1 << cur.month)).zero?
          y = cur.month == 12 ? cur.year + 1 : cur.year
          m = cur.month == 12 ? 1 : cur.month + 1
          cur = Time.new(y, m, 1, 0, 0, 0, cur.utc_offset)
          next
        end
        if (@dom & (1 << cur.day)).zero? || (@dow & (1 << cur.wday)).zero?
          nxt = cur + 86_400
          cur = Time.new(nxt.year, nxt.month, nxt.day, 0, 0, 0, cur.utc_offset)
          next
        end
        if (@hour & (1 << cur.hour)).zero?
          nxt = cur + 3_600
          cur = Time.new(nxt.year, nxt.month, nxt.day, nxt.hour, 0, 0, cur.utc_offset)
          next
        end
        if (@min & (1 << cur.min)).zero?
          cur += 60
          next
        end
        return cur
      end
      raise ArgumentError, "no cron match within 366 days for #{@expr.inspect}"
    end

    private

    def parse_field(field, min_val, max_val)
      mask = 0
      field.split(",").each do |raw_part|
        part = raw_part.strip
        raise ArgumentError, "empty cron token in #{field.inspect}" if part.empty?

        step = 1
        if (slash = part.index("/"))
          step_str = part[(slash + 1)..]
          step = Integer(step_str, 10) rescue 0
          raise ArgumentError, "invalid cron step in #{field.inspect}" if step <= 0

          part = part[0...slash]
        end

        if part == "*"
          lo = min_val
          hi = max_val
        elsif (dash = part.index("-"))
          lo = Integer(part[0...dash], 10) rescue nil
          hi = Integer(part[(dash + 1)..], 10) rescue nil
          if lo.nil? || hi.nil? || lo < min_val || hi > max_val || lo > hi
            raise ArgumentError, "invalid cron range in #{field.inspect}"
          end
        else
          v = Integer(part, 10) rescue nil
          raise ArgumentError, "invalid cron value in #{field.inspect}" if v.nil? || v < min_val || v > max_val

          lo = v
          hi = step > 1 ? max_val : v
        end

        v = lo
        while v <= hi
          mask |= (1 << v)
          v += step
        end
      end
      mask
    end
  end

  # Helper for submitting bounded async operations to the Go Control Plane (for actions that seek
  # Kafka topics or drain multi-chunk queues) and optionally awaiting their completion result.
  module Ops
    MAX_PENDING_OPS = 10_000

    module_function

    def build_audit_json(op, params, by, now_ms = (Time.now.to_f * 1000).to_i)
      Oj.dump({
        "op" => op.to_s,
        "params" => Codec.stringify_deep(params || {}),
        "by" => (by.to_s.strip.empty? ? "ruby_api" : by.to_s[0, 200]),
        "requested_ms" => now_ms,
        "result" => { "ok" => true }
      }, mode: :compat)
    end

    def submit(op, params: {}, ids: [], by: "ruby_api", wait: false, timeout: 30, client: KBatch.client)
      now_ms = (Time.now.to_f * 1000).to_i
      cmd_id = "cmd_#{SecureRandom.hex(8)}"
      cmd = {
        "id" => cmd_id,
        "op" => op.to_s,
        "params" => Codec.stringify_deep(params || {}),
        "ids" => Array(ids).map(&:to_s).reject(&:empty?),
        "created_at_ms" => now_ms,
        "by" => (by.to_s.strip.empty? ? "ruby_api" : by.to_s[0, 200])
      }
      payload = Oj.dump(cmd, mode: :compat)

      accepted = client.redis_pool.with do |r|
        if r.respond_to?(:evalsha)
          LuaScripts.eval_script(
            r, :mutate_config,
            keys: [Keys::KEY_OPS_COMMANDS],
            argv: ["enqueue_op", MAX_PENDING_OPS, payload]
          ).to_i
        else
          r.rpush(Keys::KEY_OPS_COMMANDS, payload)
          1
        end
      end
      raise OpsQueueFullError, "kb:ops:commands has >= #{MAX_PENDING_OPS} pending commands (is kbatch-control running?)" if accepted.zero?

      return { ok: true, command_id: cmd_id } unless wait

      wait(cmd_id, timeout: timeout, client: client)
    end

    def result(command_id, client: KBatch.client)
      raw = client.redis_pool.with { |r| r.get("#{Keys::KEY_OPS_RESULT_PREFIX}#{command_id}") }
      return nil if raw.nil? || raw.empty?

      Oj.load(raw, mode: :strict)
    rescue StandardError
      nil
    end

    def wait(command_id, timeout: 30, poll_interval: 0.1, client: KBatch.client)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout.to_f
      loop do
        res = result(command_id, client: client)
        if res
          sym = res.transform_keys(&:to_sym)
          raise Error, "ops command #{command_id} failed: #{sym[:error]}" if sym[:ok] == false

          return sym.merge(command_id: command_id.to_s)
        end
        if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
          raise OpsTimeoutError, "timed out after #{timeout}s waiting for ops command #{command_id} (ensure kbatch-control is running)"
        end

        sleep(poll_interval)
      end
    end
  end

  # Sidekiq::Queue-style handle backed by O(1) Redis metadata + Kafka topic lag snapshots.
  # Even with 100M jobs queued on Kafka, #size / .all execute in <1ms with zero payload scans!
  class Queue
    include Enumerable

    FAIR_LANES = [Keys::FAIR_TIME, Keys::FAIR_THROUGHPUT].freeze
    INT_CONFIG_FIELDS = %i[window_max prefetch max_attempts timeout_ms].freeze

    attr_reader :name, :client

    def self.all(client: KBatch.client)
      bundle = load_cluster_queues(client)
      bundle.values.sort_by { |q| [-q.jobs_left, q.name] }
    end

    def self.names(client: KBatch.client)
      all(client: client).map(&:name).sort
    end

    def self.counts(client: KBatch.client)
      all(client: client).to_h { |q| [q.name, q.counts] }
    end

    def initialize(name = Keys::DEFAULT_QUEUE, client: KBatch.client, preloaded: nil)
      raw = name.to_s.strip
      @name = FAIR_LANES.any? { |l| raw == "fair:#{l}" } ? raw : Keys.sanitize_name(raw)
      @client = client
      @snap = preloaded
    end

    def reload!
      @snap = nil
      data
      self
    end

    def kind = fair? ? "fair" : "plain"
    def fair? = @name.start_with?("fair:")
    def lane = fair? ? @name.delete_prefix("fair:") : nil

    # Waiting jobs in this queue (bounded Redis ready window + deep Kafka topic backlog).
    def size
      ready_size + kafka_backlog
    end

    # Live depth inside the bounded Redis ready window (max window_max, default 5,000).
    def ready_size = data[:ready]

    # Deep backlog waiting on Kafka disk behind the feeder consumer offset.
    def kafka_backlog = data[:kafka_backlog]

    def running_size = data[:running]
    def scheduled_size = data[:scheduled]
    def retry_size = data[:retries]

    # Every unfinished job belonging to this queue across Kafka, Redis ready window, leases, and delay wheel.
    def jobs_left
      size + running_size + scheduled_size + retry_size
    end

    def paused?
      @client.redis_pool.with { |r| r.sismember(Keys::KEY_CFG_PAUSED_QUEUES, @name) }
    end

    def config
      return {} if fair?

      raw = @client.redis_pool.with { |r| r.hget(Keys::KEY_CFG_QUEUES, @name) }
      raw ? (Oj.load(raw, mode: :strict) rescue {}) : {}
    end

    def topic_info = data[:topic]
    def stats = data[:stats]

    def counts
      {
        size: size,
        ready: ready_size,
        kafka_backlog: kafka_backlog,
        running: running_size,
        scheduled: scheduled_size,
        retries: retry_size,
        jobs_left: jobs_left,
        paused: data[:paused]
      }
    end

    def to_h
      counts.merge(
        name: @name,
        kind: kind,
        lane: lane,
        runtimes: data[:runtimes],
        config: data[:config],
        topic: data[:topic],
        stats: data[:stats]
      )
    end

    # Inspects buffered jobs inside the bounded Redis ready window (never scans Kafka).
    # Encrypted job arguments are redacted to "[encrypted]".
    def peek(offset: 0, limit: 50, tenant: nil)
      off = [Integer(offset), 0].max
      lim = Integer(limit).clamp(1, 500)
      keys = ready_list_keys(tenant: tenant)
      out = []
      skip = off
      keys.each do |k|
        break if out.size >= lim

        len = @client.redis_pool.with { |r| r.llen(k) }.to_i
        if skip >= len
          skip -= len
          next
        end
        items = @client.redis_pool.with { |r| r.lrange(k, skip, skip + (lim - out.size) - 1) }
        skip = 0
        out.concat(items.map { |it| Web::Queries.decode_ready_item(it) })
      end
      out
    end

    # Bounded iteration over the Redis ready window (capped at max_items, default 5,000).
    def each(page_size: 100, max_items: 5_000)
      return enum_for(:each, page_size: page_size, max_items: max_items) unless block_given?

      step = Integer(page_size).clamp(1, 500)
      cap = Integer(max_items).clamp(1, 50_000)
      offset = 0
      while offset < cap
        batch = peek(offset: offset, limit: [step, cap - offset].min)
        break if batch.empty?

        batch.each { |item| yield item }
        break if batch.size < step

        offset += batch.size
      end
      self
    end

    # Atomically pauses this queue via mutate_config.lua (updates kb:cfg:paused_queues, merges
    # kb:cfg:queues without clobbering window/timeout overrides, audits, and notifies workers in <50ms).
    def pause!(by: "ruby_api")
      set_paused!(true, by: by)
    end

    def unpause!(by: "ruby_api")
      set_paused!(false, by: by)
    end
    alias resume! unpause!

    # Atomically merges queue overrides (window_max, prefetch, max_attempts, timeout_ms, paused).
    # Passing 0 for an integer override clears that override back to handler/default settings.
    def configure!(window_max: nil, prefetch: nil, max_attempts: nil, timeout_ms: nil, paused: nil, by: "ruby_api")
      raise ArgumentError, "fair lanes use tenant weights/caps instead of queue config" if fair?

      patch = {}
      { window_max: window_max, prefetch: prefetch, max_attempts: max_attempts, timeout_ms: timeout_ms }.each do |k, v|
        next if v.nil?

        iv = Integer(v)
        raise ArgumentError, "#{k} must be >= 0" if iv.negative?

        patch[k.to_s] = iv
      end
      patch["paused"] = !!paused unless paused.nil?

      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("queue_config", { "queue" => @name }.merge(patch), by, now_ms)
      raw = @client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_QUEUES, Keys::KEY_CFG_PAUSED_QUEUES, Keys::KEY_AUDIT_LOG],
          argv: ["queue_config", @name, Oj.dump(patch, mode: :compat), "0", now_ms, Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      @snap = nil
      Oj.load(raw.to_s, mode: :strict) rescue {}
    end

    def reset_config!(by: "ruby_api")
      raise ArgumentError, "fair lanes do not have queue config" if fair?

      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("queue_config_reset", { "queue" => @name }, by, now_ms)
      @client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_QUEUES, Keys::KEY_CFG_PAUSED_QUEUES, Keys::KEY_AUDIT_LOG],
          argv: ["queue_config", @name, "{}", "1", now_ms, Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      @snap = nil
      true
    end

    # Safely drains ready jobs in this plain queue into the dead-letter archive (never silently
    # deletes: batch failbits, on_death/on_complete callbacks, and uniq locks are settled atomically!).
    # Note: pause the queue first if you do not want the Kafka feeder refilling the window during purge.
    def purge!(by: "ruby_api", wait: false, timeout: 30)
      raise ArgumentError, "only plain queues can be purged (pause the tenant or fair lane instead)" if fair?

      res = Ops.submit("purge_queue", params: { "queue" => @name }, by: by, wait: wait, timeout: timeout, client: @client)
      @snap = nil
      res
    end
    alias clear! purge!

    def self.load_cluster_queues(client, only: nil)
      active_descs, q_cfg_raw, paused_arr, ov_raw, lag_raw, busy_raw, sched_raw, stats_raw = client.redis_pool.with do |r|
        r.pipelined do |p|
          p.smembers(Keys::KEY_ACTIVE_QUEUES_SET)
          p.hgetall(Keys::KEY_CFG_QUEUES)
          p.smembers(Keys::KEY_CFG_PAUSED_QUEUES)
          p.get(Keys::KEY_VIEW_OVERVIEW)
          p.get(Keys::KEY_VIEW_LAG)
          p.get(Keys::KEY_VIEW_BUSY)
          p.get(Keys::KEY_VIEW_SCHED)
          p.hgetall(Keys::KEY_STATS_TOTAL)
        end
      end

      descs = Array(active_descs).sort
      live_depths = if descs.empty?
                      {}
                    else
                      lens = client.redis_pool.with { |r| r.pipelined { |p| descs.each { |d| p.llen(Keys.ready_key_from_desc(d)) } } }
                      descs.zip(lens.map(&:to_i)).to_h
                    end

      ov = safe_json(ov_raw) || {}
      lag = safe_json(lag_raw) || {}
      busy = safe_json(busy_raw) || {}
      sched = safe_json(sched_raw) || {}
      paused = Array(paused_arr).to_set
      q_cfg = (q_cfg_raw || {}).transform_values { |v| safe_json(v) || {} }
      lag_by_topic = Array(lag["topics"]).to_h { |t| [t["topic"], t] }
      busy_q = busy["by_queue"] || {}
      sched_q = sched["by_queue"] || {}
      q_stats = parse_queue_stats(stats_raw || {})

      # Merge live active descriptors with overview descriptors (in case a list just drained).
      all_descs = ((ov["queue_depths"] || {}).keys | live_depths.keys)
      lists_by_q = Hash.new { |h, k| h[k] = [] }
      all_descs.each do |d|
        rt, prio, qname = d.split(":", 3)
        next if qname.nil?

        depth = live_depths.key?(d) ? live_depths[d] : (ov.dig("queue_depths", d) || 0).to_i
        lists_by_q[qname] << { "runtime" => rt, "priority" => prio.to_i, "ready" => depth, "desc" => d }
      end

      names = Set.new([Keys::DEFAULT_QUEUE])
      lists_by_q.each_key { |q| names << q }
      q_cfg.each_key { |q| names << q }
      lag_by_topic.each_key { |t| names << Keys.queue_from_jobs_topic(t) if t.start_with?(Keys::TOPIC_JOBS_PREFIX) }
      sched_q.each_key { |q| names << q }
      busy_q.each_key { |q| names << q unless q.start_with?("fair:") }
      paused.each { |q| names << q unless q.start_with?("fair:") }
      q_stats.each_key { |q| names << q unless q.start_with?("fair:") }

      merge_topics = lambda do |topic_names|
        matched = topic_names.map { |tn| lag_by_topic[tn] }.compact
        return {} if matched.empty?
        first = matched.first
        {
          "topic" => matched.map { |t| t["topic"] }.compact.join(", "),
          "partitions" => matched.sum { |t| t["partitions"].to_i },
          "replication_factor" => first["replication_factor"],
          "retention_ms" => first["retention_ms"],
          "warnings" => matched.flat_map { |t| Array(t["warnings"]) }.uniq,
          "lag" => matched.sum { |t| t["lag"].to_i },
          "expired" => matched.sum { |t| t["expired"].to_i }
        }
      end

      out = {}
      names.each do |qname|
        next if only && only != qname

        lists = lists_by_q[qname]
        topic = merge_topics.call([Keys.jobs_topic(qname, Keys::RUNTIME_GO), Keys.jobs_topic(qname, Keys::RUNTIME_RUBY), Keys.jobs_topic(qname)])
        snap = {
          name: qname,
          kind: "plain",
          lists: lists,
          runtimes: lists.map { |l| l["runtime"] }.uniq,
          ready: lists.sum { |l| l["ready"].to_i },
          kafka_backlog: topic["lag"].to_i,
          running: busy_q[qname].to_i,
          scheduled: sched_q.dig(qname, "scheduled").to_i,
          retries: sched_q.dig(qname, "retries").to_i,
          paused: paused.include?(qname),
          config: q_cfg[qname] || {},
          topic: topic.slice("topic", "partitions", "replication_factor", "retention_ms", "expired", "warnings"),
          stats: q_stats[qname] || empty_q_stats
        }
        out[qname] = new(qname, client: client, preloaded: snap)
      end

      fair_depths = ov["fair_depths"] || {}
      FAIR_LANES.each do |lane|
        fname = "fair:#{lane}"
        next if only && only != fname

        tenants = fair_depths.select { |k, _| k.start_with?("#{lane}:") }
        topic = merge_topics.call([Keys.fair_topic(lane, Keys::RUNTIME_GO), Keys.fair_topic(lane, Keys::RUNTIME_RUBY), Keys.fair_topic(lane)])
        next if only.nil? && tenants.empty? && topic.empty? && busy_q[fname].to_i.zero? && !paused.include?(fname)

        lists = tenants.map do |k, n|
          _l, rt, tnt = k.split(":", 3)
          { "runtime" => rt, "tenant" => tnt, "ready" => n.to_i }
        end
        snap = {
          name: fname,
          kind: "fair",
          lists: lists,
          runtimes: lists.map { |l| l["runtime"] }.uniq,
          ready: lists.sum { |l| l["ready"].to_i },
          kafka_backlog: topic["lag"].to_i,
          running: busy_q[fname].to_i,
          scheduled: 0,
          retries: 0,
          paused: paused.include?(fname),
          config: {},
          topic: topic.slice("topic", "partitions", "replication_factor", "retention_ms", "expired", "warnings"),
          stats: q_stats[fname] || empty_q_stats
        }
        out[fname] = new(fname, client: client, preloaded: snap)
      end

      if only && !out.key?(only)
        out[only] = new(only, client: client, preloaded: {
          name: only, kind: only.start_with?("fair:") ? "fair" : "plain", lists: [], runtimes: [],
          ready: 0, kafka_backlog: 0, running: 0, scheduled: 0, retries: 0,
          paused: paused.include?(only), config: q_cfg[only] || {}, topic: {}, stats: empty_q_stats
        })
      end

      out
    end

    def self.parse_queue_stats(raw_stats)
      by_q = Hash.new { |h, k| h[k] = empty_q_stats }
      raw_stats.each do |field, val|
        next unless field.start_with?("q:")

        body = field[2..]
        idx = body.rindex(":")
        next unless idx

        qname = body[0...idx]
        metric = body[(idx + 1)..]
        n = val.to_i
        entry = by_q[qname]
        case metric
        when "ok", "retry", "dlt", "expired", "resched"
          entry[metric.to_sym] = n
        when "dur"
          entry[:duration_ms] = n
        end
      end
      by_q.each_value do |e|
        exec = e[:ok] + e[:retry] + e[:dlt]
        e[:executed] = exec
        e[:avg_ms] = exec.positive? ? (e[:duration_ms].to_f / exec).round(2) : nil
      end
      by_q
    end

    def self.empty_q_stats
      { ok: 0, retry: 0, dlt: 0, expired: 0, resched: 0, executed: 0, duration_ms: 0, avg_ms: nil }
    end

    def self.safe_json(str)
      return nil if str.nil? || str.empty?

      Oj.load(str, mode: :strict)
    rescue StandardError
      nil
    end

    private

    def data
      @snap ||= self.class.load_cluster_queues(@client, only: @name).fetch(@name).send(:data)
    end

    def set_paused!(paused, by:)
      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json(paused ? "pause_queue" : "resume_queue", { "queue" => @name }, by, now_ms)
      @client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_QUEUES, Keys::KEY_CFG_PAUSED_QUEUES, Keys::KEY_AUDIT_LOG],
          argv: ["queue_pause", @name, fair? ? "1" : "0", paused ? "1" : "0", now_ms, Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      @snap = nil
      paused
    end

    def ready_list_keys(tenant: nil)
      if fair?
        lists = data[:lists]
        if lists.empty?
          # Fallback scan over bounded active tenant keys if overview snapshot hasn't run yet.
          keys = []
          [Keys::RUNTIME_GO, Keys::RUNTIME_RUBY].each do |rt|
            if tenant && !tenant.to_s.empty?
              keys << Keys.fair_ready_key(lane, rt, tenant)
            else
              prefix = "kb:fair:#{lane}:ready:#{rt}:"
              @client.redis_pool.with do |r|
                cursor = "0"
                loop do
                  cursor, found = r.scan(cursor, match: "#{prefix}*", count: 200)
                  keys.concat(found)
                  break if cursor == "0" || keys.size >= 500
                end
              end
            end
          end
          return keys
        end
        filtered = tenant && !tenant.to_s.empty? ? lists.select { |l| l["tenant"] == tenant.to_s } : lists
        filtered.sort_by { |l| -l["ready"].to_i }.map { |l| Keys.fair_ready_key(lane, l["runtime"], l["tenant"]) }
      else
        data[:lists].sort_by { |l| l["priority"].to_i }.map { |l| Keys.ready_key_from_desc(l["desc"]) }
      end
    end
  end

  # Paginated, O(1)-cardinality view over batches (:all, :running, :done, :cancelled).
  class BatchSet
    include Enumerable

    INDEX_KEYS = {
      all: Keys::KEY_BATCH_INDEX_ALL,
      running: Keys::KEY_BATCH_INDEX_RUN,
      done: Keys::KEY_BATCH_INDEX_DONE,
      cancelled: Keys::KEY_BATCH_CANCELLED
    }.freeze

    attr_reader :filter, :client

    def initialize(filter: :all, client: KBatch.client)
      @filter = filter.to_sym
      raise ArgumentError, "invalid batch filter #{filter.inspect} (expected #{INDEX_KEYS.keys.join(', ')})" unless INDEX_KEYS.key?(@filter)

      @client = client
    end

    def size
      @client.redis_pool.with { |r| r.zcard(index_key) }.to_i
    end

    def counts
      Batch.counts(client: @client)
    end

    def page(offset: 0, limit: 50)
      off = [Integer(offset), 0].max
      lim = Integer(limit).clamp(1, 500)
      ids = @client.redis_pool.with { |r| r.zrevrange(index_key, off, off + lim - 1) }
      return [] if ids.nil? || ids.empty?

      hashes = @client.redis_pool.with do |r|
        r.pipelined { |p| ids.each { |bid| p.hgetall(Keys.batch_key(bid)) } }
      end
      hashes.filter_map do |h|
        next if h.nil? || h.empty?

        Batch::Status.new(h)
      end
    end

    def each(page_size: 100, max_items: 1_000)
      return enum_for(:each, page_size: page_size, max_items: max_items) unless block_given?

      step = Integer(page_size).clamp(1, 500)
      cap = Integer(max_items).clamp(1, 10_000)
      offset = 0
      while offset < cap
        ids = @client.redis_pool.with { |r| r.zrevrange(index_key, offset, offset + [step, cap - offset].min - 1) }
        break if ids.nil? || ids.empty?

        hashes = @client.redis_pool.with { |r| r.pipelined { |p| ids.each { |bid| p.hgetall(Keys.batch_key(bid)) } } }
        hashes.each do |h|
          next if h.nil? || h.empty?

          yield Batch::Status.new(h)
        end
        break if ids.size < step

        offset += ids.size
      end
      self
    end

    private

    def index_key = INDEX_KEYS.fetch(@filter)
  end

  # Sidekiq-Enterprise / Sidekiq-Cron style recurring schedule manager (stored in kb:cfg:cron and
  # backed up to compacted Kafka topic kbatch.config by the Go Control Plane — zero SQL needed).
  module Cron
    class Entry
      attr_reader :name, :cron, :tz, :job_type, :queue, :runtime, :tenant_id, :args,
                  :misfire_policy, :updated_at_ms, :next_run_ms, :last_fire_ms, :last_job_id, :last_error

      def initialize(spec, state = nil, client: KBatch.client)
        @client = client
        @name = spec["name"].to_s
        @cron = spec["cron"].to_s
        @tz = (spec["tz"].to_s.empty? ? "UTC" : spec["tz"].to_s)
        @job_type = spec["job_type"].to_s
        @queue = spec["queue"].to_s
        @runtime = spec["runtime"].to_s
        @tenant_id = spec["tenant_id"].to_s
        @args = spec["args"].is_a?(Hash) ? spec["args"] : {}
        @misfire_policy = (spec["misfire_policy"].to_s.empty? ? "fire_once" : spec["misfire_policy"].to_s)
        @enabled = spec.key?("enabled") ? !!spec["enabled"] : true
        @updated_at_ms = spec["updated_at_ms"].to_i

        st = state.is_a?(Hash) ? state : {}
        @next_run_ms = st["next_run_ms"].to_i
        @last_fire_ms = st["last_fire_ms"].to_i
        @last_job_id = st["last_job_id"].to_s
        @last_error = st["last_error"].to_s
      end

      def enabled? = @enabled
      def disabled? = !@enabled
      def next_run_at = @next_run_ms.positive? ? Time.at(@next_run_ms / 1000.0) : nil
      def last_fire_at = @last_fire_ms.positive? ? Time.at(@last_fire_ms / 1000.0) : nil

      def enable!(by: "ruby_api") = Cron.enable!(@name, by: by, client: @client)
      def disable!(by: "ruby_api") = Cron.disable!(@name, by: by, client: @client)
      def delete!(by: "ruby_api") = Cron.delete!(@name, by: by, client: @client)
      def trigger!(wait: false, timeout: 15, by: "ruby_api") = Cron.trigger!(@name, wait: wait, timeout: timeout, by: by, client: @client)

      def to_h
        {
          name: @name, cron: @cron, tz: @tz, job_type: @job_type, queue: @queue, runtime: @runtime,
          tenant_id: @tenant_id, args: @args, misfire_policy: @misfire_policy, enabled: @enabled,
          updated_at_ms: @updated_at_ms, next_run_ms: @next_run_ms, last_fire_ms: @last_fire_ms,
          last_job_id: @last_job_id, last_error: @last_error
        }
      end
    end

    module_function

    def all(client: KBatch.client)
      specs_raw, states_raw = client.redis_pool.with do |r|
        r.pipelined do |p|
          p.hgetall(Keys::KEY_CFG_CRON)
          p.hgetall(Keys::KEY_VIEW_CRON_STATE)
        end
      end
      states = (states_raw || {}).transform_values { |v| Queue.safe_json(v) || {} }
      (specs_raw || {}).filter_map do |name, raw|
        spec = Queue.safe_json(raw)
        next unless spec.is_a?(Hash)

        spec["name"] = name if spec["name"].to_s.empty?
        Entry.new(spec, states[name], client: client)
      end.sort_by(&:name)
    end

    def names(client: KBatch.client)
      (client.redis_pool.with { |r| r.hkeys(Keys::KEY_CFG_CRON) } || []).sort
    end

    def find(name, client: KBatch.client)
      key = Keys.sanitize_name(name)
      return nil if name.to_s.strip.empty?

      spec_raw, state_raw = client.redis_pool.with do |r|
        r.pipelined do |p|
          p.hget(Keys::KEY_CFG_CRON, key)
          p.hget(Keys::KEY_VIEW_CRON_STATE, key)
        end
      end
      spec = Queue.safe_json(spec_raw)
      return nil unless spec.is_a?(Hash)

      spec["name"] = key if spec["name"].to_s.empty?
      Entry.new(spec, Queue.safe_json(state_raw), client: client)
    end

    def exists?(name, client: KBatch.client)
      return false if name.to_s.strip.empty?

      client.redis_pool.with { |r| r.hexists(Keys::KEY_CFG_CRON, Keys.sanitize_name(name)) }
    end

    # Validates cron syntax, timezone, and misfire policy, then atomically writes kb:cfg:cron via
    # mutate_config.lua (resetting stale next_run_ms so edits apply on the next 1s control tick).
    def upsert(name:, cron:, job_type:, tz: "UTC", queue: nil, runtime: nil, tenant_id: nil, args: {},
               misfire_policy: "fire_once", enabled: true, by: "ruby_api", client: KBatch.client)
      raise ArgumentError, "cron name must not be empty" if name.to_s.strip.empty?

      clean_name = Keys.sanitize_name(name)
      jt = job_type.to_s.strip
      raise ArgumentError, "job_type must not be empty" if jt.empty?

      expr = cron.to_s.strip
      CronSchedule.parse(expr)
      clean_tz = CronSchedule.validate_timezone!(tz)
      clean_policy = CronSchedule.validate_misfire_policy!(misfire_policy)
      raise ArgumentError, "args must be a Hash" unless args.is_a?(Hash)

      rt = runtime.to_s.strip
      raise ArgumentError, "runtime must be 'go', 'ruby', or empty" unless ["", Keys::RUNTIME_GO, Keys::RUNTIME_RUBY].include?(rt)

      now_ms = (Time.now.to_f * 1000).to_i
      spec = {
        "name" => clean_name,
        "cron" => expr,
        "tz" => clean_tz,
        "job_type" => jt,
        "queue" => queue.to_s.strip.empty? ? "" : Keys.sanitize_name(queue),
        "runtime" => rt,
        "tenant_id" => tenant_id.to_s.strip,
        "args" => Codec.stringify_deep(args),
        "misfire_policy" => clean_policy,
        "enabled" => !!enabled,
        "updated_at_ms" => now_ms
      }
      spec_json = Oj.dump(spec, mode: :compat)
      audit = Ops.build_audit_json("cron_upsert", { "name" => clean_name, "cron" => expr, "enabled" => spec["enabled"].to_s }, by, now_ms)

      client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_CRON, Keys::KEY_VIEW_CRON_STATE, Keys::KEY_AUDIT_LOG],
          argv: ["cron_upsert", clean_name, spec_json, now_ms, Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      find(clean_name, client: client)
    end
    alias create upsert
    alias set upsert

    def enable!(name, by: "ruby_api", client: KBatch.client)
      toggle!(name, true, by: by, client: client)
    end

    def disable!(name, by: "ruby_api", client: KBatch.client)
      toggle!(name, false, by: by, client: client)
    end

    def toggle!(name, enabled, by: "ruby_api", client: KBatch.client)
      raise ArgumentError, "cron name must not be empty" if name.to_s.strip.empty?

      clean_name = Keys.sanitize_name(name)
      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json(enabled ? "cron_enable" : "cron_disable", { "name" => clean_name }, by, now_ms)
      raw = client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_CRON, Keys::KEY_VIEW_CRON_STATE, Keys::KEY_AUDIT_LOG],
          argv: ["cron_toggle", clean_name, enabled ? "1" : "0", now_ms, Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      return nil if raw.nil?

      find(clean_name, client: client)
    end

    def delete!(name, by: "ruby_api", client: KBatch.client)
      raw_name = name.to_s.strip
      raise ArgumentError, "cron name must not be empty" if raw_name.empty?

      clean_name = Keys.sanitize_name(raw_name)
      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("cron_delete", { "name" => clean_name }, by, now_ms)
      removed = client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_CRON, Keys::KEY_VIEW_CRON_STATE, Keys::KEY_AUDIT_LOG],
          argv: ["cron_delete", clean_name, Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      removed.to_i.positive?
    end

    def trigger!(name, wait: false, timeout: 15, by: "ruby_api", client: KBatch.client)
      clean_name = Keys.sanitize_name(name)
      raise ArgumentError, "cron #{clean_name.inspect} not found" unless exists?(clean_name, client: client)

      Ops.submit("trigger_cron", params: { "name" => clean_name }, by: by, wait: wait, timeout: timeout, client: client)
    end
  end

  # Paginated view and safe controls over delayed/scheduled and retrying pointers in kb:sched:pending.
  # Full job payloads remain on the kbatch.delayed Kafka topic until due!
  class ScheduledSet
    include Enumerable

    class Entry
      attr_reader :member, :id, :partition, :offset, :job_type, :queue, :attempt, :tenant_id, :runtime, :run_at_ms

      def initialize(hash, set)
        @set = set
        @member = hash["member"].to_s
        @id = hash["id"].to_s
        @partition = hash["partition"].to_i
        @offset = hash["offset"].to_i
        @job_type = hash["type"].to_s
        @queue = hash["queue"].to_s
        @attempt = hash["attempt"].to_i
        @tenant_id = hash["tenant"].to_s
        @runtime = hash["runtime"].to_s
        @run_at_ms = hash["run_at_ms"].to_i
        @overdue = !!hash["overdue"]
      end

      def retry? = @attempt.positive?
      def overdue? = @overdue
      def run_at = Time.at(@run_at_ms / 1000.0)

      def run_now!(by: "ruby_api")
        @set.run_now!(@member, by: by) == 1
      end

      def cancel!(wait: false, timeout: 30, by: "ruby_api")
        @set.cancel!(@member, wait: wait, timeout: timeout, by: by)
      end

      def to_h
        {
          member: @member, id: @id, partition: @partition, offset: @offset, job_type: @job_type,
          queue: @queue, attempt: @attempt, tenant_id: @tenant_id, runtime: @runtime,
          run_at_ms: @run_at_ms, retry: retry?, overdue: @overdue
        }
      end
    end

    attr_reader :kind, :client

    def initialize(kind: :all, client: KBatch.client)
      k = kind.to_s
      raise ArgumentError, "kind must be :all, :scheduled, or :retries" unless %w[all scheduled retries].include?(k)

      @kind = k
      @client = client
    end

    def size
      s = summary
      if @kind == "all"
        return s["total"].to_i + s["dispatching"].to_i if s.key?("tier_retries") || s.key?("tier_scheduled")

        return pending_size + dispatching_size
      end

      @kind == "retries" ? s["retries"].to_i : [s["total"].to_i - s["retries"].to_i, 0].max
    end

    def pending_size
      @client.redis_pool.with { |r| r.zcard(Keys::KEY_SCHED_PENDING) }.to_i
    end

    def dispatching_size
      @client.redis_pool.with { |r| r.zcard(Keys::KEY_SCHED_INFLIGHT) }.to_i
    end

    def overdue_size
      cutoff = ((Time.now.to_f - 60) * 1000).to_i
      @client.redis_pool.with { |r| r.zcount(Keys::KEY_SCHED_PENDING, "-inf", cutoff) }.to_i
    end

    def next_due_at
      pair = @client.redis_pool.with { |r| r.zrange(Keys::KEY_SCHED_PENDING, 0, 0, with_scores: true) }&.first
      pair ? Time.at(pair[1].to_f / 1000.0) : nil
    end

    def summary
      raw = @client.redis_pool.with { |r| r.get(Keys::KEY_VIEW_SCHED) }
      Queue.safe_json(raw) || { "total" => pending_size, "dispatching" => dispatching_size, "overdue" => overdue_size, "retries" => 0, "by_queue" => {} }
    end

    def page(offset: 0, limit: 50, queue: nil)
      off = [Integer(offset), 0].max
      lim = Integer(limit).clamp(1, 500)
      res = Web::Queries.new(@client.redis_pool).scheduled(kind: @kind, queue: queue.to_s, offset: off, limit: lim)
      Array(res["items"]).map { |it| Entry.new(it, self) }
    end

    def each(page_size: 100, max_items: 1_000, queue: nil)
      return enum_for(:each, page_size: page_size, max_items: max_items, queue: queue) unless block_given?

      step = Integer(page_size).clamp(1, 500)
      cap = Integer(max_items).clamp(1, 10_000)
      offset = 0
      while offset < cap
        items = page(offset: offset, limit: [step, cap - offset].min, queue: queue)
        break if items.empty?

        items.each { |e| yield e }
        break if items.size < step

        offset += items.size
      end
      self
    end

    # Atomically sets run_at_ms = now for the given members via mutate_config.lua (synchronous!).
    # Accepts raw ZSET member strings or ScheduledSet::Entry instances. Returns moved count.
    def run_now!(*members_or_entries, by: "ruby_api")
      members = extract_members(members_or_entries)
      return 0 if members.empty?

      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("sched_run_now", { "count" => members.size }, by, now_ms)
      moved = 0
      members.each_slice(500) do |slice|
        moved += @client.redis_pool.with do |r|
          LuaScripts.eval_script(
            r, :mutate_config,
            keys: [Keys::KEY_SCHED_PENDING, Keys::KEY_AUDIT_LOG],
            argv: ["sched_run_now", now_ms, audit, *slice]
          ).to_i
        end
      end
      moved
    end

    # Cancels scheduled/retrying jobs safely through the Go Control Plane: fetches the full Kafka
    # envelope from kbatch.delayed, stages through kb:purging, settles batch failbits + uniq locks,
    # and archives to kbatch.dead_letter so zero batch counts or uniqueness locks ever leak.
    def cancel!(*members_or_entries, wait: false, timeout: 30, by: "ruby_api")
      members = extract_members(members_or_entries)
      raise ArgumentError, "at least one scheduled member is required" if members.empty?

      Ops.submit("cancel_scheduled", ids: members.first(1000), by: by, wait: wait, timeout: timeout, client: @client)
    end

    private

    def extract_members(list)
      list.flatten.filter_map do |item|
        item.is_a?(Entry) ? item.member : item.to_s.strip.then { |s| s.empty? ? nil : s }
      end
    end
  end

  class RetrySet < ScheduledSet
    def initialize(client: KBatch.client)
      super(kind: :retries, client: client)
    end
  end

  # Paginated view & controls over the bounded Redis DLT index (max 10,000 newest entries; full
  # history is retained on Kafka topic kbatch.dead_letter).
  class DeadSet
    include Enumerable

    class Entry
      attr_reader :id, :reason, :failed_at_ms, :error_class, :error_message, :backtrace,
                  :kafka_partition, :kafka_offset, :source, :args_truncated, :envelope

      def initialize(hash, set)
        @set = set
        @id = hash["id"].to_s
        @reason = hash["reason"].to_s
        @failed_at_ms = hash["failed_at_ms"].to_i
        @error_class = hash["error_class"].to_s
        @error_message = hash["error_message"].to_s
        @backtrace = hash["backtrace"]
        @kafka_partition = hash["kafka_partition"].to_i
        @kafka_offset = hash["kafka_offset"].to_i
        @source = hash["source"].to_s
        @args_truncated = !!hash["args_truncated"]
        env = hash["envelope"].is_a?(Hash) ? hash["envelope"].dup : nil
        env["args"] = Web::Queries.redact_args(env["args"]) if env
        @envelope = env
      end

      def failed_at = Time.at(@failed_at_ms / 1000.0)
      def job_type = @envelope && @envelope["type"]
      def queue = @envelope && @envelope["q"]
      def runtime = @envelope && @envelope["rt"]
      def tenant_id = @envelope && @envelope["tnt"]
      def batch_id = @envelope && @envelope["bid"]
      def args = @envelope && @envelope["args"]

      def replay!(wait: false, timeout: 30, by: "ruby_api")
        @set.replay!(@id, wait: wait, timeout: timeout, by: by)
      end

      def delete!(by: "ruby_api")
        @set.delete!(@id, by: by) == 1
      end

      def to_h
        {
          id: @id, reason: @reason, failed_at_ms: @failed_at_ms, error_class: @error_class,
          error_message: @error_message, backtrace: @backtrace, kafka_partition: @kafka_partition,
          kafka_offset: @kafka_offset, source: @source, args_truncated: @args_truncated, envelope: @envelope
        }
      end
    end

    attr_reader :client

    def initialize(client: KBatch.client)
      @client = client
    end

    def size
      @client.redis_pool.with { |r| r.zcard(Keys::KEY_VIEW_DLT_ZSET) }.to_i
    end

    def find(job_id)
      raw = @client.redis_pool.with { |r| r.hget(Keys::KEY_VIEW_DLT_HASH, job_id.to_s) }
      parsed = Queue.safe_json(raw)
      parsed ? Entry.new(parsed, self) : nil
    end

    def page(offset: 0, limit: 50)
      off = [Integer(offset), 0].max
      lim = Integer(limit).clamp(1, 500)
      res = Web::Queries.new(@client.redis_pool).dlt(offset: off, limit: lim)
      Array(res["items"]).map { |it| Entry.new(it, self) }
    end

    def each(page_size: 100, max_items: 1_000)
      return enum_for(:each, page_size: page_size, max_items: max_items) unless block_given?

      step = Integer(page_size).clamp(1, 500)
      cap = Integer(max_items).clamp(1, 10_000)
      offset = 0
      while offset < cap
        items = page(offset: offset, limit: [step, cap - offset].min)
        break if items.empty?

        items.each { |e| yield e }
        break if items.size < step

        offset += items.size
      end
      self
    end

    # Re-enqueues dead-lettered jobs with fresh attempt budgets (reads from Redis view or falls back
    # to exact Kafka offset on kbatch.dead_letter when args were truncated).
    def replay!(*ids_or_entries, wait: false, timeout: 30, by: "ruby_api")
      ids = extract_ids(ids_or_entries)
      raise ArgumentError, "at least one job id is required" if ids.empty?

      Ops.submit("replay_dlt", ids: ids.first(1000), by: by, wait: wait, timeout: timeout, client: @client)
    end

    # Atomically removes dead-letter entries from the Redis UI index (immutable archive record
    # remains on kbatch.dead_letter until topic retention). Returns removed count.
    def delete!(*ids_or_entries, by: "ruby_api")
      ids = extract_ids(ids_or_entries)
      return 0 if ids.empty?

      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("delete_dlt", { "count" => ids.size }, by, now_ms)
      removed = 0
      ids.each_slice(500) do |slice|
        removed += @client.redis_pool.with do |r|
          LuaScripts.eval_script(
            r, :mutate_config,
            keys: [Keys::KEY_VIEW_DLT_ZSET, Keys::KEY_VIEW_DLT_HASH, Keys::KEY_AUDIT_LOG],
            argv: ["dlt_delete", "0", audit, *slice]
          ).to_i
        end
      end
      removed
    end

    def clear!(by: "ruby_api")
      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("clear_dlt", {}, by, now_ms)
      @client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_VIEW_DLT_ZSET, Keys::KEY_VIEW_DLT_HASH, Keys::KEY_AUDIT_LOG],
          argv: ["dlt_delete", "1", audit]
        ).to_i
      end
    end

    private

    def extract_ids(list)
      list.flatten.filter_map do |item|
        item.is_a?(Entry) ? item.id : item.to_s.strip.then { |s| s.empty? ? nil : s }
      end
    end
  end

  # Live Go + Ruby worker processes and Go Control Plane pods.
  class ProcessSet
    include Enumerable

    attr_reader :client

    def initialize(client: KBatch.client)
      @client = client
    end

    def workers
      ov_raw, busy_raw = @client.redis_pool.with do |r|
        r.pipelined do |p|
          p.get(Keys::KEY_VIEW_OVERVIEW)
          p.get(Keys::KEY_VIEW_BUSY)
        end
      end
      ov = Queue.safe_json(ov_raw) || {}
      by_worker = (Queue.safe_json(busy_raw) || {})["by_worker"] || {}
      list = Array(ov["workers"])
      list = scan_live_prefix(Keys::KEY_LIVE_WORKER_PREFIX) if list.empty?
      list.map { |w| w.merge("running_jobs" => by_worker.fetch(w["worker_id"].to_s, w["busy_slots"].to_i)) }
          .sort_by { |w| [w["runtime"].to_s, w["worker_id"].to_s] }
    end

    def control_pods
      ov = Queue.safe_json(@client.redis_pool.with { |r| r.get(Keys::KEY_VIEW_OVERVIEW) }) || {}
      list = Array(ov["control_pods"])
      list = scan_live_prefix(Keys::KEY_LIVE_CONTROL_PREFIX) if list.empty?
      list.sort_by { |c| c["pod_id"].to_s }
    end

    def size = workers.size
    def total_concurrency = workers.sum { |w| w["total_slots"].to_i }
    def busy_slots = workers.sum { |w| w["busy_slots"].to_i }
    def quiet_workers = workers.select { |w| w["quiet"] == true }

    def each(&block)
      return enum_for(:each) unless block_given?

      workers.each(&block)
      self
    end

    private

    def scan_live_prefix(prefix)
      keys = []
      @client.redis_pool.with do |r|
        cursor = "0"
        loop do
          cursor, found = r.scan(cursor, match: "#{prefix}*", count: 200)
          keys.concat(found)
          break if cursor == "0" || keys.size >= 1000
        end
        return [] if keys.empty?

        vals = r.mget(*keys)
        vals.filter_map { |v| Queue.safe_json(v) }
      end
    end
  end

  # Currently leased in-flight jobs across all Go and Ruby workers.
  class WorkSet
    include Enumerable

    BUSY_FIELDS = %w[id q rt lane tnt wid type att max_att chk_at bid].freeze

    attr_reader :client

    def initialize(client: KBatch.client)
      @client = client
    end

    def size
      @client.redis_pool.with { |r| r.zcard(Keys::KEY_LEASES_ZSET) }.to_i
    end

    def snapshot
      raw = @client.redis_pool.with { |r| r.get(Keys::KEY_VIEW_BUSY) }
      snap = Queue.safe_json(raw)
      return snap if snap.is_a?(Hash) && !snap.empty?

      live_fallback_snapshot
    end

    def by_queue = snapshot["by_queue"] || {}
    def by_worker = snapshot["by_worker"] || {}
    def by_type = snapshot["by_type"] || {}

    def jobs(limit: 100)
      Array(snapshot["jobs"]).first(Integer(limit).clamp(1, 500))
    end

    def each(limit: 500, &block)
      return enum_for(:each, limit: limit) unless block_given?

      jobs(limit: limit).each(&block)
      self
    end

    private

    def live_fallback_snapshot
      now_ms = (Time.now.to_f * 1000).to_i
      leases, total = @client.redis_pool.with do |r|
        r.pipelined do |p|
          p.zrange(Keys::KEY_LEASES_ZSET, 0, 499, with_scores: true)
          p.zcard(Keys::KEY_LEASES_ZSET)
        end
      end
      return { "total" => 0, "jobs" => [], "by_queue" => {}, "by_worker" => {}, "by_type" => {} } if leases.nil? || leases.empty?

      rows = @client.redis_pool.with do |r|
        r.pipelined do |p|
          leases.each { |(jid, _)| p.hmget("#{Keys::KEY_INFLIGHT_PREFIX}#{jid}", *BUSY_FIELDS) }
        end
      end
      by_q = Hash.new(0)
      by_w = Hash.new(0)
      by_t = Hash.new(0)
      out = []
      rows.each_with_index do |vals, i|
        next unless vals && vals[0]

        j = BUSY_FIELDS.zip(vals).to_h.compact
        j["lease_expires_ms"] = leases[i][1].to_i
        j["running_ms"] = now_ms - j["chk_at"].to_i if j["chk_at"]
        q = j["lane"].to_s.empty? ? j["q"].to_s : "fair:#{j['lane']}"
        by_q[q] += 1
        by_w[j["wid"].to_s] += 1 unless j["wid"].to_s.empty?
        by_t[j["type"].to_s] += 1 unless j["type"].to_s.empty?
        out << j
      end
      { "total" => total.to_i, "jobs" => out, "by_queue" => by_q, "by_worker" => by_w, "by_type" => by_t }
    end
  end

  # Multi-tenant WFQ fairness & Tenant Guard controls (atomic via mutate_config.lua).
  module Tenants
    GUARD_ACTIONS = %w[throttle pause].freeze

    module_function

    def all(client: KBatch.client)
      weights, caps, paused, t_snap_raw, ov_raw = client.redis_pool.with do |r|
        r.pipelined do |p|
          p.hgetall(Keys::KEY_CFG_TENANT_WEIGHTS)
          p.hgetall(Keys::KEY_CFG_TENANT_CAPS)
          p.smembers(Keys::KEY_CFG_PAUSED_TENANTS)
          p.get(Keys::KEY_VIEW_TENANTS)
          p.get(Keys::KEY_VIEW_OVERVIEW)
        end
      end
      t_snap = Queue.safe_json(t_snap_raw) || {}
      ov = Queue.safe_json(ov_raw) || {}
      paused_set = Array(paused).to_set
      inf_time = t_snap["inflight_time"] || {}
      inf_tp = t_snap["inflight_throughput"] || {}
      fair_depths = ov["fair_depths"] || {}

      ready_by_t = Hash.new(0)
      fair_depths.each do |k, n|
        _lane, _rt, tnt = k.split(":", 3)
        ready_by_t[tnt] += n.to_i if tnt
      end

      ids = ((weights || {}).keys | (caps || {}).keys | paused_set.to_a | inf_time.keys | inf_tp.keys | ready_by_t.keys).sort
      ids.map do |tnt|
        {
          tenant_id: tnt,
          weight: (weights && weights[tnt]) ? weights[tnt].to_f : 1.0,
          custom_weight: !!(weights && weights.key?(tnt)),
          max_in_flight: (caps && caps[tnt]) ? caps[tnt].to_i : nil,
          paused: paused_set.include?(tnt),
          ready: ready_by_t[tnt],
          inflight_time: inf_time[tnt].to_i,
          inflight_throughput: inf_tp[tnt].to_i
        }
      end
    end

    def find(tenant_id, client: KBatch.client)
      tnt = tenant_id.to_s.strip
      return nil if tnt.empty?

      all(client: client).find { |t| t[:tenant_id] == tnt } || {
        tenant_id: tnt, weight: 1.0, custom_weight: false, max_in_flight: nil,
        paused: false, ready: 0, inflight_time: 0, inflight_throughput: 0
      }
    end

    def pause!(tenant_id, by: "ruby_api", client: KBatch.client)
      set_paused!(tenant_id, true, by: by, client: client)
    end

    def unpause!(tenant_id, by: "ruby_api", client: KBatch.client)
      set_paused!(tenant_id, false, by: by, client: client)
    end
    alias resume! unpause!

    def set_paused!(tenant_id, paused, by: "ruby_api", client: KBatch.client)
      tnt = validate_tenant!(tenant_id)
      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json(paused ? "pause_tenant" : "resume_tenant", { "tenant_id" => tnt }, by, now_ms)
      client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_TENANT_WEIGHTS, Keys::KEY_CFG_TENANT_CAPS, Keys::KEY_CFG_PAUSED_TENANTS, Keys::KEY_AUDIT_LOG],
          argv: ["tenant_config", tnt, "keep", "", "keep", "", paused ? "1" : "0", Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      paused
    end

    def set_weight!(tenant_id, weight: :keep, max_in_flight: :keep, by: "ruby_api", client: KBatch.client)
      tnt = validate_tenant!(tenant_id)
      w_mode = "keep"
      w_val = ""
      if weight != :keep
        if weight.nil?
          w_mode = "del"
        else
          wf = Float(weight)
          raise ArgumentError, "weight must be > 0 (pause the tenant instead)" unless wf.positive?

          w_mode = "set"
          w_val = wf.to_s
        end
      end

      c_mode = "keep"
      c_val = ""
      if max_in_flight != :keep
        if max_in_flight.nil? || Integer(max_in_flight) <= 0
          c_mode = "del"
        else
          c_mode = "set"
          c_val = Integer(max_in_flight).to_s
        end
      end

      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("tenant_weight", { "tenant_id" => tnt, "weight" => w_val, "max_in_flight" => c_val }, by, now_ms)
      client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_TENANT_WEIGHTS, Keys::KEY_CFG_TENANT_CAPS, Keys::KEY_CFG_PAUSED_TENANTS, Keys::KEY_AUDIT_LOG],
          argv: ["tenant_config", tnt, w_mode, w_val, c_mode, c_val, "keep", Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      find(tnt, client: client)
    end

    def reset!(tenant_id, by: "ruby_api", client: KBatch.client)
      tnt = validate_tenant!(tenant_id)
      now_ms = (Time.now.to_f * 1000).to_i
      audit = Ops.build_audit_json("tenant_reset", { "tenant_id" => tnt }, by, now_ms)
      client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_TENANT_WEIGHTS, Keys::KEY_CFG_TENANT_CAPS, Keys::KEY_CFG_PAUSED_TENANTS, Keys::KEY_AUDIT_LOG],
          argv: ["tenant_config", tnt, "del", "", "del", "", "0", Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      true
    end

    def reset_vtime!(tenant_id = nil, wait: false, timeout: 15, by: "ruby_api", client: KBatch.client)
      Ops.submit("reset_vtime", params: { "tenant_id" => tenant_id.to_s.strip }, by: by, wait: wait, timeout: timeout, client: client)
    end

    def guard_config(client: KBatch.client)
      raw = client.redis_pool.with { |r| r.hgetall(Keys::KEY_CFG_TENANT_GUARD) } || {}
      {
        enabled: %w[true 1].include?(raw["enabled"].to_s),
        min_samples: (raw["min_samples"] || 20).to_i,
        error_rate_threshold: (raw["error_rate_threshold"] || 0.5).to_f,
        action: raw["action"].to_s.empty? ? "throttle" : raw["action"].to_s
      }
    end

    def configure_guard!(enabled:, min_samples: 20, error_rate_threshold: 0.5, action: "throttle", by: "ruby_api", client: KBatch.client)
      samples = Integer(min_samples)
      raise ArgumentError, "min_samples must be > 0" unless samples.positive?

      thresh = Float(error_rate_threshold)
      raise ArgumentError, "error_rate_threshold must be between 0.0 and 1.0" unless thresh.positive? && thresh <= 1.0

      act = action.to_s.strip
      raise ArgumentError, "action must be 'throttle' or 'pause'" unless GUARD_ACTIONS.include?(act)

      now_ms = (Time.now.to_f * 1000).to_i
      fields = { "enabled" => (!!enabled).to_s, "min_samples" => samples.to_s, "error_rate_threshold" => thresh.to_s, "action" => act }
      audit = Ops.build_audit_json("tenant_guard", fields, by, now_ms)
      client.redis_pool.with do |r|
        LuaScripts.eval_script(
          r, :mutate_config,
          keys: [Keys::KEY_CFG_TENANT_GUARD, Keys::KEY_AUDIT_LOG],
          argv: ["tenant_guard", fields["enabled"], fields["min_samples"], fields["error_rate_threshold"], fields["action"], Keys::CHANNEL_CONFIG_CHANGED, audit]
        )
      end
      guard_config(client: client)
    end

    def validate_tenant!(tenant_id)
      tnt = tenant_id.to_s.strip
      raise ArgumentError, "tenant_id must not be empty" if tnt.empty?

      tnt
    end
  end

  # Registered Go + Ruby worker handlers (from Redis kb:cfg:handlers + in-process Ruby registrations).
  module Handlers
    module_function

    def all(client: KBatch.client)
      raw = client.redis_pool.with { |r| r.hgetall(Keys::KEY_CFG_HANDLERS) } || {}
      merged = Worker.registered_specs.dup
      raw.each do |jt, json|
        spec = Queue.safe_json(json)
        merged[jt] = spec if spec.is_a?(Hash)
      end
      merged.sort.to_h
    end

    def find(job_type, client: KBatch.client)
      jt = job_type.to_s.strip
      return nil if jt.empty?

      raw = client.redis_pool.with { |r| r.hget(Keys::KEY_CFG_HANDLERS, jt) }
      Queue.safe_json(raw) || Worker.registered_specs[jt]
    end
  end

  # Bounded operator & API audit log (capped at newest 1,000 entries in Redis).
  module AuditLog
    module_function

    def recent(limit = 100, client: KBatch.client)
      lim = Integer(limit).clamp(1, 1000)
      Web::Queries.new(client.redis_pool).audit(lim)
    end
  end

  # Sidekiq::Stats-style cluster-wide metrics & health summary.
  # Reads O(1) Redis counters/hashes + pre-aggregated Kafka lag snapshots (never scans job payloads).
  class Stats
    attr_reader :client

    def initialize(client: KBatch.client)
      @client = client
      reload!
    end

    def reload!
      @stats_raw, @b_counts_raw, @leases_n, @sched_p, @sched_i, @dlt_n, @cb_n, @del_n, @dlt_ob_n, @sched_raw = @client.redis_pool.with do |r|
        r.pipelined do |p|
          p.hgetall(Keys::KEY_STATS_TOTAL)
          p.hgetall(Keys::KEY_BATCH_COUNTS)
          p.zcard(Keys::KEY_LEASES_ZSET)
          p.zcard(Keys::KEY_SCHED_PENDING)
          p.zcard(Keys::KEY_SCHED_INFLIGHT)
          p.zcard(Keys::KEY_VIEW_DLT_ZSET)
          p.llen(Keys::KEY_OUTBOX_CALLBACKS)
          p.llen(Keys::KEY_OUTBOX_DELAYED)
          p.llen(Keys::KEY_OUTBOX_DLT)
          p.get(Keys::KEY_VIEW_SCHED)
        end
      end
      @stats_raw ||= {}
      @b_counts_raw ||= {}
      @queues_list = Queue.all(client: @client)
      @procs = ProcessSet.new(client: @client)
      self
    end

    # Cumulative lifetime outcomes across Go + Ruby workers.
    def processed = @stats_raw["ok"].to_i
    def retried = @stats_raw["retry"].to_i
    def dead_lettered = @stats_raw["dlt"].to_i
    def failed = retried + dead_lettered
    def expired = @stats_raw["expired"].to_i
    def rescheduled = @stats_raw["resched"].to_i
    def spooled = @stats_raw["spooled"].to_i

    # Live pipeline counts (O(1) even with 100M jobs on Kafka).
    def ready_size = @queues_list.sum(&:ready_size)
    def kafka_backlog = @queues_list.sum(&:kafka_backlog)
    def enqueued = ready_size + kafka_backlog
    def running_size = @leases_n.to_i

    def retry_size
      (Queue.safe_json(@sched_raw) || {})["retries"].to_i
    end

    def tier_delayed_size
      s = Queue.safe_json(@sched_raw) || {}
      s["tier_retries"].to_i + s["tier_scheduled"].to_i
    end

    def scheduled_size
      total = @sched_p.to_i + @sched_i.to_i + tier_delayed_size
      [total - retry_size, 0].max
    end

    def dead_size = @dlt_n.to_i
    def outbox_size = @cb_n.to_i + @del_n.to_i + @dlt_ob_n.to_i
    def jobs_left = enqueued + running_size + @sched_p.to_i + @sched_i.to_i + tier_delayed_size + outbox_size

    def workers_size = @procs.size
    def control_pods_size = @procs.control_pods.size
    def busy_slots = @procs.busy_slots
    def total_concurrency = @procs.total_concurrency

    # Sidekiq::Stats#queues parity: { "default" => waiting_count, ... }
    def queues
      @queues_list.to_h { |q| [q.name, q.size] }
    end

    def batches
      {
        running: [@b_counts_raw["running"].to_i, 0].max,
        success: [@b_counts_raw["success"].to_i, 0].max,
        complete: [@b_counts_raw["complete"].to_i, 0].max,
        cancelled: [@b_counts_raw["cancelled"].to_i, 0].max
      }
    end

    def by_queue
      Queue.parse_queue_stats(@stats_raw)
    end

    def by_job_type
      out = Hash.new { |h, k| h[k] = { ok: 0, retry: 0, dlt: 0, expired: 0, resched: 0 } }
      @stats_raw.each do |field, val|
        next unless field.start_with?("t:")

        body = field[2..]
        idx = body.rindex(":")
        next unless idx

        jt = body[0...idx]
        metric = body[(idx + 1)..]
        out[jt][metric.to_sym] = val.to_i if %w[ok retry dlt expired resched].include?(metric)
      end
      out.to_h
    end

    def performance(range = "1h")
      Web::Queries.new(@client.redis_pool).performance(range.to_s)
    end

    def health
      Web::Queries.new(@client.redis_pool).health
    end

    def healthy?
      health[:checks].none? { |c| c["level"] == "critical" }
    end

    def to_h
      {
        processed: processed,
        failed: failed,
        retried: retried,
        dead_lettered: dead_lettered,
        expired: expired,
        rescheduled: rescheduled,
        spooled: spooled,
        enqueued: enqueued,
        ready_size: ready_size,
        kafka_backlog: kafka_backlog,
        running_size: running_size,
        scheduled_size: scheduled_size,
        retry_size: retry_size,
        dead_size: dead_size,
        outbox_size: outbox_size,
        jobs_left: jobs_left,
        workers_size: workers_size,
        control_pods_size: control_pods_size,
        busy_slots: busy_slots,
        total_concurrency: total_concurrency,
        queues: queues,
        batches: batches
      }
    end
  end
end
