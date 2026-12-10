# frozen_string_literal: true

module KBatch
  module Keys
    WIRE_VERSION = 2

    RUNTIME_GO   = "go"
    RUNTIME_RUBY = "ruby"

    FAIR_NONE       = ""
    FAIR_TIME       = "time"
    FAIR_THROUGHPUT = "throughput"

    DEFAULT_QUEUE      = "default"
    CALLBACKS_QUEUE    = "callbacks"
    DEFAULT_PRIORITY   = 50
    MAX_QUEUE_NAME_LEN = 64

    UNIQ_UNTIL_EXECUTED  = "until_executed"
    UNIQ_WHILE_EXECUTING = "while_executing"

    TOPIC_JOBS_PREFIX     = "kbatch.jobs."
    TOPIC_FAIR_TIME       = "kbatch.fair.time"
    TOPIC_FAIR_THROUGHPUT = "kbatch.fair.throughput"
    TOPIC_DELAYED         = "kbatch.delayed"
    TOPIC_DEAD_LETTER     = "kbatch.dead_letter"
    TOPIC_CONFIG          = "kbatch.config"

    TOPIC_RETRY_PREFIX = "kbatch.retry."
    TOPIC_RETRY_15S    = "kbatch.retry.15s"
    TOPIC_RETRY_2M     = "kbatch.retry.2m"
    TOPIC_RETRY_15M    = "kbatch.retry.15m"
    TOPIC_RETRY_2H     = "kbatch.retry.2h"

    TOPIC_SCHED_PREFIX = "kbatch.sched."
    TOPIC_SCHED_2M     = "kbatch.sched.2m"
    TOPIC_SCHED_15M    = "kbatch.sched.15m"
    TOPIC_SCHED_2H     = "kbatch.sched.2h"
    TOPIC_SCHED_24H    = "kbatch.sched.24h"

    RETRY_TIERS = [
      [TOPIC_RETRY_2H,  2 * 3_600 * 1_000],
      [TOPIC_RETRY_15M, 15 * 60 * 1_000],
      [TOPIC_RETRY_2M,  2 * 60 * 1_000],
      [TOPIC_RETRY_15S, 15 * 1_000]
    ].freeze

    SCHED_TIERS = [
      [TOPIC_SCHED_24H, 24 * 3_600 * 1_000],
      [TOPIC_SCHED_2H,  2 * 3_600 * 1_000],
      [TOPIC_SCHED_15M, 15 * 60 * 1_000],
      [TOPIC_SCHED_2M,  2 * 60 * 1_000]
    ].freeze

    CHANNEL_CONFIG_CHANGED = "kb:cfg:changed"

    KEY_CFG_HANDLERS       = "kb:cfg:handlers"
    KEY_CFG_QUEUES         = "kb:cfg:queues"
    KEY_CFG_TENANT_WEIGHTS = "kb:cfg:tenant_weights"
    KEY_CFG_TENANT_CAPS    = "kb:cfg:tenant_caps"
    KEY_CFG_PAUSED_TENANTS = "kb:cfg:paused_tenants"
    KEY_CFG_PAUSED_QUEUES  = "kb:cfg:paused_queues"
    KEY_CFG_TENANT_GUARD   = "kb:cfg:tenant_guard"
    KEY_CFG_CRON           = "kb:cfg:cron"
    KEY_CFG_CLUSTER        = "kb:cfg:cluster"
    KEY_CFG_RATELIMITS     = "kb:cfg:ratelimits"

    KEY_OPS_COMMANDS      = "kb:ops:commands"
    KEY_OPS_RESULT_PREFIX = "kb:ops:result:"

    KEY_VIEW_OVERVIEW   = "kb:view:overview"
    KEY_VIEW_DLT_ZSET   = "kb:view:dlt:index"
    KEY_VIEW_DLT_HASH   = "kb:view:dlt:items"
    KEY_VIEW_CRON_STATE = "kb:view:cron_state"
    KEY_VIEW_TENANTS    = "kb:view:tenants"
    KEY_VIEW_ALERTS     = "kb:view:alerts"
    KEY_VIEW_LAG        = "kb:view:lag"
    KEY_VIEW_BUSY       = "kb:view:busy"
    KEY_VIEW_HEALTH     = "kb:view:health"
    KEY_VIEW_SCHED      = "kb:view:sched"
    KEY_AUDIT_LOG       = "kb:audit"
    KEY_LIVE_CONTROL_PREFIX = "kb:live:control:"
    SCHED_META_SEP      = "\x1f"

    KEY_ACTIVE_QUEUES_SET = "kb:queues:active"
    KEY_LEASES_ZSET       = "kb:leases"
    KEY_INFLIGHT_PREFIX   = "kb:inflight:"
    KEY_FENCE_SEQ         = "kb:fence:seq"

    KEY_OUTBOX_CALLBACKS = "kb:outbox:callbacks"

    KEY_STATS_TOTAL = "kb:stats:total" # HASH of cumulative job counters (written by ack_batch.lua)
    KEY_OUTBOX_DELAYED   = "kb:outbox:delayed"
    KEY_OUTBOX_DLT       = "kb:outbox:dlt"

    KEY_SCHED_PENDING  = "kb:sched:pending"
    KEY_SCHED_INFLIGHT = "kb:sched:inflight"

    KEY_BATCH_COUNTS    = "kb:b:counts"
    KEY_BATCH_INDEX_ALL = "kb:b:index:all"
    KEY_BATCH_INDEX_RUN = "kb:b:index:running"
    KEY_BATCH_INDEX_DONE = "kb:b:index:done"
    KEY_BATCH_CANCELLED = "kb:b:index:cancelled"

    KEY_UNIQ_PREFIX        = "kb:uniq:".b
    KEY_LIVE_WORKER_PREFIX = "kb:live:worker:"

    module_function

    def sanitize_name(name)
      s = name.to_s.strip
      return DEFAULT_QUEUE if s.empty?

      s = s.byteslice(0, MAX_QUEUE_NAME_LEN) if s.bytesize > MAX_QUEUE_NAME_LEN
      s.gsub(/[^a-zA-Z0-9_.-]/, "_")
    end

    # Selects the next Kafka topic for env at now_ms and stamps env["hop_at"] when routing into a
    # fixed-step Kafka delay tier (byte-for-byte parity with Go protocol.RouteDelayedTopic).
    def route_delayed_topic(env, now_ms)
      rem = env["run_at"].to_i - now_ms
      if rem <= 0
        env.delete("run_at")
        env.delete("hop_at")
        ft = fair_topic(env["fair"], env["rt"])
        return ft if ft

        return jobs_topic(env["q"], env["rt"])
      end

      tiers = env["att"].to_i.positive? || env["rs"].to_i.positive? ? RETRY_TIERS : SCHED_TIERS
      tiers.each do |(topic, step_ms)|
        if rem >= step_ms
          env["hop_at"] = now_ms + step_ms
          return topic
        end
      end

      env.delete("hop_at")
      TOPIC_DELAYED
    end

    def normalize_runtime(rt)
      rt.to_s.strip.downcase == RUNTIME_RUBY ? RUNTIME_RUBY : RUNTIME_GO
    end

    def jobs_topic(queue, runtime = nil)
      q = sanitize_name(queue)
      return "#{TOPIC_JOBS_PREFIX}#{q}" if runtime.nil? || runtime.to_s.empty?

      "#{TOPIC_JOBS_PREFIX}#{normalize_runtime(runtime)}.#{q}"
    end

    def fair_topic(lane, runtime = nil)
      base = case lane.to_s
             when FAIR_TIME then TOPIC_FAIR_TIME
             when FAIR_THROUGHPUT then TOPIC_FAIR_THROUGHPUT
             end
      return nil if base.nil?
      return base if runtime.nil? || runtime.to_s.empty?

      "#{base}.#{normalize_runtime(runtime)}"
    end

    def queue_from_jobs_topic(topic)
      rest = topic.delete_prefix(TOPIC_JOBS_PREFIX)
      return rest.delete_prefix("#{RUNTIME_GO}.") if rest.start_with?("#{RUNTIME_GO}.")
      return rest.delete_prefix("#{RUNTIME_RUBY}.") if rest.start_with?("#{RUNTIME_RUBY}.")

      rest
    end

    def perf_minute_key(minute)
      "kb:perf:min:#{minute}"
    end

    def ready_key_from_desc(desc)
      "kb:q:#{desc}:ready"
    end

    def fair_ready_key(lane, runtime, tenant)
      "kb:fair:#{lane}:ready:#{runtime}:#{tenant}"
    end

    def batch_key(bid)
      "kb:b:#{bid}"
    end

    def batch_seq_key(bid)
      "kb:b:#{bid}:seq"
    end

    def batch_touchbit_key(bid)
      "kb:b:#{bid}:touchbit"
    end

    def batch_okbit_key(bid)
      "kb:b:#{bid}:okbit"
    end

    def batch_failbit_key(bid)
      "kb:b:#{bid}:failbit"
    end
  end
end
