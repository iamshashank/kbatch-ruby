# frozen_string_literal: true

require "json"
require "securerandom"

module KBatch
  # Raised by a rate limiter when the job may not run yet. The worker engine reschedules the job
  # after #retry_in seconds WITHOUT consuming a retry attempt, up to MAX_RESCHEDULES times, after
  # which it is treated as an ordinary failure (Sidekiq Enterprise semantics).
  class OverLimitError < Error
    attr_reader :limiter, :retry_in

    # poll: retry_in is a polling interval, not the exact time capacity returns (concurrent
    # limiters cannot know when a holder finishes); the engine backs off more per reschedule.
    def poll?
      @poll
    end

    def initialize(limiter, retry_in, poll: false)
      @limiter = limiter
      @poll = poll
      @retry_in = retry_in.to_f
      super("rate limit #{limiter.inspect} exceeded; retry in #{format('%.2f', @retry_in)}s")
    end
  end

  # Redis-backed limiters shared by every pod and runtime (same Lua script and key layout as
  # kbatch-go's limiter package).
  #
  #   API = KBatch::RateLimit.concurrent("stripe-api", 10, lease: 300)
  #   def perform(args)
  #     API.within { call_stripe(args) }   # raises OverLimitError when full
  #   end
  #
  # Redis errors propagate (the job retries) instead of running the call unthrottled.
  module RateLimit
    KEY_PREFIX = "kb:rl:"
    MAX_RESCHEDULES = 20
    INTERVALS = { second: 1, minute: 60, hour: 3600, day: 86_400 }.freeze
    CFG_CACHE_TTL_SEC = 2.0

    @cfg_mu = Mutex.new
    @cfg_synced_at = 0.0
    @cfg_cluster_on = true
    @cfg_rules = {}

    class << self
      def clear_config_cache!
        @cfg_mu.synchronize do
          @cfg_synced_at = 0.0
          @cfg_cluster_on = true
          @cfg_rules = {}
        end
      end

      def cached_config(redis_pool)
        now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        @cfg_mu.synchronize do
          return [@cfg_cluster_on, @cfg_rules] if (now - @cfg_synced_at) < CFG_CACHE_TTL_SEC
        end

        cluster_on = true
        rules = {}
        begin
          redis_pool.with do |r|
            en_raw, raw_rules = r.pipelined do |pipe|
              pipe.hget(Keys::KEY_CFG_CLUSTER, "rate_limiting_enabled")
              pipe.hgetall(Keys::KEY_CFG_RATELIMITS)
            end
            if en_raw && %w[0 false off no].include?(en_raw.to_s.strip.downcase)
              cluster_on = false
            end
            (raw_rules || {}).each do |k, v|
              parsed = JSON.parse(v)
              rules[k.to_s] = parsed if parsed.is_a?(Hash)
            rescue JSON::ParserError
              next
            end
          end
        rescue StandardError
          # Fail open to last known config / code defaults if config read fails
          return @cfg_mu.synchronize { [@cfg_cluster_on, @cfg_rules] }
        end

        @cfg_mu.synchronize do
          @cfg_synced_at = now
          @cfg_cluster_on = cluster_on
          @cfg_rules = rules
          [@cfg_cluster_on, @cfg_rules]
        end
      end
    end

    class Limiter
      attr_reader :name, :kind, :limit, :span_ms

      def initialize(name, kind, limit, span_sec, redis_pool: nil)
        @name = name.to_s
        @kind = kind
        @limit = [Integer(limit), 1].max
        @span_ms = [(span_sec.to_f * 1000).to_i, 1].max
        @redis_pool = redis_pool
      end

      # Runs the block if admitted, otherwise raises OverLimitError.
      # When rate limiting is disabled globally (KBatch.config.rate_limiting_enabled == false
      # or kb:cfg:cluster["rate_limiting_enabled"] == "false") or for this limiter in
      # kb:cfg:ratelimits, yields immediately with zero Lua execution.
      def within
        active, eff_kind, eff_limit, eff_span_ms = effective_rule
        return yield unless active

        token = SecureRandom.uuid
        ok, wait_ms = acquire(token, eff_kind, eff_limit, eff_span_ms)
        raise OverLimitError.new(@name, wait_ms / 1000.0, poll: eff_kind == :concurrent) unless ok

        begin
          yield
        ensure
          release(token) if eff_kind == :concurrent
        end
      end

      # Non-mutating O(1)/O(log N) usage snapshot for this limiter.
      def info
        active, eff_kind, eff_limit, eff_span_ms = effective_rule
        now = (Time.now.to_f * 1000).to_i
        used, ttl_ms = pool.with do |r|
          case eff_kind
          when :concurrent
            [r.zcount(key, "(#{now}", "+inf").to_i, r.pttl(key).to_i]
          when :window
            step = [eff_span_ms / 25, 1].max
            cutoff = now - eff_span_ms
            fields = r.hgetall(key) || {}
            sum = 0
            fields.each do |bk, cnt|
              b = bk.to_i
              c = cnt.to_i
              next if (b + step) <= cutoff

              if b <= cutoff
                overlap = (b + step) - cutoff
                sum += ((c * overlap) + step - 1) / step
              else
                sum += c
              end
            end
            [sum, r.pttl(key).to_i]
          else
            bkey = "#{key}:#{now - (now % eff_span_ms)}"
            [r.get(bkey).to_i, r.pttl(bkey).to_i]
          end
        end
        {
          name: @name,
          kind: eff_kind,
          limit: eff_limit,
          span_ms: eff_span_ms,
          enabled: active,
          used: [used, 0].max,
          remaining: [eff_limit - [used, 0].max, 0].max,
          ttl_ms: [ttl_ms, 0].max
        }
      end

      def reset!
        RateLimit.reset!(@name, redis_pool: pool)
      end

      private

      def effective_rule
        return [false, @kind, @limit, @span_ms] unless KBatch.config.rate_limiting_enabled

        cluster_on, rules = RateLimit.cached_config(pool)
        return [false, @kind, @limit, @span_ms] unless cluster_on

        ro = rules[@name]
        return [true, @kind, @limit, @span_ms] unless ro

        return [false, @kind, @limit, @span_ms] if ro["enabled"] == false

        k = %w[concurrent window bucket].include?(ro["kind"].to_s) ? ro["kind"].to_sym : @kind
        lim = ro["limit"].to_i >= 1 ? ro["limit"].to_i : @limit
        sp = ro["span_ms"].to_i >= 1 ? ro["span_ms"].to_i : @span_ms
        [true, k, lim, sp]
      end

      def pool
        @redis_pool || KBatch.client.rate_limit_redis_pool
      end

      def key
        "#{KEY_PREFIX}#{@name}"
      end

      def acquire(token, eff_kind = @kind, eff_limit = @limit, eff_span_ms = @span_ms)
        res = pool.with do |r|
          LuaScripts.eval_script(
            r, :rate_limit,
            keys: [key],
            argv: [eff_kind.to_s, eff_limit, eff_span_ms, (Time.now.to_f * 1000).to_i, token]
          )
        end
        [res[0].to_i == 1, res[1].to_i]
      end

      def release(token)
        pool.with { |r| r.zrem(key, token) }
      rescue StandardError
        nil # the lease expires on its own
      end
    end

    module_function

    # At most `limit` blocks inside at once. `lease` (seconds) bounds how long a crashed holder
    # can keep its slot; set it above the longest expected call.
    def concurrent(name, limit, lease: 300, redis_pool: nil)
      Limiter.new(name, :concurrent, limit, lease, redis_pool: redis_pool)
    end

    # At most `limit` calls in any sliding `interval` (seconds or :second/:minute/:hour/:day).
    def window(name, limit, interval, redis_pool: nil)
      Limiter.new(name, :window, limit, span(interval), redis_pool: redis_pool)
    end

    # At most `limit` calls per fixed interval; the count resets at each interval boundary.
    def bucket(name, limit, interval, redis_pool: nil)
      Limiter.new(name, :bucket, limit, span(interval), redis_pool: redis_pool)
    end

    def span(interval)
      interval.is_a?(Symbol) ? INTERVALS.fetch(interval) : interval.to_f
    end

    # Clears a limiter's active leases/counters across concurrent, window, and bucket modes.
    def reset!(name, redis_pool: nil)
      p = redis_pool || KBatch.client.rate_limit_redis_pool
      base = "#{KEY_PREFIX}#{name}"
      p.with do |r|
        keys = [base]
        cursor = "0"
        loop do
          cursor, found = r.scan(cursor, match: "#{base}:*", count: 100)
          keys.concat(found)
          break if cursor == "0" || keys.size > 500
        end
        r.del(*keys.uniq)
      end
    end
  end
end
