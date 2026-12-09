# frozen_string_literal: true

require "connection_pool"
require "redis"

module KBatch
  class Error < StandardError; end
  class PermanentError < Error; end
  class BatchCancelledError < Error; end
  class BatchNotFoundError < Error; end
  class BatchAlreadySealedError < Error; end
  class OpsTimeoutError < Error; end
  class OpsQueueFullError < Error; end
  class SpillBufferFullError < Error; end

  # Raised when some jobs of an enqueue call were not durably written to Kafka.
  # #results mirrors the enqueue_many return value; failed entries carry :error.
  class ProduceError < Error
    attr_reader :results

    def initialize(results, first_error)
      @results = results
      failed = results.count { |r| r[:error] }
      super("kbatch: #{failed} job(s) not produced: #{first_error&.message}")
    end
  end

  class RetryAfterError < Error
    attr_reader :delay_sec

    def initialize(message, delay_sec:)
      super(message)
      @delay_sec = delay_sec.to_f
    end
  end

  class Configuration
    attr_accessor :brokers, :redis_url, :redis_pool_size,
                  :rate_limit_redis_url, :rate_limit_redis_pool_size,
                  :rate_limiting_enabled,
                  :service_name, :env,
                  :concurrency, :workers, :prefetch, :queues, :lease_ttl_sec,
                  :global_fair_budget, :web_auth, :web_actor,
                  :drain_timeout_sec, :spill_to_redis, :max_spill_size, :arg_crypt

    # Middleware chains (see KBatch::MiddlewareChain). Client middleware wraps each enqueued job
    # before it is produced; server middleware wraps each job's #perform in the worker.

    attr_reader :client_middleware, :server_middleware

    def initialize
      raw_brokers = ENV.fetch("KBATCH_BROKERS", "localhost:9092")
      @brokers = raw_brokers.split(",").map(&:strip).reject(&:empty?)
      @brokers = ["localhost:9092"] if @brokers.empty?
      @redis_url = ENV.fetch("KBATCH_REDIS_URL", "redis://localhost:6379/0")
      @redis_pool_size = Integer(ENV.fetch("KBATCH_REDIS_POOL", "20"))
      # Optional dedicated Redis for KBatch::RateLimit (offloads rate_limit.lua from the core Redis
      # primary at 50M+ jobs/hr). Nil/empty reuses @redis_url with zero extra connections.
      @rate_limit_redis_url = ENV["KBATCH_RATE_LIMIT_REDIS_URL"]
      @rate_limit_redis_pool_size = Integer(ENV.fetch("KBATCH_RATE_LIMIT_REDIS_POOL", @redis_pool_size.to_s))
      rl_env = ENV.fetch("KBATCH_RATE_LIMITING_ENABLED", "1").to_s.strip.downcase
      @rate_limiting_enabled = !%w[0 false off no].include?(rl_env)
      @service_name = ENV["KBATCH_SERVICE_NAME"]
      @env = ENV["KBATCH_ENV"] || ENV["RAILS_ENV"] || "production"
      @concurrency = Integer(ENV.fetch("KBATCH_CONCURRENCY", "4"))
      @workers = Integer(ENV.fetch("KBATCH_WORKERS", "0")) # 0 = auto Etc.nprocessors
      @prefetch = Integer(ENV.fetch("KBATCH_PREFETCH", "1"))
      @queues = [] # empty = all queues for ruby runtime
      @lease_ttl_sec = Float(ENV.fetch("KBATCH_LEASE_TTL_SEC", "180"))
      @global_fair_budget = 256
      @client_middleware = MiddlewareChain.new
      @server_middleware = MiddlewareChain.new
      # Seconds to wait for in-flight jobs on TERM (0 = default 30s). Negative or "unlimited" waits
      # for every job; leases keep being renewed, so the orchestrator's termination grace period is
      # the only limit.
      @drain_timeout_sec = parse_drain(ENV.fetch("KBATCH_DRAIN_TIMEOUT", "30"))
      # When Kafka rejects a produce, spill the job to the Redis outbox (the control plane forwards
      # it once Kafka recovers) instead of raising ProduceError.
      @spill_to_redis = ENV.fetch("KBATCH_SPILL", "1") != "0"
      # Hard cap on kb:outbox:callbacks items accepted via client spill during a Kafka outage so
      # Redis coordinator memory stays bounded even under sustained producer load.
      @max_spill_size = Integer(ENV.fetch("KBATCH_MAX_SPILL", "100000"))
      @arg_crypt = nil # KBatch::ArgCrypt; defaults to KBATCH_ENCRYPTION_KEYS when unset
      @web_auth = nil
      @web_actor = nil # ->(env) { env["warden"]&.user&.email } : recorded in the audit log
    end

    # The keyring used to encrypt / decrypt job args, or nil when encryption is not configured.
    def crypt
      @arg_crypt ||= ArgCrypt.from_env
    end

    private

    def parse_drain(raw)
      return -1.0 if raw.to_s.strip.downcase == "unlimited"

      Float(raw)
    end
  end
end
