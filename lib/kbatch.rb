# frozen_string_literal: true

require_relative "kbatch/version"
require_relative "kbatch/keys"
require_relative "kbatch/codec_uniq"
require_relative "kbatch/middleware"
require_relative "kbatch/configuration"
require_relative "kbatch/arg_crypt"
require_relative "kbatch/rate_limit"
require_relative "kbatch/telemetry"
require_relative "kbatch/lua_scripts"
require_relative "kbatch/watcher"
require_relative "kbatch/client"
require_relative "kbatch/batch"
require_relative "kbatch/worker"
require_relative "kbatch/supervisor"
require_relative "kbatch/web"
require_relative "kbatch/api"

module KBatch
  @mutex = Mutex.new

  class << self
    def config
      @config ||= Configuration.new
    end

    def configure
      yield(config)
    end

    def client
      return @client if @client

      @mutex.synchronize do
        @client ||= Client.new(config: config)
      end
    end

    def reset_client!
      @mutex.synchronize do
        @client&.close
        @client = nil
      end
    end

    def enqueue(job_type, args = {}, **opts)
      client.enqueue(job_type, args, **opts)
    end

    def enqueue_in(delay_sec, job_type, args = {}, **opts)
      client.enqueue_in(delay_sec, job_type, args, **opts)
    end

    def enqueue_at(run_at_time, job_type, args = {}, **opts)
      client.enqueue_at(run_at_time, job_type, args, **opts)
    end

    def enqueue_many(items)
      client.enqueue_many(items)
    end

    # ---------- Sidekiq-style top-level inspection & control helpers ----------

    def stats = client.stats
    def queues = client.queues
    def queue_names = client.queue_names
    def queue_counts = client.queue_counts
    def queue(name = Keys::DEFAULT_QUEUE) = client.queue(name)
    def pause_queue(name, **opts) = client.pause_queue(name, **opts)
    def unpause_queue(name, **opts) = client.unpause_queue(name, **opts)
    alias resume_queue unpause_queue
    def queue_paused?(name) = client.queue_paused?(name)
    def configure_queue(name, **opts) = client.configure_queue(name, **opts)
    def purge_queue(name, **opts) = client.purge_queue(name, **opts)

    def create_batch(**opts, &block) = client.create_batch(**opts, &block)
    def find_batch(batch_id) = client.find_batch(batch_id)
    def batch_exists?(batch_id) = client.batch_exists?(batch_id)
    def cancel_batch(batch_id) = client.cancel_batch(batch_id)
    def delete_batch(batch_id, **opts) = client.delete_batch(batch_id, **opts)
    def batches(filter: :all) = client.batches(filter: filter)
    def batch_counts = client.batch_counts

    def crons = client.crons
    def find_cron(name) = client.find_cron(name)
    def upsert_cron(**opts) = client.upsert_cron(**opts)
    alias create_cron upsert_cron
    def enable_cron(name, **opts) = client.enable_cron(name, **opts)
    def disable_cron(name, **opts) = client.disable_cron(name, **opts)
    def delete_cron(name, **opts) = client.delete_cron(name, **opts)
    def trigger_cron(name, **opts) = client.trigger_cron(name, **opts)

    def scheduled(kind: :all) = client.scheduled(kind: kind)
    def retries = client.retries
    def dead = client.dead
    def processes = client.processes
    def work = client.work
    def tenants = client.tenants
    def handlers = client.handlers
    def health = client.health
    def audit_log(limit = 100) = client.audit_log(limit)
  end
end
