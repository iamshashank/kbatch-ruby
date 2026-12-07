# frozen_string_literal: true

module KBatch
  # Keeps zero-RTT local caches of kb:cfg:* and kb:b:index:cancelled fresh via Redis Pub/Sub + 30s sync.
  class RuntimeWatcher
    def initialize(redis_pool, redis_url:, poll_interval: 30)
      @redis_pool = redis_pool
      @redis_url = redis_url
      @poll_interval = poll_interval
      @mutex = Mutex.new
      @handlers = {}
      @queues = {}
      @weight_sum = 1.0
      @cancelled = {}
      @running = false
      @threads = []
      @last_refresh = 0.0
    end

    # For processes that only enqueue (no background threads): reload handler specs and queue
    # config from Redis at most every +max_age+ seconds, so jobs for handlers registered by other
    # runtimes (Go) pick up their queue, priority, uniqueness and encryption settings. Redis
    # errors keep the previous snapshot. A running watcher already keeps itself fresh.
    def refresh_if_stale!(max_age = 15)
      return if @running

      due = @mutex.synchronize do
        now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        next false if now - @last_refresh < max_age

        @last_refresh = now
        true
      end
      refresh! if due
    end

    def start
      return if @running

      @running = true
      refresh!
      @threads << Thread.new { pubsub_loop }
      @threads << Thread.new { poll_loop }
    end

    def stop
      @running = false
      @sub_redis&.close rescue nil
      @threads.each { |t| t.kill rescue nil }
      @threads.clear
    end

    def refresh!
      raw_h, raw_q, raw_w, raw_c = @redis_pool.with do |r|
        cutoff = ((Time.now.to_f - 172_800) * 1000).to_i
        r.pipelined do |pipe|
          pipe.hgetall(Keys::KEY_CFG_HANDLERS)
          pipe.hgetall(Keys::KEY_CFG_QUEUES)
          pipe.hgetall(Keys::KEY_CFG_TENANT_WEIGHTS)
          pipe.zrangebyscore(Keys::KEY_BATCH_CANCELLED, cutoff, "+inf")
        end
      end

      handlers = {}
      (raw_h || {}).each do |k, v|
        handlers[k] = Oj.load(v, mode: :strict) rescue nil
      end
      handlers.compact!

      queues = {}
      (raw_q || {}).each do |k, v|
        queues[k] = Oj.load(v, mode: :strict) rescue nil
      end
      queues.compact!

      sum_w = 0.0
      (raw_w || {}).each_value do |v|
        f = v.to_f
        sum_w += f if f.positive?
      end
      sum_w = 1.0 if sum_w < 1.0

      now_ms = (Time.now.to_f * 1000).to_i
      @mutex.synchronize do
        @handlers = handlers
        @queues = queues
        @weight_sum = sum_w
        fresh_c = {}
        @cancelled.each { |id, ts| fresh_c[id] = ts if (now_ms - ts) < 300_000 }
        (raw_c || []).each { |id| fresh_c[id] = now_ms }
        @cancelled = fresh_c
      end
    rescue StandardError
      nil
    end

    def handler(job_type)
      @mutex.synchronize { @handlers[job_type.to_s] }
    end

    def queue_config(queue_name)
      @mutex.synchronize { @queues[queue_name.to_s] }
    end

    def weight_sum_hint
      @mutex.synchronize { @weight_sum < 1.0 ? 1.0 : @weight_sum }
    end

    def mark_cancelled_local(batch_id)
      @mutex.synchronize { @cancelled[batch_id.to_s] = (Time.now.to_f * 1000).to_i }
    end

    def batch_cancelled?(batch_id)
      return false if batch_id.nil? || batch_id.empty?

      @mutex.synchronize { @cancelled.key?(batch_id.to_s) }
    end

    private

    def poll_loop
      while @running
        sleep(@poll_interval)
        refresh! if @running
      end
    end

    def pubsub_loop
      while @running
        begin
          @sub_redis = Redis.new(url: @redis_url)
          @sub_redis.subscribe(Keys::CHANNEL_CONFIG_CHANGED) do |on|
            on.message do |_chan, msg|
              if msg.start_with?("cancel:")
                mark_cancelled_local(msg.sub("cancel:", ""))
              else
                refresh!
              end
            end
          end
        rescue StandardError
          sleep(0.5) if @running
        end
      end
    end
  end
end
