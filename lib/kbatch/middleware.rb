# frozen_string_literal: true

module KBatch
  # Ordered middleware list in the style of Sidekiq. Entries are either a class (instantiated
  # per invocation with the args given to #add) or any object that responds to #call. Every
  # entry wraps the rest of the chain:
  #
  #   class Audit
  #     def call(worker, env)      # server middleware
  #       started = Time.now
  #       yield                    # run the rest of the chain and the job
  #     ensure
  #       Rails.logger.info("#{env['type']} took #{Time.now - started}s")
  #     end
  #   end
  #   KBatch.configure { |c| c.server_middleware.add(Audit) }
  #
  # Client middleware has the signature #call(env) and runs once per enqueued job before it is
  # produced. It may mutate env; not yielding skips the job (it is not produced and not counted
  # in its batch). Server middleware has the signature #call(worker, env); not yielding skips
  # the job, which is then acknowledged as done.
  class MiddlewareChain
    include Enumerable

    Entry = Struct.new(:klass, :args)

    def initialize
      @entries = []
      @mutex = Mutex.new
    end

    def add(klass, *args)
      @mutex.synchronize do
        @entries.reject! { |e| e.klass == klass }
        @entries << Entry.new(klass, args)
      end
      self
    end
    alias << add

    def prepend(klass, *args)
      @mutex.synchronize do
        @entries.reject! { |e| e.klass == klass }
        @entries.unshift(Entry.new(klass, args))
      end
      self
    end

    def remove(klass)
      @mutex.synchronize { @entries.reject! { |e| e.klass == klass } }
      self
    end

    def clear
      @mutex.synchronize { @entries.clear }
      self
    end

    def each(&block)
      @mutex.synchronize { @entries.dup }.each(&block)
    end

    def empty?
      @mutex.synchronize { @entries.empty? }
    end

    # Runs the chain around the block. Returns the block's value, or nil if a middleware
    # declined to yield.
    def invoke(*call_args, &final)
      entries = @mutex.synchronize { @entries.dup }
      return final.call if entries.empty?

      chain = entries.map do |e|
        e.klass.is_a?(Class) ? e.klass.new(*e.args) : e.klass
      end
      traverse = lambda do |i|
        if i >= chain.size
          final.call
        else
          chain[i].call(*call_args) { traverse.call(i + 1) }
        end
      end
      traverse.call(0)
    end
  end
end
