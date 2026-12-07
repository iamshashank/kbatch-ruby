# frozen_string_literal: true

require "etc"

module KBatch
  # Copy-on-Write Pre-Forking Multi-Process Supervisor.
  #
  # Because KBatch v2 Ruby workers talk ONLY to Redis (zero librdkafka C threads before fork),
  # Supervisor preloads Rails once in the master process, runs GC.compact for maximum CoW
  # memory sharing, and forks W = Etc.nprocessors OS child processes (each running T threads).
  # Result: 1 Ruby pod saturates 100% of vCPUs with zero MRI GVL contention—even on a 1-partition topic!
  class Supervisor
    def initialize(config: KBatch.config)
      @config = config
      @worker_count = config.workers.positive? ? config.workers : [Etc.nprocessors, 1].max
      @children = {}
      @stopping = false
      @telemetry = Telemetry.new(service_name: config.service_name, env: config.env)
    end

    def run
      GC.compact if GC.respond_to?(:compact)

      %w[INT TERM].each do |sig|
        Signal.trap(sig) do
          @stopping = true
          @children.each_key { |pid| Process.kill("TERM", pid) rescue nil }
        end
      end

      # Rolling restarts: TSTP/USR1 tells every child to stop fetching (in-flight jobs finish),
      # USR2 resumes. Send TERM once the pod reports no busy slots.
      %w[TSTP USR1].each do |sig|
        Signal.trap(sig) { @children.each_key { |pid| Process.kill("TSTP", pid) rescue nil } }
      end
      Signal.trap("USR2") { @children.each_key { |pid| Process.kill("USR2", pid) rescue nil } }

      @telemetry.log_info("starting kbatch ruby supervisor", workers: @worker_count, threads_per_worker: @config.concurrency)
      @worker_count.times { |idx| spawn_child(idx) }

      until @stopping && @children.empty?
        begin
          pid, _status = Process.wait2(-1, Process::WNOHANG)
          if pid
            idx = @children.delete(pid)
            if !@stopping && !idx.nil?
              @telemetry.log_warn("worker child exited unexpectedly; respawning", pid: pid, slot: idx)
              sleep(0.5)
              spawn_child(idx)
            end
          else
            sleep(0.5)
          end
        rescue Errno::ECHILD
          break
        end
      end
    end

    private

    def spawn_child(slot)
      pid = Process.fork do
        $PROGRAM_NAME = "kbatch-worker[#{slot}]"
        ActiveRecord::Base.connection_pool.disconnect! if defined?(ActiveRecord::Base)
        ActiveRecord::Base.establish_connection if defined?(ActiveRecord::Base)

        engine = Worker::Engine.new(config: @config)
        %w[INT TERM].each { |sig| Signal.trap(sig) { engine.stop! } }
        %w[TSTP USR1].each { |sig| Signal.trap(sig) { engine.quiet! } }
        Signal.trap("USR2") { engine.resume! }
        engine.run
        exit!(0)
      end
      @children[pid] = slot
    end
  end
end
