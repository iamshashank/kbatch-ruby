# frozen_string_literal: true

require "logger"
require "securerandom"
require "socket"

module KBatch
  # Vendor-neutral observability layer supporting:
  #  - W3C traceparent / tracestate distributed tracing across Go <-> Ruby
  #  - Automatic New Relic Ruby Agent transactions & distributed trace linking
  #  - Automatic Datadog (ddtrace / datadog) spans
  #  - Automatic OpenTelemetry Ruby spans
  #  - ActiveSupport::Notifications ("enqueue.kbatch", "perform.kbatch", "dead_letter.kbatch")
  #  - DogStatsD UDP metrics for Datadog / Grafana / New Relic Infrastructure
  class Telemetry
    attr_reader :service_name, :env, :logger

    def initialize(service_name: nil, env: nil, dogstatsd_addr: nil, logger: nil)
      @service_name = service_name || ENV["KBATCH_SERVICE_NAME"] || ENV["OTEL_SERVICE_NAME"] || ENV["DD_SERVICE"] || "kbatch-ruby"
      @env = env || ENV["KBATCH_ENV"] || ENV["DD_ENV"] || ENV["NEW_RELIC_ENVIRONMENT"] || ENV["RAILS_ENV"] || "production"
      @logger = logger || default_logger
      @dsd_addr = dogstatsd_addr || ENV["KBATCH_DOGSTATSD_ADDR"] || default_dd_addr
      @udp = build_udp_socket(@dsd_addr)
      @mutex = Mutex.new
    end

    def current_or_new_traceparent(incoming_tp = nil)
      if incoming_tp.is_a?(String) && valid_traceparent?(incoming_tp)
        parts = incoming_tp.strip.split("-")
        return ["00-#{parts[1]}-#{SecureRandom.hex(8)}-01", parts[1]]
      end

      # Propagate active New Relic distributed trace header from web/parent transaction if present
      if defined?(::NewRelic::Agent::DistributedTracing) &&
         ::NewRelic::Agent::DistributedTracing.respond_to?(:insert_distributed_trace_headers)
        nr_hdrs = {}
        ::NewRelic::Agent::DistributedTracing.insert_distributed_trace_headers(nr_hdrs) rescue nil
        nr_tp = nr_hdrs["traceparent"] || nr_hdrs[:traceparent]
        if nr_tp.is_a?(String) && valid_traceparent?(nr_tp)
          return [nr_tp.strip, nr_tp.strip.split("-")[1]]
        end
      end

      # Check OpenTelemetry current span if active in host Rails app
      if defined?(::OpenTelemetry::Trace)
        span = ::OpenTelemetry::Trace.current_span
        ctx = span&.context
        if ctx && ctx.valid?
          return ["00-#{ctx.hex_trace_id}-#{SecureRandom.hex(8)}-01", ctx.hex_trace_id]
        end
      end

      tid = SecureRandom.hex(16)
      ["00-#{tid}-#{SecureRandom.hex(8)}-01", tid]
    end

    def valid_traceparent?(tp)
      return false unless tp.is_a?(String)

      parts = tp.strip.split("-")
      parts.size == 4 && parts[1].bytesize == 32 && parts[2].bytesize == 16 && parts[3].bytesize == 2
    end

    # Wraps worker #perform in New Relic, Datadog, OpenTelemetry, and ActiveSupport::Notifications.
    def trace_perform(envelope)
      job_type = envelope["type"].to_s
      queue    = envelope["q"].to_s
      tp       = envelope["tp"].to_s
      _, trace_id = current_or_new_traceparent(tp)

      payload = {
        job_id: envelope["id"],
        job_type: job_type,
        queue: queue,
        tenant_id: envelope["tnt"],
        batch_id: envelope["bid"],
        trace_id: trace_id
      }

      run_core = proc do
        if defined?(::ActiveSupport::Notifications)
          ::ActiveSupport::Notifications.instrument("perform.kbatch", payload) { yield(trace_id) }
        else
          yield(trace_id)
        end
      end

      run_otel = proc do
        if defined?(::OpenTelemetry) && ::OpenTelemetry.respond_to?(:tracer_provider)
          tracer = ::OpenTelemetry.tracer_provider.tracer("kbatch", KBatch::VERSION)
          tracer.in_span("kbatch.perform.#{job_type}", attributes: payload.transform_keys(&:to_s).transform_values(&:to_s), kind: :consumer) do
            run_core.call
          end
        else
          run_core.call
        end
      end

      run_dd = proc do
        if defined?(::Datadog::Tracing)
          ::Datadog::Tracing.trace("kbatch.perform", service: @service_name, resource: job_type, tags: payload) do
            run_otel.call
          end
        else
          run_otel.call
        end
      end

      if defined?(::NewRelic::Agent::Tracer)
        ::NewRelic::Agent::Tracer.in_transaction(name: "OtherTransaction/KBatch/#{job_type}", category: :task) do
          if tp && !tp.empty? && ::NewRelic::Agent::DistributedTracing.respond_to?(:accept_distributed_trace_headers)
            ::NewRelic::Agent::DistributedTracing.accept_distributed_trace_headers({ "traceparent" => tp }, "Kafka") rescue nil
          end
          if defined?(::NewRelic::Agent) && ::NewRelic::Agent.respond_to?(:add_custom_attributes)
            ::NewRelic::Agent.add_custom_attributes(
              "kbatch.job_id" => envelope["id"].to_s,
              "kbatch.job_type" => job_type,
              "kbatch.queue" => queue,
              "kbatch.tenant_id" => envelope["tnt"].to_s,
              "kbatch.batch_id" => envelope["bid"].to_s,
              "kbatch.attempt" => envelope["att"].to_i
            ) rescue nil
          end
          begin
            run_dd.call
          rescue Exception => e # rubocop:disable Lint/RescueException
            if defined?(::NewRelic::Agent) && ::NewRelic::Agent.respond_to?(:notice_error) && !e.is_a?(OverLimitError)
              ::NewRelic::Agent.notice_error(e, custom_params: {
                job_id: envelope["id"], job_type: job_type, queue: queue,
                tenant_id: envelope["tnt"], attempt: envelope["att"].to_i
              }) rescue nil
            end
            raise
          end
        end
      else
        run_dd.call
      end
    end

    def inc_counter(name, delta = 1, tags = {})
      send_dsd("#{name}:#{delta}|c#{format_tags(tags)}")
    end

    def set_gauge(name, value, tags = {})
      send_dsd("#{name}:#{value}|g#{format_tags(tags)}")
    end

    def observe_histogram(name, value, tags = {})
      send_dsd("#{name}:#{value}|d#{format_tags(tags)}")
    end

    def log_info(msg, fields = {})
      @logger.info(format_log(msg, fields))
    end

    def log_warn(msg, fields = {})
      @logger.warn(format_log(msg, fields))
    end

    def log_error(msg, fields = {})
      @logger.error(format_log(msg, fields))
    end

    private

    def format_log(msg, fields)
      Oj.dump({ msg: msg, service: @service_name, env: @env, ts: Time.now.utc.iso8601(3) }.merge(fields), mode: :compat)
    end

    def default_logger
      l = Logger.new($stderr)
      l.level = Logger::INFO
      l
    end

    def default_dd_addr
      return nil if ENV["DD_AGENT_HOST"].to_s.strip.empty?

      port = ENV["DD_DOGSTATSD_PORT"].to_s.strip
      port = "8125" if port.empty?
      "#{ENV['DD_AGENT_HOST']}:#{port}"
    end

    def build_udp_socket(addr)
      return nil if addr.to_s.strip.empty?

      host, port = addr.split(":", 2)
      sock = UDPSocket.new
      sock.connect(host, Integer(port || 8125))
      sock
    rescue StandardError
      nil
    end

    def send_dsd(packet)
      return unless @udp

      @mutex.synchronize { @udp.send(packet, 0) }
    rescue StandardError
      nil
    end

    def format_tags(tags)
      merged = { "service" => @service_name, "env" => @env }
      tags&.each { |k, v| merged[k.to_s] = v.to_s unless v.nil? }
      "|#" + merged.map { |k, v| "#{k}:#{v}" }.join(",")
    end
  end
end
