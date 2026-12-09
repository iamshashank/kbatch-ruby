# frozen_string_literal: true

require "rack"
require "securerandom"
require_relative "web/assets"
require_relative "web/queries"

module KBatch
  # Mountable Rack / Rails Engine Operations Console:
  #
  #   # config/routes.rb
  #   authenticate :user, ->(u) { u.admin? } do
  #     mount KBatch::Web => "/kbatch"
  #   end
  #
  # Architecture:
  #  - ZERO Go REST APIs and ZERO Kafka sockets in Rails web pods!
  #  - Reads live snapshots written by Go Control Plane (kb:view:*).
  #  - Mutates declarative settings directly in Redis (kb:cfg:*) + PUBLISHes kb:cfg:changed.
  #  - Pushes Kafka-seeking actions (replay_dlt, purge_queue, trigger_cron) to kb:ops:commands.
  #  - Destructive actions are never deletes: purging a queue dead-letters its jobs (replayable),
  #    and every executed ops command is recorded in the kb:audit log with the operator identity
  #    from KBatch.config.web_actor.
  class Web
    # Live-tunable Tier 2 cluster parameters stored in kb:cfg:cluster and hot-reloaded by Go control pods.
    CLUSTER_CONFIG_SCHEMA = [
      {
        key: "default_plain_window",
        label: "Plain Queue Ready Window",
        unit: "jobs / queue",
        type: "int",
        min: 100,
        max: 100_000,
        default: 5000,
        pod_field: "plain_window",
        startup_field: "startup_plain_window",
        description: "Max ready jobs buffered in Redis per plain queue before Kafka feeder backpressure pauses the partition."
      },
      {
        key: "default_tenant_window",
        label: "Fair Tenant Ready Window",
        unit: "jobs / tenant",
        type: "int",
        min: 10,
        max: 20_000,
        default: 500,
        pod_field: "tenant_window",
        startup_field: "startup_tenant_window",
        description: "Max ready jobs buffered in Redis per active WFQ tenant."
      },
      {
        key: "default_delayed_window",
        label: "Delayed Precision Window",
        unit: "pointers",
        type: "int",
        min: 1000,
        max: 500_000,
        default: 50_000,
        pod_field: "delayed_window",
        startup_field: "startup_delayed_window",
        description: "Max near-horizon pointers in kb:sched:pending before delayed Kafka ingestion pauses."
      },
      {
        key: "max_redis_memory_ratio",
        label: "Redis RAM Circuit Breaker",
        unit: "ratio (0.10–0.95)",
        type: "float",
        min: 0.10,
        max: 0.95,
        default: 0.80,
        pod_field: "max_redis_memory_ratio",
        startup_field: "startup_mem_ratio",
        description: "Pauses Kafka-to-Redis ingestion when Redis used_memory / maxmemory exceeds this ratio (4% hysteresis)."
      },
      {
        key: "poll_batch_max",
        label: "Feeder Kafka Poll Batch",
        unit: "records / poll",
        type: "int",
        min: 10,
        max: 5000,
        default: 500,
        pod_field: "poll_batch_max",
        startup_field: "startup_poll_batch_max",
        description: "Max Kafka records pulled per feeder poll cycle."
      }
    ].freeze

    # Mutating requests must carry this header. Browsers cannot attach custom headers cross-origin
    # without a CORS preflight, so this blocks CSRF from forms / simple requests.
    CSRF_HEADER = "HTTP_X_KBATCH_REQUEST"
    QUEUE_CFG_INT_FIELDS = %w[window_max prefetch max_attempts timeout_ms].freeze

    def self.call(env)
      new.call(env)
    end

    def initialize(client: nil)
      @client = client
    end

    def call(env)
      if KBatch.config.web_auth && !KBatch.config.web_auth.call(env)
        return json_response(401, { error: "unauthorized" })
      end

      req = Rack::Request.new(env)
      path = req.path_info.to_s
      path = "/" if path.empty?

      if req.request_method == "POST" && env[CSRF_HEADER].to_s.empty?
        return json_response(403, { error: "missing X-KBatch-Request header" })
      end

      if req.request_method == "GET" && !path.start_with?("/api/")
        return Assets.serve_file(path) || Assets.spa_shell(script_name: req.script_name)
      end

      if req.request_method == "GET"
        case path
        when %r{\A/api/queues/([^/]+)\z}
          row = queries.queue(Rack::Utils.unescape_path(Regexp.last_match(1)), offset: offset_param(req), limit: limit_param(req), tenant: req.params["tenant"])
          return row ? json_response(200, row) : json_response(404, { error: "queue not found" })
        when %r{\A/api/batches/([^/]+)\z}
          b = queries.batch(Regexp.last_match(1))
          return b ? json_response(200, b) : json_response(404, { error: "batch not found (finished batches expire after 24h)" })
        when %r{\A/api/ops/([^/]+)\z}
          res = queries.ops_result(Regexp.last_match(1))
          return json_response(200, { done: !res.nil?, result: res })
        end
      end

      case [req.request_method, path]
      when ["GET", "/api/bootstrap"]
        json_response(200, { version: KBatch::VERSION, mount: req.script_name.to_s, refresh_ms: 5000 })

      when ["GET", "/api/overview"]
        json_response(200, queries.overview)

      when ["GET", "/api/queues"]
        json_response(200, { queues: queries.queues })

      when ["GET", "/api/busy"]
        json_response(200, queries.busy)

      when ["GET", "/api/scheduled"]
        kind = %w[all scheduled retries].include?(req.params["kind"]) ? req.params["kind"] : "all"
        json_response(200, queries.scheduled(kind: kind, queue: req.params["queue"], offset: offset_param(req), limit: limit_param(req)))

      when ["GET", "/api/performance"]
        json_response(200, queries.performance(req.params["range"].to_s))

      when ["GET", "/api/processes"]
        json_response(200, queries.processes)

      when ["GET", "/api/kafka"]
        json_response(200, queries.kafka)

      when ["GET", "/api/health"]
        json_response(200, queries.health)

      when ["GET", "/api/audit"]
        json_response(200, { items: queries.audit(limit_param(req)) })

      when ["GET", "/api/config"]
        d = fetch_dashboard
        procs = queries.processes
        hlth = queries.health
        overrides, raw_rl = with_redis do |r|
          r.pipelined do |pipe|
            pipe.hgetall(Keys::KEY_CFG_CLUSTER)
            pipe.hgetall(Keys::KEY_CFG_RATELIMITS)
          end
        end
        overrides ||= {}
        raw_rl ||= {}
        cfg = KBatch.config
        enc_ids = cfg.arg_crypt ? cfg.arg_crypt.key_ids : []
        rl_cluster_raw = overrides["rate_limiting_enabled"].to_s.strip.downcase
        rl_cluster_on = !%w[0 false off no].include?(rl_cluster_raw)
        rl_enabled = cfg.rate_limiting_enabled && rl_cluster_on
        rate_limits = raw_rl.map do |name, raw|
          rule = begin
            JSON.parse(raw)
          rescue StandardError
            {}
          end
          kind = %w[concurrent window bucket].include?(rule["kind"].to_s) ? rule["kind"].to_sym : :window
          lim = [rule["limit"].to_i, 1].max
          span_ms = [rule["span_ms"].to_i, 1].max
          en = rule["enabled"] != false
          usage = begin
            RateLimit::Limiter.new(name, kind, lim, span_ms / 1000.0).info
          rescue StandardError
            { used: 0, remaining: lim, ttl_ms: 0 }
          end
          {
            name: name,
            kind: kind.to_s,
            limit: lim,
            span_ms: span_ms,
            enabled: en,
            used: usage[:used].to_i,
            remaining: usage[:remaining].to_i,
            ttl_ms: usage[:ttl_ms].to_i,
            updated_at_ms: rule["updated_at_ms"].to_i
          }
        end.sort_by { |r| r[:name] }
        json_response(200, d.slice(:queues, :paused_queues, :cron_specs, :cron_states, :tenant_guard, :handlers, :tenants).merge(
          cluster_overrides: overrides,
          cluster_schema: CLUSTER_CONFIG_SCHEMA,
          rate_limiting_enabled: rl_enabled,
          rate_limiting_env_enabled: cfg.rate_limiting_enabled,
          rate_limits: rate_limits,
          control_pods: procs[:control_pods],
          workers: procs[:workers],
          redis: hlth[:redis],
          ruby_config: {
            service_name: cfg.service_name,
            env: cfg.env,
            brokers: cfg.brokers,
            redis_pool_size: cfg.redis_pool_size,
            rate_limit_redis_configured: !cfg.rate_limit_redis_url.to_s.empty?,
            rate_limiting_enabled: cfg.rate_limiting_enabled,
            encryption_key_ids: enc_ids,
            spill_to_redis: cfg.spill_to_redis,
            max_spill_size: cfg.max_spill_size,
            global_fair_budget: cfg.global_fair_budget,
            lease_ttl_sec: cfg.lease_ttl_sec
          }
        ))

      when ["POST", "/api/config/rate_limiting"]
        body = parse_body(req)
        enabled = body["enabled"] != false && !%w[0 false off no].include?(body["enabled"].to_s.strip.downcase)
        with_redis do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_CLUSTER, "rate_limiting_enabled", enabled ? "true" : "false")
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "rate_limiting")
          end
        end
        RateLimit.clear_config_cache!
        audit!(env, "rate_limiting_toggle", { "enabled" => enabled })
        json_response(200, { ok: true, enabled: enabled })

      when ["POST", "/api/config/rate_limits"]
        body = parse_body(req)
        name = body["name"].to_s.strip
        return json_response(422, { error: "name is required" }) if name.empty? || name.length > 128

        kind = body["kind"].to_s.strip.downcase
        kind = "window" if kind.empty?
        unless %w[concurrent window bucket].include?(kind)
          return json_response(422, { error: "kind must be concurrent, window, or bucket" })
        end

        limit = Integer(body["limit"])
        span_ms = Integer(body["span_ms"])
        return json_response(422, { error: "limit must be >= 1" }) if limit < 1
        return json_response(422, { error: "span_ms must be >= 1" }) if span_ms < 1

        enabled = body.key?("enabled") ? (body["enabled"] != false) : true
        rule = {
          "name" => name,
          "kind" => kind,
          "limit" => limit,
          "span_ms" => span_ms,
          "enabled" => enabled,
          "updated_at_ms" => (Time.now.to_f * 1000).to_i
        }
        with_redis do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_RATELIMITS, name, JSON.generate(rule))
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "rate_limits")
          end
        end
        RateLimit.clear_config_cache!
        audit!(env, "rate_limit_upsert", rule)
        json_response(200, { ok: true, rule: rule })

      when ["POST", "/api/config/cluster"]
        body = parse_body(req)
        key = body["key"].to_s.strip
        spec = CLUSTER_CONFIG_SCHEMA.find { |s| s[:key] == key }
        return json_response(422, { error: "unknown cluster parameter: #{key}" }) unless spec

        reset = !!body["reset"]
        if reset
          with_redis do |r|
            r.pipelined do |pipe|
              pipe.hdel(Keys::KEY_CFG_CLUSTER, key)
              pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "cluster_config")
            end
          end
          audit!(env, "cluster_config_reset", { "key" => key })
          return json_response(200, { ok: true, key: key, reset: true })
        end

        raw_val = body["value"]
        num = spec[:type] == "float" ? Float(raw_val) : Integer(raw_val)
        if num < spec[:min] || num > spec[:max]
          return json_response(422, { error: "#{key} must be between #{spec[:min]} and #{spec[:max]}" })
        end

        val_str = spec[:type] == "float" ? num.round(4).to_s : num.to_s
        with_redis do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_CLUSTER, key, val_str)
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "cluster_config")
          end
        end
        audit!(env, "cluster_config_set", { "key" => key, "value" => val_str })
        json_response(200, { ok: true, key: key, value: val_str, reset: false })

      when ["GET", "/api/dashboard"]
        json_response(200, fetch_dashboard)

      when ["GET", "/api/batches"]
        json_response(200, fetch_batches(req.params["filter"] || "all", limit_param(req)))

      when ["GET", "/api/dlt"]
        json_response(200, queries.dlt(offset: offset_param(req), limit: limit_param(req)))

      when ["POST", "/api/queues/pause"]
        body = parse_body(req)
        q = queue_name(body["queue"])
        return json_response(422, { error: "queue required" }) if q.nil?

        paused = !!body["paused"]
        if lua_capable?
          paused ? client.pause_queue(q, by: actor(env)) : client.unpause_queue(q, by: actor(env))
        else
          with_redis do |r|
            existing = q.start_with?("fair:") ? nil : (safe_parse(r.hget(Keys::KEY_CFG_QUEUES, q)) || {})
            r.pipelined do |pipe|
              paused ? pipe.sadd(Keys::KEY_CFG_PAUSED_QUEUES, q) : pipe.srem(Keys::KEY_CFG_PAUSED_QUEUES, q)
              if existing
                cfg = existing.merge("queue" => q, "paused" => paused, "updated_at_ms" => now_ms)
                pipe.hset(Keys::KEY_CFG_QUEUES, q, Oj.dump(cfg, mode: :compat))
              end
              pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "queues")
            end
          end
          audit!(env, paused ? "pause_queue" : "resume_queue", { "queue" => q })
        end
        json_response(200, { ok: true, queue: q, paused: paused })

      when ["POST", "/api/queues/purge"]
        body = parse_body(req)
        q = queue_name(body["queue"])
        return json_response(422, { error: "only plain queues can be purged" }) if q.nil? || q.start_with?("fair:")

        json_response(200, enqueue_op(env, "purge_queue", { "queue" => q }, []))

      when ["POST", "/api/scheduled/run_now"]
        body = parse_body(req)
        members = Array(body["members"]).map(&:to_s).reject(&:empty?).first(1000)
        return json_response(422, { error: "members required" }) if members.empty?

        json_response(200, enqueue_op(env, "sched_run_now", {}, members))

      when ["POST", "/api/dlt/replay"], ["POST", "/api/dlt/delete"]
        body = parse_body(req)
        ids = Array(body["ids"]).map(&:to_s).reject(&:empty?).first(1000)
        return json_response(422, { error: "ids required" }) if ids.empty?

        json_response(200, enqueue_op(env, path.end_with?("replay") ? "replay_dlt" : "delete_dlt", {}, ids))

      when ["POST", "/api/tenants/weight"]
        body = parse_body(req)
        tnt = body["tenant_id"].to_s.strip
        return json_response(422, { error: "tenant_id required" }) if tnt.empty?

        weight = body["weight"]
        cap = body["max_in_flight"]
        if !(weight.nil? || weight.to_s.strip.empty?) && !weight.to_f.positive?
          return json_response(422, { error: "weight must be > 0 (pause the tenant instead)" })
        end
        with_redis do |r|
          r.pipelined do |pipe|
            if weight.nil? || weight.to_s.strip.empty?
              pipe.hdel(Keys::KEY_CFG_TENANT_WEIGHTS, tnt)
            else
              pipe.hset(Keys::KEY_CFG_TENANT_WEIGHTS, tnt, weight.to_f.to_s)
            end
            if !cap.nil?
              cap.to_i <= 0 ? pipe.hdel(Keys::KEY_CFG_TENANT_CAPS, tnt) : pipe.hset(Keys::KEY_CFG_TENANT_CAPS, tnt, cap.to_i.to_s)
            end
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "tenant_weights")
          end
        end
        audit!(env, "tenant_weight", { "tenant_id" => tnt, "weight" => weight.to_s, "max_in_flight" => cap.to_s })
        json_response(200, { ok: true, tenant_id: tnt })

      when ["POST", "/api/tenants/pause"]
        body = parse_body(req)
        tnt = body["tenant_id"].to_s.strip
        return json_response(422, { error: "tenant_id required" }) if tnt.empty?

        paused = !!body["paused"]
        with_redis do |r|
          r.pipelined do |pipe|
            paused ? pipe.sadd(Keys::KEY_CFG_PAUSED_TENANTS, tnt) : pipe.srem(Keys::KEY_CFG_PAUSED_TENANTS, tnt)
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "paused_tenants")
          end
        end
        audit!(env, paused ? "pause_tenant" : "resume_tenant", { "tenant_id" => tnt })
        json_response(200, { ok: true, tenant_id: tnt, paused: paused })

      when ["POST", "/api/tenant_guard"]
        body = parse_body(req)
        fields = {
          "enabled" => (!!body["enabled"]).to_s,
          "min_samples" => Integer(body["min_samples"] || 20).to_s,
          "error_rate_threshold" => Float(body["error_rate_threshold"] || 0.5).to_s,
          "action" => (body["action"] || "throttle").to_s
        }
        with_redis do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_TENANT_GUARD, *fields.flatten)
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "tenant_guard")
          end
        end
        audit!(env, "tenant_guard", fields)
        json_response(200, { ok: true, tenant_guard: fields })

      when ["POST", "/api/queues/config"]
        body = parse_body(req)
        return json_response(422, { error: "queue required" }) if body["queue"].to_s.strip.empty?

        q = Keys.sanitize_name(body["queue"])
        if lua_capable?
          opts = { by: actor(env) }
          opts[:paused] = !!body["paused"] if body.key?("paused")
          QUEUE_CFG_INT_FIELDS.each do |f|
            next if body[f].nil? || body[f].to_s.strip.empty?

            v = Integer(body[f])
            return json_response(422, { error: "#{f} must be >= 0" }) if v.negative?

            opts[f.to_sym] = v
          end
          cfg = client.configure_queue(q, **opts)
          return json_response(200, { ok: true, queue: cfg })
        end

        # Merge fallback for non-Lua unit-test stubs:
        existing = safe_parse(with_redis { |r| r.hget(Keys::KEY_CFG_QUEUES, q) }) || {}
        cfg = existing.merge("queue" => q, "updated_at_ms" => (Time.now.to_f * 1000).to_i)
        cfg["paused"] = !!body["paused"] if body.key?("paused")
        QUEUE_CFG_INT_FIELDS.each do |f|
          next if body[f].nil? || body[f].to_s.strip.empty?

          v = Integer(body[f])
          return json_response(422, { error: "#{f} must be >= 0" }) if v.negative?

          v.zero? ? cfg.delete(f) : cfg[f] = v
        end
        with_redis do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_QUEUES, q, Oj.dump(cfg, mode: :compat))
            cfg["paused"] ? pipe.sadd(Keys::KEY_CFG_PAUSED_QUEUES, q) : pipe.srem(Keys::KEY_CFG_PAUSED_QUEUES, q)
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "queues")
          end
        end
        audit!(env, "queue_config", { "queue" => q })
        json_response(200, { ok: true, queue: cfg })

      when ["POST", "/api/cron"]
        body = parse_body(req)
        raw_name = body["name"].to_s.strip
        jt = body["job_type"].to_s.strip
        expr = body["cron"].to_s.strip
        return json_response(422, { error: "name, cron, and job_type required" }) if raw_name.empty? || jt.empty? || expr.empty?

        name = Keys.sanitize_name(raw_name)
        CronSchedule.parse(expr)
        tz = CronSchedule.validate_timezone!(body["tz"] || "UTC")
        policy = CronSchedule.validate_misfire_policy!(body["misfire_policy"] || "fire_once")

        if lua_capable?
          entry = client.upsert_cron(
            name: name, cron: expr, tz: tz, job_type: jt,
            queue: body["queue"], runtime: body["runtime"], tenant_id: body["tenant_id"],
            args: body["args"].is_a?(Hash) ? body["args"] : {},
            misfire_policy: policy,
            enabled: body.key?("enabled") ? !!body["enabled"] : true,
            by: actor(env)
          )
          return json_response(200, { ok: true, cron: entry.to_h })
        end

        spec = {
          "name" => name,
          "cron" => expr,
          "tz" => tz,
          "job_type" => jt,
          "queue" => body["queue"].to_s,
          "runtime" => body["runtime"].to_s,
          "tenant_id" => body["tenant_id"].to_s,
          "args" => body["args"].is_a?(Hash) ? body["args"] : {},
          "misfire_policy" => policy,
          "enabled" => body.key?("enabled") ? !!body["enabled"] : true,
          "updated_at_ms" => (Time.now.to_f * 1000).to_i
        }
        with_redis do |r|
          r.pipelined do |pipe|
            pipe.hset(Keys::KEY_CFG_CRON, name, Oj.dump(spec, mode: :compat))
            pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "cron")
          end
        end
        audit!(env, "cron_upsert", { "name" => name, "cron" => expr, "enabled" => spec["enabled"].to_s })
        json_response(200, { ok: true, cron: spec })

      when ["POST", "/api/cron/delete"]
        body = parse_body(req)
        name = body["name"].to_s.strip
        return json_response(422, { error: "name required" }) if name.empty?

        if lua_capable?
          client.delete_cron(name, by: actor(env))
        else
          with_redis do |r|
            r.pipelined do |pipe|
              pipe.hdel(Keys::KEY_CFG_CRON, name)
              pipe.hdel(Keys::KEY_VIEW_CRON_STATE, name)
              pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "cron")
            end
          end
          audit!(env, "cron_delete", { "name" => name })
        end
        json_response(200, { ok: true })

      when ["POST", "/api/batches/cancel"]
        body = parse_body(req)
        bid = body["batch_id"].to_s.strip
        return json_response(422, { error: "batch_id required" }) if bid.empty?

        cancelled = Batch.cancel!(bid, client: client)
        audit!(env, "cancel_batch", { "batch_id" => bid })
        json_response(200, { ok: true, batch_id: bid, cancelled: cancelled })

      when ["POST", "/api/batches/delete"]
        body = parse_body(req)
        bid = body["batch_id"].to_s.strip
        return json_response(422, { error: "batch_id required" }) if bid.empty?

        deleted = Batch.delete!(bid, by: actor(env), client: client)
        json_response(200, { ok: true, batch_id: bid, deleted: deleted })

      when ["POST", "/api/ops"]
        body = parse_body(req)
        op = body["op"].to_s.strip
        return json_response(422, { error: "op required" }) if op.empty?

        json_response(200, enqueue_op(env, op, Codec.stringify_deep(body["params"] || {}), Array(body["ids"]).map(&:to_s)))

      else
        if req.request_method == "POST" && path =~ %r{\A/api/config/rate_limits/([^/]+)/reset\z}
          name = URI.decode_www_form_component(Regexp.last_match(1))
          RateLimit.reset!(name)
          audit!(env, "rate_limit_reset", { "name" => name })
          json_response(200, { ok: true, name: name })
        elsif req.request_method == "DELETE" && path =~ %r{\A/api/config/rate_limits/([^/]+)\z}
          name = URI.decode_www_form_component(Regexp.last_match(1))
          with_redis do |r|
            r.pipelined do |pipe|
              pipe.hdel(Keys::KEY_CFG_RATELIMITS, name)
              pipe.publish(Keys::CHANNEL_CONFIG_CHANGED, "rate_limits")
            end
          end
          RateLimit.clear_config_cache!
          audit!(env, "rate_limit_delete", { "name" => name })
          json_response(200, { ok: true, name: name })
        else
          json_response(404, { error: "not_found" })
        end
      end
    rescue ArgumentError, TypeError, Oj::ParseError, EncodingError => e
      json_response(422, { error: e.message })
    rescue StandardError => e
      json_response(500, { error: e.message, error_class: e.class.name })
    end

    private

    def queries
      @queries ||= Queries.new(client.redis_pool)
    end

    def now_ms
      (Time.now.to_f * 1000).to_i
    end

    def actor(env)
      who = KBatch.config.web_actor&.call(env) if KBatch.config.respond_to?(:web_actor)
      who ||= env["REMOTE_USER"] || env["HTTP_X_FORWARDED_USER"] || env["HTTP_X_FORWARDED_EMAIL"]
      who.to_s.empty? ? "web" : who.to_s[0, 200]
    end

    def queue_name(raw)
      s = raw.to_s.strip
      return nil if s.empty?
      return s if Queries::FAIR_LANES.any? { |l| s == "fair:#{l}" }

      Keys.sanitize_name(s)
    end

    def enqueue_op(env, op, params, ids)
      return Ops.submit(op, params: params, ids: ids, by: actor(env), client: client) if lua_capable?

      cmd_id = "cmd_#{SecureRandom.hex(8)}"
      cmd = { "id" => cmd_id, "op" => op, "params" => params, "ids" => ids, "created_at_ms" => now_ms, "by" => actor(env) }
      with_redis { |r| r.rpush(Keys::KEY_OPS_COMMANDS, Oj.dump(cmd, mode: :compat)) }
      { ok: true, command_id: cmd_id }
    end

    def lua_capable?
      with_redis { |r| r.respond_to?(:evalsha) }
    end

    # Config changes applied directly by the web tier (not via the ops queue) are audited here.
    def audit!(env, op, params)
      entry = Oj.dump({ "op" => op, "params" => params, "by" => actor(env), "requested_ms" => now_ms, "result" => { "ok" => true } }, mode: :compat)
      with_redis do |r|
        r.pipelined do |pipe|
          pipe.lpush(Keys::KEY_AUDIT_LOG, entry)
          pipe.ltrim(Keys::KEY_AUDIT_LOG, 0, 999)
        end
      end
    rescue StandardError
      nil
    end

    def offset_param(req)
      Integer(req.params["offset"] || "0").clamp(0, 10_000_000)
    rescue ArgumentError, TypeError
      0
    end

    def limit_param(req)
      Integer(req.params["limit"] || "50").clamp(1, 500)
    rescue ArgumentError, TypeError
      50
    end

    def client
      @client || KBatch.client
    end

    def with_redis(&block)
      client.redis_pool.with(&block)
    end

    def fetch_dashboard
      ov_raw, tnt_raw, q_cfg, pq_set, cron_cfg, cron_st, tg_cfg, handlers, alerts = with_redis do |r|
        r.pipelined do |pipe|
          pipe.get(Keys::KEY_VIEW_OVERVIEW)
          pipe.get(Keys::KEY_VIEW_TENANTS)
          pipe.hgetall(Keys::KEY_CFG_QUEUES)
          pipe.smembers(Keys::KEY_CFG_PAUSED_QUEUES)
          pipe.hgetall(Keys::KEY_CFG_CRON)
          pipe.hgetall(Keys::KEY_VIEW_CRON_STATE)
          pipe.hgetall(Keys::KEY_CFG_TENANT_GUARD)
          pipe.hgetall(Keys::KEY_CFG_HANDLERS)
          pipe.lrange(Keys::KEY_VIEW_ALERTS, 0, 49)
        end
      end

      {
        overview: safe_parse(ov_raw) || {},
        tenants: safe_parse(tnt_raw) || {},
        queues: parse_hash_json(q_cfg),
        paused_queues: pq_set || [],
        cron_specs: parse_hash_json(cron_cfg),
        cron_states: parse_hash_json(cron_st),
        tenant_guard: tg_cfg || {},
        handlers: parse_hash_json(handlers),
        alerts: (alerts || []).filter_map { |a| safe_parse(a) }
      }
    end

    def fetch_batches(filter, limit)
      idx_key = case filter
                when "running" then Keys::KEY_BATCH_INDEX_RUN
                when "done" then Keys::KEY_BATCH_INDEX_DONE
                when "cancelled" then Keys::KEY_BATCH_CANCELLED
                else Keys::KEY_BATCH_INDEX_ALL
                end
      ids = with_redis { |r| r.zrevrange(idx_key, 0, [limit - 1, 0].max) }
      return { batches: [] } if ids.nil? || ids.empty?

      hashes = with_redis do |r|
        r.pipelined do |pipe|
          ids.each { |bid| pipe.hgetall(Keys.batch_key(bid)) }
        end
      end
      batches = hashes.filter_map do |h|
        next if h.nil? || h.empty?

        {
          id: h["id"],
          description: h["description"],
          status: h["status"],
          total_jobs: h["total_jobs"].to_i,
          touched_count: h["touched_count"].to_i,
          completed_count: h["completed_count"].to_i,
          failed_count: h["failed_count"].to_i,
          created_at_ms: h["created_at_ms"].to_i,
          finished_at_ms: h["finished_at_ms"].to_i
        }
      end
      { batches: batches }
    end

    def parse_hash_json(h)
      out = {}
      (h || {}).each { |k, v| out[k] = safe_parse(v) || v }
      out
    end

    def safe_parse(str)
      return nil if str.nil? || str.empty?

      Oj.load(str, mode: :strict)
    rescue StandardError
      nil
    end

    def parse_body(req)
      raw = req.body.read
      req.body.rewind rescue nil
      return {} if raw.nil? || raw.strip.empty?

      parsed = Oj.load(raw, mode: :strict)
      raise ArgumentError, "JSON object body required" unless parsed.is_a?(Hash)

      parsed
    end

    def json_response(status, obj)
      [status, { "content-type" => "application/json; charset=utf-8", "cache-control" => "no-store" }, [Oj.dump(obj, mode: :compat)]]
    end

    # Automatic Rails Engine support when Rails is loaded.
    if defined?(::Rails::Engine)
      class Engine < ::Rails::Engine
        isolate_namespace KBatch
        endpoint KBatch::Web
      end
    end
  end
end
