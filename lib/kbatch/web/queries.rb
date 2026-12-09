# frozen_string_literal: true

module KBatch
  class Web
    # Read models for the console. Everything comes from Redis: live keys for small structures and
    # the kb:view:* snapshots the Go control plane refreshes every 1-6s for anything that needs a
    # scan or a Kafka round trip.
    class Queries
      FAIR_LANES = [Keys::FAIR_TIME, Keys::FAIR_THROUGHPUT].freeze
      RANGES = { "5m" => 5, "15m" => 15, "1h" => 60, "3h" => 180, "12h" => 720, "24h" => 1440, "48h" => 2880 }.freeze
      MAX_POINTS = 120
      LATENCY_BUCKETS = [10, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000, 300_000].freeze
      SNAPSHOT_STALE_MS = 30_000
      OUTBOX_WARN = 10_000

      def initialize(pool)
        @pool = pool
      end

      # ---------- shared snapshots ----------

      def snapshots
        ov, tn, lag, busy, health, sched, q_cfg, paused, alerts = redis do |r|
          r.pipelined do |p|
            p.get(Keys::KEY_VIEW_OVERVIEW)
            p.get(Keys::KEY_VIEW_TENANTS)
            p.get(Keys::KEY_VIEW_LAG)
            p.get(Keys::KEY_VIEW_BUSY)
            p.get(Keys::KEY_VIEW_HEALTH)
            p.get(Keys::KEY_VIEW_SCHED)
            p.hgetall(Keys::KEY_CFG_QUEUES)
            p.smembers(Keys::KEY_CFG_PAUSED_QUEUES)
            p.lrange(Keys::KEY_VIEW_ALERTS, 0, 49)
          end
        end
        {
          overview: parse(ov) || {},
          tenants: parse(tn) || {},
          lag: parse(lag) || {},
          busy: parse(busy) || {},
          health: parse(health) || {},
          sched: parse(sched) || {},
          queue_cfg: (q_cfg || {}).transform_values { |v| parse(v) || {} },
          paused: Array(paused),
          alerts: Array(alerts).filter_map { |a| parse(a) }
        }
      end

      # ---------- dashboard ----------

      def overview
        s = snapshots
        ov = s[:overview]
        lag = s[:lag]
        sched = s[:sched]
        outboxes = ov["outbox_depths"] || {}
        retries = sched["retries"].to_i
        scheduled_total = sched["total"] || ov["scheduled_jobs"].to_i
        census = {
          "kafka_backlog" => lag["total_lag"].to_i,
          "ready" => ov["ready_total"].to_i,
          "running" => ov["inflight_jobs"].to_i,
          "scheduled" => [scheduled_total.to_i - retries, 0].max,
          "retries" => retries,
          "dispatching" => sched["dispatching"].to_i,
          "outbox" => outboxes.values.sum(&:to_i),
          "dead" => ov["dlt_count"].to_i
        }
        census["jobs_left"] = census.slice("kafka_backlog", "ready", "running", "scheduled", "retries", "outbox").values.sum
        workers = Array(ov["workers"])
        leased = s[:busy]["by_worker"] || {}
        busy_slots = workers.sum do |w|
          s[:busy].empty? ? w["busy_slots"].to_i : [leased[w["worker_id"]].to_i, w["total_slots"].to_i].min
        end
        perf = performance("1h")
        {
          updated_ms: ov["updated_ms"],
          census: census,
          outboxes: outboxes,
          workers: {
            count: workers.size,
            busy_slots: busy_slots,
            total_slots: workers.sum { |w| w["total_slots"].to_i },
            by_runtime: workers.group_by { |w| w["runtime"].to_s }.transform_values(&:size)
          },
          control_pods: Array(ov["control_pods"]).size,
          batch_counts: ov["batch_counts"] || {},
          throughput: perf.slice(:series, :totals, :latency, :bucket_sec),
          checks: health_checks(s),
          alerts: s[:alerts].first(10),
          queues: queues(s).first(8)
        }
      end

      # ---------- queues ----------

      def queues(s = snapshots)
        ov = s[:overview]
        busy_q = (s[:busy]["by_queue"] || {})
        sched_q = (s[:sched]["by_queue"] || {})
        lag_by_topic = Array(s[:lag]["topics"]).to_h { |t| [t["topic"], t] }
        perf = queue_perf(30)

        plain = Hash.new { |h, k| h[k] = { "name" => k, "kind" => "plain", "lists" => [] } }
        (ov["queue_depths"] || {}).each do |desc, n|
          rt, prio, name = desc.split(":", 3)
          next if name.nil?

          plain[name]["lists"] << { "runtime" => rt, "priority" => prio.to_i, "ready" => n.to_i, "desc" => desc }
        end
        s[:queue_cfg].each_key { |q| plain[q] }
        lag_by_topic.each_key { |t| plain[Keys.queue_from_jobs_topic(t)] if t.start_with?(Keys::TOPIC_JOBS_PREFIX) }
        sched_q.each_key { |q| plain[q] }
        busy_q.each_key { |q| plain[q] unless q.start_with?("fair:") }
        s[:paused].each { |q| plain[q] unless q.start_with?("fair:") }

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

        rows = plain.values.map do |q|
          name = q["name"]
          topic = merge_topics.call([Keys.jobs_topic(name, Keys::RUNTIME_GO), Keys.jobs_topic(name, Keys::RUNTIME_RUBY), Keys.jobs_topic(name)])
          q.merge(
            "ready" => q["lists"].sum { |l| l["ready"] },
            "kafka_backlog" => topic["lag"].to_i,
            "expired" => topic["expired"].to_i,
            "running" => busy_q[name].to_i,
            "scheduled" => sched_q.dig(name, "scheduled").to_i,
            "retries" => sched_q.dig(name, "retries").to_i,
            "paused" => s[:paused].include?(name),
            "config" => s[:queue_cfg][name] || {},
            "topic" => topic.slice("topic", "partitions", "replication_factor", "retention_ms", "warnings"),
            "perf" => perf[name] || empty_perf
          )
        end

        fair_depths = ov["fair_depths"] || {}
        FAIR_LANES.each do |lane|
          name = "fair:#{lane}"
          tenants = fair_depths.select { |k, _| k.start_with?("#{lane}:") }
          topic = merge_topics.call([Keys.fair_topic(lane, Keys::RUNTIME_GO), Keys.fair_topic(lane, Keys::RUNTIME_RUBY), Keys.fair_topic(lane)])
          next if tenants.empty? && topic.empty? && busy_q[name].to_i.zero?

          rows << {
            "name" => name, "kind" => "fair", "lane" => lane,
            "lists" => tenants.map { |k, n| _l, rt, tnt = k.split(":", 3); { "runtime" => rt, "tenant" => tnt, "ready" => n.to_i } },
            "tenants" => tenants.keys.map { |k| k.split(":", 3)[2] }.uniq.size,
            "ready" => tenants.values.sum(&:to_i),
            "kafka_backlog" => topic["lag"].to_i,
            "expired" => topic["expired"].to_i,
            "running" => busy_q[name].to_i,
            "scheduled" => 0, "retries" => 0,
            "paused" => s[:paused].include?(name),
            "config" => {},
            "topic" => topic.slice("topic", "partitions", "replication_factor", "retention_ms", "warnings"),
            "perf" => empty_perf
          }
        end

        rows.each do |r|
          r["jobs_left"] = r["ready"] + r["kafka_backlog"] + r["running"] + r["scheduled"] + r["retries"]
          r["runtimes"] = r["lists"].map { |l| l["runtime"] }.uniq
        end
        rows.sort_by { |r| [-r["jobs_left"], r["name"]] }
      end

      def queue(name, offset:, limit:, tenant: nil)
        s = snapshots
        row = queues(s).find { |q| q["name"] == name }
        return nil unless row

        jobs = []
        total = row["ready"]
        if row["kind"] == "fair"
          lists = row["lists"]
          lists = lists.select { |l| l["tenant"] == tenant } if tenant && !tenant.empty?
          keys = lists.sort_by { |l| -l["ready"] }.map { |l| Keys.fair_ready_key(row["lane"], l["runtime"], l["tenant"]) }
          total = lists.sum { |l| l["ready"] }
        else
          keys = row["lists"].sort_by { |l| l["priority"] }.map { |l| Keys.ready_key_from_desc(l["desc"]) }
        end
        jobs = peek_lists(keys, offset, limit)
        running = Array(s[:busy]["jobs"]).select { |j| (j["lane"].to_s.empty? ? j["q"] : "fair:#{j['lane']}") == name }
        pods = Array(s[:overview]["control_pods"])
        default_window = pods.map { |c| c[row["kind"] == "fair" ? "tenant_window" : "plain_window"] }.compact.max
        row.merge("jobs" => jobs, "jobs_total" => total, "running_jobs" => running.first(50), "offset" => offset, "limit" => limit,
                  "default_window" => default_window)
      end

      # ---------- running / scheduled ----------

      def busy
        b = snapshots[:busy]
        b.empty? ? { "jobs" => [], "total" => 0, "by_queue" => {}, "by_worker" => {}, "by_type" => {} } : b
      end

      def scheduled(kind:, queue:, offset:, limit:)
        summary = snapshots[:sched]
        now_ms = (Time.now.to_f * 1000).to_i
        items = []
        matched = 0
        if kind == "all" && queue.to_s.empty?
          raw = redis { |r| r.zrange(Keys::KEY_SCHED_PENDING, offset, offset + limit - 1, with_scores: true) }
          items = raw.map { |m, score| sched_item(m, score, now_ms) }
          matched = (summary["near_horizon_total"] || summary["total"] || redis { |r| r.zcard(Keys::KEY_SCHED_PENDING) }).to_i
        else
          start = 0
          chunk = 1000
          cap = 50_000
          while start < cap
            raw = redis { |r| r.zrange(Keys::KEY_SCHED_PENDING, start, start + chunk - 1, with_scores: true) }
            break if raw.empty?

            raw.each do |m, score|
              it = sched_item(m, score, now_ms)
              next if kind == "retries" && !it["retry"]
              next if kind == "scheduled" && it["retry"]
              next if !queue.to_s.empty? && it["queue"] != queue

              items << it if matched >= offset && items.size < limit
              matched += 1
            end
            start += chunk
          end
        end
        { "summary" => summary, "items" => items, "total" => matched, "offset" => offset, "limit" => limit }
      end

      # ---------- performance ----------

      def performance(range)
        minutes = RANGES.fetch(range, 60)
        now_min = Time.now.to_i / 60
        mins = ((now_min - minutes + 1)..now_min).to_a
        buckets = mins.zip(redis { |r| r.pipelined { |p| mins.each { |m| p.hgetall(Keys.perf_minute_key(m)) } } }).to_h
        step = (minutes.to_f / MAX_POINTS).ceil
        step = 1 if step < 1

        totals = Hash.new(0)
        hist = Hash.new(0)
        by_queue = Hash.new { |h, k| h[k] = Hash.new(0) }
        by_type = Hash.new { |h, k| h[k] = Hash.new(0) }
        by_tenant = Hash.new { |h, k| h[k] = Hash.new(0) }
        bucket_count = (mins.size.to_f / step).ceil
        q_series = Hash.new { |h, k| h[k] = Array.new(bucket_count, 0) }
        t_series = Hash.new { |h, k| h[k] = Array.new(bucket_count, 0) }
        tn_series = Hash.new { |h, k| h[k] = Array.new(bucket_count, 0) }
        series = []

        mins.each_slice(step).with_index do |slice, si|
          point = Hash.new(0)
          slice.each do |m|
            h = buckets[m] || {}
            h.each do |f, v|
              n = v.to_i
              if f.start_with?("q:")
                q, metric = split_metric(f)
                by_queue[q][metric] += n
                q_series[q][si] += n if %w[ok retry dlt].include?(metric)
              elsif f.start_with?("t:")
                t, metric = split_metric(f)
                by_type[t][metric] += n
                t_series[t][si] += n if %w[ok retry dlt].include?(metric)
              elsif f.start_with?("tn:")
                tn, metric = split_metric(f, 3)
                by_tenant[tn][metric] += n
                tn_series[tn][si] += n if %w[ok retry dlt].include?(metric)
              elsif f.start_with?("h:")
                hist[f.delete_prefix("h:")] += n
              else
                point[f] += n
                totals[f] += n
              end
            end
          end
          done = point["ok"] + point["retry"] + point["dlt"] - point["dlt_ext"]
          series << {
            "t_ms" => slice.first * 60_000,
            "ok" => point["ok"], "retry" => point["retry"], "dlt" => point["dlt"], "expired" => point["expired"],
            "ingested" => point["ingested"], "scheduled" => point["scheduled"], "lost" => point["lost"],
            "avg_ms" => done.positive? ? (point["dur_ms_sum"].to_f / done).round(1) : nil
          }
        end

        executed = totals["ok"] + totals["retry"] + totals["dlt"] - totals["dlt_ext"]
        tenant_perf, tenant_series, fairness = build_tenant_fairness(by_tenant, tn_series, minutes, bucket_count)
        {
          range: range, minutes: minutes, bucket_sec: step * 60,
          series: series,
          totals: totals.merge(
            "executed" => executed,
            "avg_ms" => executed.positive? ? (totals["dur_ms_sum"].to_f / executed).round(1) : nil,
            "per_min" => (executed.to_f / minutes).round(2),
            "error_rate" => executed.positive? ? ((totals["retry"] + totals["dlt"] - totals["dlt_ext"]).to_f / executed).round(4) : 0
          ),
          latency: latency(hist),
          by_queue: perf_rows(by_queue, q_series, minutes),
          by_type: perf_rows(by_type, t_series, minutes),
          by_tenant: tenant_perf,
          tenant_series: tenant_series,
          fairness: fairness
        }
      end

      # ---------- processes, kafka, health ----------

      def processes
        s = snapshots
        by_worker = s[:busy]["by_worker"] || {}
        workers = Array(s[:overview]["workers"]).map { |w| w.merge("running_jobs" => by_worker[w["worker_id"]].to_i) }
        {
          workers: workers.sort_by { |w| [w["runtime"].to_s, w["worker_id"].to_s] },
          control_pods: Array(s[:overview]["control_pods"]).sort_by { |c| c["pod_id"].to_s }
        }
      end

      def kafka
        snapshots[:lag]
      end

      def health
        s = snapshots
        { checks: health_checks(s), redis: s[:health], kafka: s[:lag].slice("brokers", "total_lag", "total_expired", "group", "captured_at_ms"), alerts: s[:alerts] }
      end

      def health_checks(s)
        checks = []
        now_ms = (Time.now.to_f * 1000).to_i
        add = ->(level, area, msg) { checks << { "level" => level, "area" => area, "message" => msg } }
        ov = s[:overview]

        if ov.empty? || now_ms - ov["updated_ms"].to_i > SNAPSHOT_STALE_MS
          add.call("critical", "control", "No fresh control-plane snapshot: the kbatch control daemon may be down (jobs are not being fed or dispatched)")
        end
        h = s[:health]
        if h.empty?
          add.call("warning", "redis", "Redis health not reported yet")
        else
          Array(h["warnings"]).each do |w|
            add.call(w.include?("eviction") || w.include?("AOF") || w.include?("evicted") ? "critical" : "warning", "redis", w)
          end
        end
        Array(s[:lag]["topics"]).each do |t|
          Array(t["warnings"]).each do |w|
            add.call(w.include?("expired") ? "critical" : "warning", "kafka", "#{t['topic']}: #{w}")
          end
        end
        lost = recent_counter("lost", 1440)
        add.call("critical", "jobs", "#{lost} leased jobs lost their payload in Redis in the last 24h (check eviction / persistence)") if lost.positive?
        overdue = s[:sched]["overdue"].to_i
        add.call("warning", "scheduler", "#{overdue} scheduled jobs are more than 60s overdue (delayed dispatcher lagging)") if overdue.positive?
        (ov["outbox_depths"] || {}).each do |name, n|
          add.call("warning", "outbox", "#{n} items waiting in the #{name} outbox (Kafka unreachable or slow?)") if n.to_i > OUTBOX_WARN
        end
        runtimes = Array(ov["workers"]).map { |w| w["runtime"].to_s }.uniq
        (ov["queue_depths"] || {}).each do |desc, n|
          rt, _prio, name = desc.split(":", 3)
          next if n.to_i.zero? || runtimes.include?(rt) || s[:paused].include?(name)

          add.call("warning", "workers", "Queue #{name} has #{n} #{rt} jobs ready but no #{rt} workers are running")
        end
        s[:paused].each { |q| add.call("info", "queues", "Queue #{q} is paused") }
        checks.sort_by { |c| { "critical" => 0, "warning" => 1, "info" => 2 }[c["level"]] }
      end

      # ---------- misc ----------

      def audit(limit)
        redis { |r| r.lrange(Keys::KEY_AUDIT_LOG, 0, limit - 1) }.filter_map { |a| parse(a) }
      end

      def ops_result(id)
        parse(redis { |r| r.get("#{Keys::KEY_OPS_RESULT_PREFIX}#{id}") })
      end

      def batch(id)
        h = redis { |r| r.hgetall(Keys.batch_key(id)) }
        return nil if h.nil? || h.empty?

        h.merge(
          "total_jobs" => h["total_jobs"].to_i, "touched_count" => h["touched_count"].to_i,
          "completed_count" => h["completed_count"].to_i, "failed_count" => h["failed_count"].to_i,
          "created_at_ms" => h["created_at_ms"].to_i, "finished_at_ms" => h["finished_at_ms"].to_i
        )
      end

      def dlt(offset:, limit:)
        total = redis { |r| r.zcard(Keys::KEY_VIEW_DLT_ZSET) }
        ids = Array(redis { |r| r.zrevrange(Keys::KEY_VIEW_DLT_ZSET, offset, offset + limit - 1) })
        items = ids.empty? ? [] : redis { |r| r.hmget(Keys::KEY_VIEW_DLT_HASH, *ids) }.filter_map { |x| parse(x) }
        items.each do |it|
          env = it["envelope"]
          env["args"] = self.class.redact_args(env["args"]) if env.is_a?(Hash)
        end
        { "items" => items, "total" => total.to_i, "offset" => offset, "limit" => limit }
      end

      # Encrypted job args are never shown in the console, even though only ciphertext is stored.
      def self.redact_args(args)
        ArgCrypt.encrypted?(args) ? "[encrypted]" : args
      end

      def self.decode_ready_item(item)
        hdr, payload = item.to_s.b.split("\n".b, 2)
        f = hdr.to_s.force_encoding(Encoding::UTF_8).split("\t", -1)
        env = begin
          Oj.load(Codec.maybe_gunzip(payload.to_s).force_encoding(Encoding::UTF_8), mode: :strict)
        rescue StandardError
          nil
        end
        env = {} unless env.is_a?(Hash)
        {
          "id" => f[0], "runtime" => f[1], "queue" => f[2], "lane" => f[3].to_s, "tenant" => f[4].to_s,
          "batch_id" => f[5].to_s, "attempt" => f[7].to_i, "max_attempts" => f[8].to_i,
          "type" => f[10].to_s.empty? ? env["type"].to_s : f[10],
          "args" => redact_args(env["args"]), "enqueued_at_ms" => env["enq_at"], "expire_at_ms" => env["exp_at"],
          "last_error" => env["err"], "decoded" => !env.empty?
        }
      end

      private

      def redis(&block)
        @pool.with(&block)
      end

      def parse(str)
        return nil if str.nil? || str.empty?

        Oj.load(str, mode: :strict)
      rescue StandardError
        nil
      end

      def peek_lists(keys, offset, limit)
        out = []
        skip = offset
        keys.each do |k|
          break if out.size >= limit

          len = redis { |r| r.llen(k) }.to_i
          if skip >= len
            skip -= len
            next
          end
          items = redis { |r| r.lrange(k, skip, skip + (limit - out.size) - 1) }
          skip = 0
          out.concat(items.map { |it| self.class.decode_ready_item(it) })
        end
        out
      end

      def sched_item(member, score, now_ms)
        head, *meta = member.split(Keys::SCHED_META_SEP, -1)
        part, off, id = head.split(":", 3)
        att = meta[2].to_i
        {
          "member" => member, "id" => id, "partition" => part.to_i, "offset" => off.to_i,
          "type" => meta[0].to_s, "queue" => meta[1].to_s.empty? ? "default" : meta[1], "attempt" => att,
          "tenant" => meta[3].to_s, "runtime" => meta[4].to_s,
          "run_at_ms" => score.to_i, "retry" => att.positive?, "overdue" => score.to_i < now_ms - 60_000
        }
      end

      def split_metric(field, prefix_len = 2)
        body = field[prefix_len..]
        i = body.rindex(":")
        [body[0...i], body[(i + 1)..]]
      end

      def build_tenant_fairness(by_tenant, tn_series, minutes, bucket_count)
        snap_raw = redis { |r| r.get(Keys::KEY_VIEW_TENANTS) }
        snap = parse(snap_raw) || {}
        weights = snap["weights"] || {}
        caps = snap["caps"] || {}
        paused_set = Array(snap["paused"]).to_h { |t| [t, true] }
        live_by_t = Array(snap["tenants"]).to_h { |t| [t["tenant_id"], t] }

        rows = perf_rows(by_tenant, tn_series, minutes)
        total_exec = rows.sum { |r| r["executed"] }
        total_cpu = rows.sum { |r| by_tenant[r["name"]]["dur"].to_i }

        active_rows = rows.reject { |r| r["name"] == "_other" || r["executed"].zero? }
        total_weight = active_rows.sum { |r| w = weights[r["name"]].to_f; w.positive? ? w : 1.0 }

        rows.each do |r|
          name = r["name"]
          w = weights[name].to_f
          w = 1.0 unless w.positive?
          cpu_ms = by_tenant[name]["dur"].to_i
          live = live_by_t[name] || {}
          r["weight"] = name == "_other" ? nil : w
          r["cap"] = caps[name] ? caps[name].to_i : nil
          r["paused"] = paused_set[name] == true
          r["ready"] = live["ready"].to_i
          r["inflight"] = live["inflight"].to_i
          r["cpu_ms"] = cpu_ms
          r["share_pct"] = total_exec.positive? ? ((r["executed"].to_f / total_exec) * 100.0).round(2) : 0.0
          r["expected_share_pct"] = (name != "_other" && total_weight.positive? && r["executed"].positive?) ? ((w / total_weight) * 100.0).round(2) : nil
          r["cpu_share_pct"] = total_cpu.positive? ? ((cpu_ms.to_f / total_cpu) * 100.0).round(2) : 0.0
        end

        jain = lambda do |vals|
          return nil if vals.empty?
          sum = vals.sum
          sum_sq = vals.sum { |v| v * v }
          return 1.0 if sum_sq.zero?
          ((sum * sum) / (vals.size * sum_sq)).round(4)
        end

        norm_exec = active_rows.map { |r| r["executed"].to_f / r["weight"] }
        norm_cpu = active_rows.select { |r| r["cpu_ms"].positive? }.map { |r| r["cpu_ms"].to_f / r["weight"] }

        top_limit = 8
        top_names = rows.reject { |r| r["name"] == "_other" }.first(top_limit).map { |r| r["name"] }
        tenant_series = top_names.map { |name| { "name" => name, "data" => tn_series[name] } }
        other_names = rows.map { |r| r["name"] } - top_names
        if other_names.any?
          other_data = Array.new(bucket_count, 0)
          other_names.each do |name|
            tn_series[name].each_with_index { |v, idx| other_data[idx] += v }
          end
          tenant_series << { "name" => "other (#{other_names.size})", "data" => other_data } if other_data.any?(&:positive?)
        end

        top_row = active_rows.first
        fairness = {
          "jain_throughput" => jain.call(norm_exec),
          "jain_cpu" => jain.call(norm_cpu),
          "active_tenants" => active_rows.size,
          "total_tenant_jobs" => total_exec,
          "paused_tenants" => paused_set.size,
          "top_tenant" => top_row ? top_row["name"] : nil,
          "top_share_pct" => top_row ? top_row["share_pct"] : nil
        }

        [rows, tenant_series, fairness]
      end

      def perf_rows(map, series, minutes)
        map.map do |name, m|
          executed = m["ok"] + m["retry"] + m["dlt"]
          {
            "name" => name, "ok" => m["ok"], "retry" => m["retry"], "dlt" => m["dlt"], "expired" => m["expired"],
            "executed" => executed,
            "avg_ms" => executed.positive? ? (m["dur"].to_f / executed).round(1) : nil,
            "per_min" => (executed.to_f / minutes).round(2),
            "error_rate" => executed.positive? ? ((m["retry"] + m["dlt"]).to_f / executed).round(4) : 0,
            "spark" => series[name]
          }
        end.sort_by { |r| -r["executed"] }
      end

      def queue_perf(minutes)
        p = performance(minutes <= 30 ? "15m" : "1h")
        p[:by_queue].to_h { |r| [r["name"], r] }
      end

      def empty_perf
        { "ok" => 0, "retry" => 0, "dlt" => 0, "expired" => 0, "executed" => 0, "avg_ms" => nil, "per_min" => 0, "error_rate" => 0, "spark" => [] }
      end

      def latency(hist)
        total = hist.values.sum
        return { "p50" => nil, "p90" => nil, "p95" => nil, "p99" => nil, "histogram" => [] } if total.zero?

        bounds = LATENCY_BUCKETS.map(&:to_s) + ["inf"]
        histogram = bounds.map { |b| { "le" => b, "count" => hist[b] } }
        pct = lambda do |q|
          target = (total * q).ceil
          acc = 0
          hit = bounds.find { |b| (acc += hist[b]) >= target }
          hit == "inf" ? LATENCY_BUCKETS.last * 2 : hit&.to_i
        end
        { "p50" => pct.call(0.5), "p90" => pct.call(0.9), "p95" => pct.call(0.95), "p99" => pct.call(0.99), "histogram" => histogram, "count" => total }
      end

      def recent_counter(field, minutes)
        now_min = Time.now.to_i / 60
        vals = redis { |r| r.pipelined { |p| ((now_min - minutes + 1)..now_min).each { |m| p.hget(Keys.perf_minute_key(m), field) } } }
        vals.sum(&:to_i)
      end
    end
  end
end
