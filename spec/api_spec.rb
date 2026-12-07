# frozen_string_literal: true

require "securerandom"
require_relative "../lib/kbatch"

RSpec.describe "KBatch Sidekiq-style Ruby API & Bounded Redis State" do
  describe KBatch::CronSchedule do
    it "validates standard 5-field expressions, macros, steps, ranges, timezones, and misfire policies" do
      base = Time.utc(2026, 12, 6, 10, 14, 42)
      expect(described_class.parse("*/15 * * * *").next_after(base)).to eq(Time.utc(2026, 12, 6, 10, 15, 0))
      expect(described_class.parse("@hourly").next_after(base)).to eq(Time.utc(2026, 12, 6, 11, 0, 0))
      expect(described_class.parse("0 2 * * 1-5").next_after(base)).to eq(Time.utc(2026, 12, 7, 2, 0, 0)) # Dec 7 2026 is Monday

      expect(described_class.validate_timezone!("UTC")).to eq("UTC")
      expect(described_class.validate_timezone!("America/New_York")).to eq("America/New_York")
      expect(described_class.validate_misfire_policy!("backfill")).to eq("backfill")

      ["", "* * *", "60 * * * *", "0 24 * * *", "*/0 * * * *", "5-2 * * * *"].each do |bad|
        expect { described_class.parse(bad) }.to raise_error(ArgumentError)
      end
      expect { described_class.validate_misfire_policy!("bogus") }.to raise_error(ArgumentError)
      expect { described_class.validate_timezone!("") }.to raise_error(ArgumentError)
    end
  end

  describe "real Redis atomic API", if: ENV["KBATCH_TEST_REDIS_URL"] do
    let(:url) { ENV.fetch("KBATCH_TEST_REDIS_URL") }
    let(:pool) { ConnectionPool.new(size: 8, timeout: 5) { Redis.new(url: url) } }
    let(:config) do
      KBatch::Configuration.new.tap do |c|
        c.redis_url = url
        c.max_spill_size = 5
      end
    end
    let(:watcher) { KBatch::RuntimeWatcher.new(pool, redis_url: url) }
    let(:sent_kafka) { [] }
    let(:producer) do
      arr = sent_kafka
      Object.new.tap do |p|
        p.define_singleton_method(:produce_sync) { |topic:, key:, payload:| arr << { topic: topic, key: key, env: Oj.load(payload) } }
      end
    end
    let(:client) { KBatch::Client.new(config: config, producer: producer, redis_pool: pool, watcher: watcher) }
    let(:engine) { KBatch::Worker::Engine.new(config: config, redis_pool: pool, watcher: watcher) }

    class ApiSpecWorker
      include KBatch::Worker
      kbatch_options queue: :orders, priority: 25
      JOBS = []
      def perform(args) = JOBS << [job_id, args]
    end

    before do
      pool.with(&:flushdb)
      ApiSpecWorker::JOBS.clear
    end
    after { pool.with(&:flushdb) }

    def push_ready(queue:, id:, type: "ApiSpecWorker", prio: 25, args: {}, bid: "", bseq: 0)
      env = { "v" => 2, "id" => id, "type" => type, "rt" => "ruby", "q" => queue, "prio" => prio,
              "args" => args, "att" => 0, "max_att" => 3, "enq_at" => (Time.now.to_f * 1000).to_i }
      env["bid"] = bid unless bid.empty?
      env["bseq"] = bseq if bseq.positive?
      desc = format("ruby:%03d:%s", prio, queue)
      hdr = [id, "ruby", queue, "", "", bid, bseq, 0, 3, "", type].join("\t")
      pool.with do |r|
        r.rpush(KBatch::Keys.ready_key_from_desc(desc), "#{hdr}\n#{Oj.dump(env, mode: :compat)}")
        r.sadd(KBatch::Keys::KEY_ACTIVE_QUEUES_SET, desc)
      end
    end

    it "inspects queues and counts 100M Kafka-backed jobs in O(1) without storing payloads in Redis" do
      # Simulate 3 jobs in the bounded Redis ready window + 99,999,997 jobs sitting on Kafka disk!
      3.times { |i| push_ready(queue: "orders", id: "ord_#{i}", args: { n: i }) }
      pool.with do |r|
        r.set(KBatch::Keys::KEY_VIEW_LAG, Oj.dump({
          "captured_at_ms" => (Time.now.to_f * 1000).to_i,
          "total_lag" => 99_999_997,
          "topics" => [{ "topic" => "kbatch.jobs.orders", "queue" => "orders", "partitions" => 16, "replication_factor" => 3, "lag" => 99_999_997 }]
        }, mode: :compat))
      end

      expect(client.queue_names).to include("default", "orders")

      q = client.queue("orders")
      expect(q.ready_size).to eq(3)
      expect(q.kafka_backlog).to eq(99_999_997)
      expect(q.size).to eq(100_000_000)
      expect(q.jobs_left).to eq(100_000_000)
      expect(q.peek(limit: 2).map { |j| j["id"] }).to eq(%w[ord_0 ord_1])
      expect(q.map { |j| j["id"] }).to eq(%w[ord_0 ord_1 ord_2]) # bounded to Redis window only

      stats = client.stats
      expect(stats.enqueued).to eq(100_000_000)
      expect(stats.ready_size).to eq(3)
      expect(stats.kafka_backlog).to eq(99_999_997)
      expect(stats.queues["orders"]).to eq(100_000_000)
    end

    it "pauses, resumes, configures, resets, and purges queues atomically without clobbering fields" do
      q = client.queue("orders")
      expect(q.paused?).to be(false)

      q.configure!(window_max: 2000, timeout_ms: 120_000, by: "spec_user")
      q.pause!(by: "spec_user")

      expect(q.paused?).to be(true)
      expect(q.config).to include("window_max" => 2000, "timeout_ms" => 120_000, "paused" => true)

      # Worker must respect pause immediately!
      push_ready(queue: "orders", id: "ord_paused")
      expect(engine.process_sync_once!).to eq(0)

      # Clearing only window_max (0) preserves timeout_ms and paused state!
      q.configure!(window_max: 0)
      expect(q.config["window_max"]).to be_nil
      expect(q.config["timeout_ms"]).to eq(120_000)

      q.unpause!(by: "spec_user")
      expect(q.paused?).to be(false)
      expect(engine.process_sync_once!).to eq(1)
      expect(ApiSpecWorker::JOBS.map(&:first)).to eq(["ord_paused"])

      ack = q.purge!(by: "spec_user")
      expect(ack[:command_id]).to start_with("cmd_")
      expect { client.queue("fair:time").purge! }.to raise_error(ArgumentError)

      q.reset_config!
      expect(q.config).to eq({})
      expect(client.audit_log(10).map { |a| a["op"] }).to include("queue_config", "pause_queue", "resume_queue", "queue_config_reset")
    end

    it "creates, observes, lists, cancels, and atomically deletes batches without miscounting or running orphaned jobs" do
      b1 = client.create_batch(description: "running import") do |b|
        b.push("ApiSpecWorker", { row: 1 })
        b.push("ApiSpecWorker", { row: 2 })
      end
      expect(client.batch_exists?(b1.id)).to be(true)
      expect(client.batch_counts[:running]).to eq(1)

      st = b1.status
      expect(st.running?).to be(true)
      expect(st[:status]).to eq("running") # Hash backwards compatibility
      expect(st.total_jobs).to eq(2)
      expect(st.pending_count).to eq(2)
      expect(st.sealed?).to be(true)
      expect(client.batches(filter: :running).size).to eq(1)
      expect(client.batches(filter: :running).first.id).to eq(b1.id)

      # Delete b1 WHILE running and BEFORE its queued jobs execute:
      # 1. kb:b:counts[:running] must drop back to 0 (no leak!)
      # 2. All batch keys/bitmaps are deleted
      # 3. Queued jobs carrying b1.id are skipped via the cancellation tombstone and never run!
      push_ready(queue: "orders", id: "orphan_job", bid: b1.id, bseq: 1)
      watcher.refresh!
      expect(b1.delete!(by: "cleanup_job")).to be(true)
      expect(b1.delete!).to be(false) # idempotent

      expect(client.batch_exists?(b1.id)).to be(false)
      expect { client.find_batch(b1.id) }.to raise_error(KBatch::BatchNotFoundError)
      expect(client.batch_counts).to eq({ running: 0, success: 0, complete: 0, cancelled: 0 })
      expect(client.batches(filter: :running).size).to eq(0)

      watcher.refresh!
      engine.process_sync_once!
      expect(ApiSpecWorker::JOBS).to be_empty # orphan_job was skipped!
      expect(pool.with { |r| r.keys("kb:b:#{b1.id}*") }).to be_empty # ack_batch did NOT resurrect keys!
    end

    it "manages cron schedules atomically (validate, create, list, disable, enable, trigger, delete)" do
      expect { client.upsert_cron(name: "bad", cron: "not a cron", job_type: "ApiSpecWorker") }.to raise_error(ArgumentError)

      entry = client.upsert_cron(
        name: "hourly_digest",
        cron: "@hourly",
        tz: "UTC",
        job_type: "ApiSpecWorker",
        args: { mode: "digest" },
        misfire_policy: "fire_once"
      )
      expect(entry.name).to eq("hourly_digest")
      expect(entry.enabled?).to be(true)
      expect(entry.args).to eq({ "mode" => "digest" })

      # Simulate Go control plane having recorded a far-future next_run_ms + last_fire_ms
      pool.with do |r|
        r.hset(KBatch::Keys::KEY_VIEW_CRON_STATE, "hourly_digest",
               Oj.dump({ "name" => "hourly_digest", "next_run_ms" => 9_999_999_999_999, "last_fire_ms" => 1234, "last_job_id" => "j_prev" }, mode: :compat))
      end

      # Updating the cron schedule resets stale next_run_ms to 0 while preserving last_fire_ms!
      updated = client.upsert_cron(name: "hourly_digest", cron: "* * * * *", job_type: "ApiSpecWorker")
      expect(updated.next_run_ms).to eq(0)
      expect(updated.last_fire_ms).to eq(1234)
      expect(updated.last_job_id).to eq("j_prev")

      expect(updated.disable!.enabled?).to be(false)
      expect(client.find_cron("hourly_digest").disabled?).to be(true)
      expect(updated.enable!.enabled?).to be(true)
      expect(client.crons.map(&:name)).to eq(["hourly_digest"])

      trig = updated.trigger!
      expect(trig[:command_id]).to start_with("cmd_")

      expect(updated.delete!).to be(true)
      expect(client.find_cron("hourly_digest")).to be_nil
      expect(pool.with { |r| r.hget(KBatch::Keys::KEY_VIEW_CRON_STATE, "hourly_digest") }).to be_nil
    end

    it "inspects and controls scheduled, retry, dead-letter, tenant, process, work, and rate-limiter sets" do
      future_ms = ((Time.now.to_f + 600) * 1000).to_i
      sched_member = ["0:10:j_sched", "ApiSpecWorker", "orders", "0", "acme", "ruby"].join(KBatch::Keys::SCHED_META_SEP)
      retry_member = ["0:11:j_retry", "ApiSpecWorker", "orders", "2", "acme", "ruby"].join(KBatch::Keys::SCHED_META_SEP)
      pool.with do |r|
        r.zadd(KBatch::Keys::KEY_SCHED_PENDING, [[future_ms, sched_member], [future_ms + 1000, retry_member]])
      end

      sched = client.scheduled
      expect(sched.size).to eq(2)
      expect(client.retries.page.map(&:id)).to eq(["j_retry"])

      # Synchronous atomic run_now! moves score to <= now
      entry = sched.page.find { |e| e.id == "j_sched" }
      expect(entry.run_now!).to be(true)
      new_score = pool.with { |r| r.zscore(KBatch::Keys::KEY_SCHED_PENDING, sched_member) }.to_i
      expect(new_score).to be <= (Time.now.to_f * 1000).to_i + 100

      # Safe cancel! enqueues control-plane cancel_scheduled op
      cancel_ack = entry.cancel!
      expect(cancel_ack[:command_id]).to start_with("cmd_")

      # DeadSet inspect, replay, delete, clear
      dlt_rec = { "id" => "dead_1", "reason" => "permanent_error", "failed_at_ms" => (Time.now.to_f * 1000).to_i,
                  "error_class" => "Boom", "error_message" => "bad", "envelope" => { "id" => "dead_1", "type" => "ApiSpecWorker", "q" => "orders", "args" => { "x" => 1 } } }
      pool.with do |r|
        r.zadd(KBatch::Keys::KEY_VIEW_DLT_ZSET, dlt_rec["failed_at_ms"], "dead_1")
        r.hset(KBatch::Keys::KEY_VIEW_DLT_HASH, "dead_1", Oj.dump(dlt_rec, mode: :compat))
      end
      dead = client.dead
      expect(dead.size).to eq(1)
      expect(dead.find("dead_1").job_type).to eq("ApiSpecWorker")
      expect(dead.find("dead_1").replay![:command_id]).to start_with("cmd_")
      expect(dead.delete!("dead_1")).to eq(1)
      expect(dead.size).to eq(0)

      # Tenants & Guard
      t = client.set_tenant_weight("acme", weight: 3.5, max_in_flight: 20)
      expect(t).to include(tenant_id: "acme", weight: 3.5, max_in_flight: 20, paused: false)
      client.pause_tenant("acme")
      expect(KBatch::Tenants.find("acme", client: client)[:paused]).to be(true)
      client.unpause_tenant("acme")
      guard = KBatch::Tenants.configure_guard!(enabled: true, min_samples: 50, error_rate_threshold: 0.4, action: "pause", client: client)
      expect(guard).to eq({ enabled: true, min_samples: 50, error_rate_threshold: 0.4, action: "pause" })

      # RateLimit info & reset!
      lim = KBatch::RateLimit.bucket("spec-bucket", 3, :minute, redis_pool: pool)
      lim.within {}
      expect(lim.info).to include(used: 1, remaining: 2, limit: 3)
      lim.reset!
      expect(lim.info[:used]).to eq(0)
    end

    it "caps client spill outbox at max_spill_size so a Kafka outage cannot OOM Redis" do
      down_producer = Object.new
      down_producer.define_singleton_method(:produce_sync) { |**| raise StandardError, "kafka down" }
      c = KBatch::Client.new(config: config, producer: down_producer, redis_pool: pool, watcher: watcher)

      # config.max_spill_size == 5: first 5 spill cleanly; the 6th..8th raise ProduceError instead of growing Redis unbounded!
      items = (1..8).map { |i| { job_type: "ApiSpecWorker", args: { i: i } } }
      expect { c.enqueue_many(items) }.to raise_error(KBatch::ProduceError) do |err|
        expect(err.results.count { |r| r[:spooled] }).to eq(5)
        expect(err.results.count { |r| r[:error] }).to eq(3)
      end
      expect(pool.with { |r| r.llen(KBatch::Keys::KEY_OUTBOX_CALLBACKS) }).to eq(5)
      expect(pool.with { |r| r.hget(KBatch::Keys::KEY_STATS_TOTAL, "spooled") }).to eq("5")
    end

    it "runs Engine#run multithreaded loop cleanly alongside KBatch::Queue without constant shadowing" do
      push_ready(queue: "orders", id: "mt_1", args: { x: 1 })
      thr = Thread.new { engine.run }
      deadline = Time.now + 5
      sleep 0.05 until ApiSpecWorker::JOBS.any? || Time.now > deadline
      engine.stop!
      thr.join(5)
      expect(ApiSpecWorker::JOBS.map(&:first)).to eq(["mt_1"])
    end
  end
end
