# frozen_string_literal: true

require "rack/test"
require_relative "../lib/kbatch"

RSpec.describe KBatch do
  include Rack::Test::Methods

  # Lightweight in-memory Redis + Lua mock for fast standalone gem testing,
  # plus live Redis integration when REDIS_URL / local Redis is available!
  describe "Cross-Runtime Wire & Uniq Parity" do
    it "produces byte-identical canonical JSON and 128-bit XXHash64 digest to Go" do
      args = {
        nested: { z: true, a: "utf8-✓" },
        b_html: "<tag>&val</tag>",
        a_num: 42
      }
      expect(KBatch::Uniq.canonical_json(args)).to eq(
        '{"a_num":42,"b_html":"<tag>&val</tag>","nested":{"a":"utf8-✓","z":true}}'
      )

      raw16, hex_fp = KBatch::Uniq.digest("Orders::SyncWorker", args)
      expect(raw16.bytesize).to eq(16)
      expect(hex_fp).to eq("bbca78de5e84304ec40bd9b1a97b74dd") # exact byte-for-byte match with Go TestCrossRuntimeUniqVector!

      rkey = KBatch::Uniq.redis_key_from_hex(hex_fp)
      expect(rkey.bytesize).to eq(24) # "kb:uniq:" (8B) + 16B binary
      expect(rkey.start_with?("kb:uniq:".b)).to be(true)
    end

    it "transparently gzips payloads >= 256 bytes using RFC 1952 magic bytes" do
      small = '{"hello":"world"}'
      expect(KBatch::Codec.gzipped?(KBatch::Codec.encode_for_redis(small))).to be(false)

      large = Oj.dump({ "data" => "x" * 600 }, mode: :compat)
      encoded = KBatch::Codec.encode_for_redis(large)
      expect(KBatch::Codec.gzipped?(encoded)).to be(true)
      expect(encoded.bytesize).to be < large.bytesize
      expect(KBatch::Codec.load_json(encoded)).to eq({ "data" => "x" * 600 })
    end

    it "propagates and generates valid W3C traceparent headers" do
      tel = KBatch::Telemetry.new(service_name: "orders-app", env: "test")
      incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
      child_tp, trace_id = tel.current_or_new_traceparent(incoming)
      expect(trace_id).to eq("4bf92f3577b34da6a3ce929d0e0e4736")
      expect(child_tp).to start_with("00-4bf92f3577b34da6a3ce929d0e0e4736-")
      expect(tel.valid_traceparent?(child_tp)).to be(true)
    end
  end

  describe "Worker DSL & Client Routing" do
    class SampleRubyExportWorker
      include KBatch::Worker
      kbatch_options queue: :exports, priority: 20, fairness: :time, retries: 7, uniq: true

      cattr_reader(:seen) rescue nil
      @@seen = []
      def self.seen = @@seen

      def perform(args)
        @@seen << [args, job_id, tenant_id]
      end
    end

    it "auto-registers worker specs in memory with zero YAML files" do
      spec = KBatch::Worker.registered_specs["SampleRubyExportWorker"]
      expect(spec).to include(
        "runtime" => "ruby",
        "queue" => "exports",
        "priority" => 20,
        "fairness" => "time",
        "max_attempts" => 7,
        "uniq" => true
      )
    end

    it "routes Ruby, Go, Fair, and Delayed jobs to exact v2 Kafka topics" do
      captured = []
      fake_producer = Object.new
      fake_producer.define_singleton_method(:produce_many_sync) { |msgs| captured.concat(msgs) }

      fake_pool = Object.new
      fake_pool.define_singleton_method(:with) { |&blk| raise Redis::BaseError, "offline" } # tests fail-open uniq too!
      watcher = KBatch::RuntimeWatcher.new(fake_pool, redis_url: "redis://127.0.0.1:0")

      client = KBatch::Client.new(producer: fake_producer, redis_pool: fake_pool, watcher: watcher)

      # 1. Registered fair Ruby worker -> kbatch.fair.time
      client.enqueue("SampleRubyExportWorker", { id: 1 }, tenant_id: "acme")
      # 2. Go handler -> kbatch.jobs.analytics
      client.enqueue("segment.compute", { id: 2 }, queue: "analytics", runtime: "go")
      # 3. Delayed job -> kbatch.delayed
      client.enqueue_in(60, "segment.compute", { id: 3 })

      expect(captured.map { |m| m[:topic] }).to eq([
        "kbatch.fair.time.ruby",
        "kbatch.jobs.go.analytics",
        "kbatch.delayed"
      ])
      expect(captured[0][:key]).to eq("acme")
      env0 = Oj.load(captured[0][:payload], mode: :strict)
      expect(env0["rt"]).to eq("ruby")
      expect(env0["ufp"].bytesize).to eq(32)
      expect(env0["tp"]).to start_with("00-")
    end
  end

  describe "KBatch::Web Operations Console (Rack API & UI)" do
    let(:fake_redis) do
      hashes = Hash.new { |h, k| h[k] = {} }
      sets   = Hash.new { |h, k| h[k] = Set.new }
      lists  = Hash.new { |h, k| h[k] = [] }
      kv     = {}
      pubs   = []

      r = Object.new
      r.define_singleton_method(:pubs) { pubs }
      r.define_singleton_method(:hashes) { hashes }
      r.define_singleton_method(:sets) { sets }
      r.define_singleton_method(:lists) { lists }
      r.define_singleton_method(:get) { |k| kv[k] }
      r.define_singleton_method(:set) { |k, v, **| kv[k] = v }
      r.define_singleton_method(:hset) do |k, *fv|
        fv.each_slice(2) { |(f, val)| hashes[k][f.to_s] = val.to_s }
      end
      r.define_singleton_method(:hdel) { |k, *fs| fs.each { |f| hashes[k].delete(f.to_s) } }
      r.define_singleton_method(:hgetall) { |k| hashes[k].dup }
      r.define_singleton_method(:hget) { |k, f| hashes[k][f.to_s] }
      r.define_singleton_method(:sadd) { |k, v| sets[k].add(v.to_s) }
      r.define_singleton_method(:srem) { |k, v| sets[k].delete(v.to_s) }
      r.define_singleton_method(:smembers) { |k| sets[k].to_a }
      r.define_singleton_method(:rpush) { |k, v| lists[k] << v.to_s }
      r.define_singleton_method(:lpush) { |k, v| lists[k].unshift(v.to_s) }
      r.define_singleton_method(:ltrim) { |k, a, b| lists[k] = lists[k][a..b] || [] }
      r.define_singleton_method(:lrange) { |k, a, b| lists[k][a..b] || [] }
      r.define_singleton_method(:zrevrange) { |_, _, _| [] }
      r.define_singleton_method(:zcard) { |_| 0 }
      r.define_singleton_method(:publish) { |ch, msg| pubs << [ch, msg] }
      r.define_singleton_method(:pipelined) { |&blk| blk.call(r); [kv[KBatch::Keys::KEY_VIEW_OVERVIEW], kv[KBatch::Keys::KEY_VIEW_TENANTS], hashes[KBatch::Keys::KEY_CFG_QUEUES], sets[KBatch::Keys::KEY_CFG_PAUSED_QUEUES].to_a, hashes[KBatch::Keys::KEY_CFG_CRON], hashes[KBatch::Keys::KEY_VIEW_CRON_STATE], hashes[KBatch::Keys::KEY_CFG_TENANT_GUARD], hashes[KBatch::Keys::KEY_CFG_HANDLERS], lists[KBatch::Keys::KEY_VIEW_ALERTS]] }
      r
    end

    let(:fake_client) do
      r = fake_redis
      pool = Object.new
      pool.define_singleton_method(:with) { |&blk| blk.call(r) }
      w = KBatch::RuntimeWatcher.new(pool, redis_url: "redis://127.0.0.1:0")
      KBatch::Client.new(redis_pool: pool, watcher: w)
    end

    def app
      KBatch::Web.new(client: fake_client)
    end

    let(:json_headers) { { "CONTENT_TYPE" => "application/json", "HTTP_X_KBATCH_REQUEST" => "1" } }

    it "renders the HTML console and mutates tenant weights, cron, queues, and DLT ops in Redis" do
      get "/"
      expect(last_response.status).to eq(200)
      expect(last_response.body).to include("KBatch Console")
      expect(last_response.headers["x-frame-options"]).to eq("DENY")

      get "/queues/default"
      expect(last_response.status).to eq(200)
      expect(last_response.body).to include("window.__KB_MOUNT__")

      post "/api/tenants/weight", Oj.dump({ "tenant_id" => "acme", "weight" => 4.5, "max_in_flight" => 25 }), json_headers
      expect(last_response.status).to eq(200)
      expect(fake_redis.hashes["kb:cfg:tenant_weights"]["acme"]).to eq("4.5")
      expect(fake_redis.hashes["kb:cfg:tenant_caps"]["acme"]).to eq("25")
      expect(fake_redis.pubs.last).to eq(["kb:cfg:changed", "tenant_weights"])

      post "/api/cron", Oj.dump({ "name" => "nightly_sync", "cron" => "0 2 * * *", "job_type" => "segment.export" }), json_headers
      expect(last_response.status).to eq(200)
      expect(Oj.load(fake_redis.hashes["kb:cfg:cron"]["nightly_sync"])["job_type"]).to eq("segment.export")

      post "/api/ops", Oj.dump({ "op" => "replay_dlt", "ids" => ["job_99"] }), json_headers
      expect(last_response.status).to eq(200)
      cmd = Oj.load(fake_redis.lists["kb:ops:commands"].last)
      expect(cmd["op"]).to eq("replay_dlt")
      expect(cmd["ids"]).to eq(["job_99"])
    end

    it "rejects cross-site POSTs that lack the X-KBatch-Request header" do
      post "/api/ops", Oj.dump({ "op" => "purge_queue" }), { "CONTENT_TYPE" => "text/plain" }
      expect(last_response.status).to eq(403)
      expect(fake_redis.lists["kb:ops:commands"]).to be_empty
    end

    it "merges queue config so unrelated fields (timeouts, retries) are never reset to defaults" do
      fake_redis.hset("kb:cfg:queues", "exports", Oj.dump({ "queue" => "exports", "timeout_ms" => 900_000, "max_attempts" => 12 }, mode: :compat))
      post "/api/queues/config", Oj.dump({ "queue" => "exports", "window_max" => 800, "paused" => false }), json_headers
      expect(last_response.status).to eq(200)
      cfg = Oj.load(fake_redis.hashes["kb:cfg:queues"]["exports"])
      expect(cfg).to include("window_max" => 800, "timeout_ms" => 900_000, "max_attempts" => 12, "paused" => false)
    end

    it "validates input instead of returning 500s" do
      post "/api/tenants/weight", Oj.dump({ "tenant_id" => "acme", "weight" => -1 }), json_headers
      expect(last_response.status).to eq(422)
      post "/api/ops", "[1,2]", json_headers
      expect(last_response.status).to eq(422)
      get "/api/dlt?limit=abc"
      expect(last_response.status).to eq(200)
    end

    it "ships a built console whose mutations carry the CSRF header" do
      expect(KBatch::Web::Assets.built?).to be(true)
      js = Dir[File.join(KBatch::Web::Assets::PUBLIC_DIR, "assets", "*.js")].map { |f| File.read(f) }.join
      expect(js).to include("X-KBatch-Request")
    end

    it "pauses and resumes queues (including fair lanes) and audits who did it" do
      post "/api/queues/pause", Oj.dump({ "queue" => "exports", "paused" => true }), json_headers.merge("REMOTE_USER" => "ops@example.com")
      expect(last_response.status).to eq(200)
      expect(fake_redis.sets["kb:cfg:paused_queues"]).to include("exports")
      expect(Oj.load(fake_redis.hashes["kb:cfg:queues"]["exports"])["paused"]).to be(true)
      post "/api/queues/pause", Oj.dump({ "queue" => "fair:time", "paused" => true }), json_headers
      expect(fake_redis.sets["kb:cfg:paused_queues"]).to include("fair:time")
      post "/api/queues/pause", Oj.dump({ "queue" => "exports", "paused" => false }), json_headers
      expect(fake_redis.sets["kb:cfg:paused_queues"]).not_to include("exports")
      audit = fake_redis.lists["kb:audit"].map { |e| Oj.load(e) }
      expect(audit.map { |e| e["op"] }).to include("pause_queue", "resume_queue")
      expect(audit.find { |e| e["op"] == "pause_queue" && e.dig("params", "queue") == "exports" }["by"]).to eq("ops@example.com")
    end

    it "purges through the control plane (dead-letter, never delete) and refuses fair lanes" do
      post "/api/queues/purge", Oj.dump({ "queue" => "exports" }), json_headers
      expect(last_response.status).to eq(200)
      cmd = Oj.load(fake_redis.lists["kb:ops:commands"].last)
      expect(cmd).to include("op" => "purge_queue", "params" => { "queue" => "exports" }, "by" => "web")
      post "/api/queues/purge", Oj.dump({ "queue" => "fair:time" }), json_headers
      expect(last_response.status).to eq(422)
    end

    it "decodes framed ready items (header + gzip payload) for the queue browser" do
      env = { "id" => "j1", "type" => "segment.compute", "args" => { "n" => 1 }, "enq_at" => 5 }
      item = "j1\truby\texports\t\tacme\tb1\t3\t0\t5\t\tsegment.compute\n".b + KBatch::Codec.encode_for_redis(Oj.dump(env, mode: :compat) * 1)
      d = KBatch::Web::Queries.decode_ready_item(item)
      expect(d).to include("id" => "j1", "queue" => "exports", "tenant" => "acme", "batch_id" => "b1", "type" => "segment.compute", "decoded" => true)
      expect(d["args"]).to eq({ "n" => 1 })
    end
  end

  describe "Partial produce accounting" do
    it "reports per-message failures, releases only undelivered batch slots, and raises ProduceError" do
      sent = []
      fake_producer = Object.new
      fake_producer.define_singleton_method(:produce_sync) do |topic:, key:, payload:|
        raise StandardError, "broker down" if Oj.load(payload)["args"]["n"] == 2

        sent << [topic, key, payload]
      end

      deltas = []
      fake_pool = Object.new
      fake_pool.define_singleton_method(:with) { |&blk| raise Redis::BaseError, "offline" }
      watcher = KBatch::RuntimeWatcher.new(fake_pool, redis_url: "redis://127.0.0.1:0")
      client = KBatch::Client.new(producer: fake_producer, redis_pool: fake_pool, watcher: watcher)

      batch = KBatch::Batch.new("b_test", client: client)
      batch.define_singleton_method(:add_batch_jobs) { |d| deltas << d; [1, 1, d, 0] }

      items = (1..3).map { |n| { job_type: "segment.compute", args: { n: n }, runtime: "go" } }
      expect { batch.push_many(items) }.to raise_error(KBatch::ProduceError) { |e|
        expect(e.results.map { |r| r[:error].nil? }).to eq([true, false, true])
      }
      expect(sent.size).to eq(2)
      # Reserved 3, two delivered: exactly one slot is released.
      expect(deltas).to eq([3, -1])
    end
  end
end
