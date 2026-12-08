# frozen_string_literal: true

require "base64"
require "securerandom"
require_relative "../lib/kbatch"

# Specs for expiring jobs, jitter, middleware, rolling restarts, on_death, spill, rate limits and
# argument encryption. The "real Redis" group runs the worker engine against an actual Redis and
# is skipped unless KBATCH_TEST_REDIS_URL points at a throwaway database (it FLUSHDBs it):
#
#   KBATCH_TEST_REDIS_URL=redis://127.0.0.1:16379/15 bundle exec rspec
RSpec.describe "KBatch v2 production features" do
  let(:key_spec) { "k1:#{Base64.strict_encode64((1..32).map(&:chr).join.b)}" }

  describe KBatch::MiddlewareChain do
    it "runs entries outermost-first around the block, instantiating classes with their args" do
      trace = []
      make = lambda do
        Class.new do
          define_method(:initialize) { |tag| @tag = tag }
          define_method(:call) do |_env, &blk|
            trace << "#{@tag}-in"
            blk.call
            trace << "#{@tag}-out"
          end
        end
      end
      chain = described_class.new
      chain.add(make.call, "a").add(make.call, "b")
      chain.invoke({}) { trace << "job" }
      expect(trace).to eq(%w[a-in b-in job b-out a-out])
    end

    it "lets a middleware skip the job by not yielding, and supports lambdas, prepend and remove" do
      ran = false
      chain = described_class.new
      gate = ->(env, &blk) { blk.call unless env[:skip] }
      chain.add(gate)
      chain.invoke({ skip: true }) { ran = true }
      expect(ran).to be(false)
      chain.invoke({ skip: false }) { ran = true }
      expect(ran).to be(true)

      chain.remove(gate)
      expect(chain).to be_empty
    end

    it "is the object behind the previously dead client_middleware / server_middleware settings" do
      cfg = KBatch::Configuration.new
      expect(cfg.client_middleware).to be_a(described_class)
      expect(cfg.server_middleware).to be_a(described_class)
    end
  end

  describe "retry jitter" do
    it "spreads retries: base + rand(0..9) * (attempt + 1) seconds, capped at 24h" do
      (1..8).each do |a|
        base = KBatch::Worker.backoff_base(a)
        samples = Array.new(400) { KBatch::Worker.compute_backoff(a) }
        expect(samples).to all(be_between(base, base + (9 * (a + 1))))
        expect(samples.uniq.size).to be >= 5
      end
      expect(KBatch::Worker.compute_backoff(500)).to be <= 86_400
    end
  end

  describe KBatch::ArgCrypt do
    it "round-trips, rotates keys, and detects tampering" do
      crypt = described_class.parse(key_spec)
      args = { "card" => "4111", "n" => 7, "nested" => { "a" => true } }
      enc = crypt.encrypt(args)
      expect(described_class.encrypted?(enc)).to be(true)
      expect(enc.values.first).not_to include("4111")
      expect(crypt.encrypt(enc)).to eq(enc) # idempotent
      expect(crypt.decrypt(enc)).to eq(args)
      expect(crypt.decrypt(args)).to eq(args) # plain args pass through

      other = "k2:#{Base64.strict_encode64((50..81).map(&:chr).join.b)}"
      rotated = described_class.parse("#{other},#{key_spec}")
      expect(rotated.decrypt(enc)).to eq(args)
      expect(rotated.encrypt({ "x" => 1 })["_kbe"]).to start_with("v1.k2.")
      only_new = described_class.parse(other)
      expect { only_new.decrypt(enc) }.to raise_error(described_class::UnknownKey)

      bad = enc["_kbe"][0...-3] + "AAA"
      expect { crypt.decrypt({ "_kbe" => bad }) }.to raise_error(described_class::Error, /decrypt failed/)
      relabelled = enc["_kbe"].sub(".k1.", ".k2.")
      expect { rotated.decrypt({ "_kbe" => relabelled }) }.to raise_error(described_class::Error)
    end

    it "rejects malformed key specs" do
      ["", "nocolon", "k1:#{Base64.strict_encode64('short')}", "a:#{key_spec.split(':').last},a:#{key_spec.split(':').last}"].each do |spec|
        expect { described_class.parse(spec) }.to raise_error(KBatch::Error)
      end
    end

    it "is wire-compatible with kbatch-go (decrypts ciphertext produced by Go's argcrypt)" do
      go_ct = "v1.k1.7BWF8-oBn1AtepDtrgC1apuRT86bP3357PRsbcXBq442U8wcsCEuJAoHj-DQLMAsHA"
      expect(described_class.parse(key_spec).decrypt({ "_kbe" => go_ct })).to eq({ "card" => "4111", "n" => 7 })
    end
  end

  describe "client: middleware, encryption and spill" do
    class EncryptedSpecWorker
      include KBatch::Worker
      kbatch_options queue: :secure, encrypt: true
      def perform(_args); end
    end

    def build_client(producer:, pool:)
      watcher = KBatch::RuntimeWatcher.new(pool, redis_url: "redis://127.0.0.1:0")
      KBatch::Client.new(producer: producer, redis_pool: pool, watcher: watcher)
    end

    let(:offline_pool) do
      Object.new.tap { |p| p.define_singleton_method(:with) { |&_b| raise Redis::BaseError, "offline" } }
    end

    after do
      KBatch.config.client_middleware.clear
      KBatch.config.arg_crypt = nil
    end

    it "runs client middleware (mutate / skip) and encrypts args for Encrypted handlers" do
      sent = []
      producer = Object.new
      producer.define_singleton_method(:produce_sync) { |topic:, key:, payload:| sent << [topic, key, Oj.load(payload)] }
      KBatch.config.arg_crypt = KBatch::ArgCrypt.parse(key_spec)
      KBatch.config.client_middleware.add(lambda { |env, &blk|
        next if env["id"] == "skip-me"

        env["args"]["stamped"] = "mw"
        blk.call
      })
      client = build_client(producer: producer, pool: offline_pool)

      res = client.enqueue_many([
        { job_type: "EncryptedSpecWorker", args: { card: "4111" }, id: "keep" },
        { job_type: "plain.go", args: { a: 1 }, id: "skip-me", runtime: "go" },
        { job_type: "plain.go", args: { a: 2 }, id: "plain", runtime: "go", encrypt: false }
      ])
      expect(res.map { |r| r[:skipped] }).to eq([nil, true, nil])
      expect(KBatch::Client.delivered?(res[1])).to be(false)
      expect(sent.size).to eq(2)

      encrypted = sent.find { |s| s[2]["id"] == "keep" }[2]
      expect(KBatch::ArgCrypt.encrypted?(encrypted["args"])).to be(true)
      expect(KBatch.config.arg_crypt.decrypt(encrypted["args"])).to eq({ "card" => "4111", "stamped" => "mw" })
      plain = sent.find { |s| s[2]["id"] == "plain" }[2]
      expect(plain["args"]).to eq({ "a" => 2, "stamped" => "mw" })
    end

    it "fails closed when an Encrypted handler is enqueued without keys" do
      client = build_client(producer: Object.new, pool: offline_pool)
      KBatch.config.arg_crypt = nil
      ENV.delete(KBatch::ArgCrypt::ENV_KEYS)
      expect { client.enqueue("EncryptedSpecWorker", { card: "4111" }) }.to raise_error(KBatch::ArgCrypt::NoKeys)
    end

    it "spills produce failures to the Redis callbacks outbox instead of raising" do
      producer = Object.new
      producer.define_singleton_method(:produce_sync) { |topic:, key:, payload:| raise StandardError, "broker down" if Oj.load(payload)["args"]["n"] == 2 }

      pushed = []
      stats = []
      pipe = Object.new
      pipe.define_singleton_method(:rpush) { |k, v| pushed << [k, v]; pushed.size }
      redis = Object.new
      redis.define_singleton_method(:pipelined) { |&blk| blk.call(pipe); Array.new(pushed.size) { |i| i + 1 } }
      redis.define_singleton_method(:hincrby) { |k, f, n| stats << [k, f, n] }
      pool = Object.new
      pool.define_singleton_method(:with) { |&blk| blk.call(redis) }
      client = build_client(producer: producer, pool: pool)

      items = (1..3).map { |n| { job_type: "segment.compute", args: { n: n }, runtime: "go" } }
      res = client.enqueue_many(items) # must not raise
      expect(res.map { |r| r[:spooled] }).to eq([nil, true, nil])
      expect(res.all? { |r| KBatch::Client.delivered?(r) }).to be(true)
      expect(pushed.map(&:first)).to eq([KBatch::Keys::KEY_OUTBOX_CALLBACKS])
      expect(Oj.load(pushed.first.last)["args"]["n"]).to eq(2)
      expect(stats).to eq([[KBatch::Keys::KEY_STATS_TOTAL, "spooled", 1]])

      KBatch.config.spill_to_redis = false
      expect { client.enqueue_many(items) }.to raise_error(KBatch::ProduceError)
    ensure
      KBatch.config.spill_to_redis = true
    end
  end

  describe "against a real Redis", if: ENV["KBATCH_TEST_REDIS_URL"] do
    let(:url) { ENV.fetch("KBATCH_TEST_REDIS_URL") }
    let(:pool) { ConnectionPool.new(size: 6, timeout: 5) { Redis.new(url: url) } }
    let(:config) do
      KBatch::Configuration.new.tap do |c|
        c.redis_url = url
        c.concurrency = 2
        c.drain_timeout_sec = 5
        c.arg_crypt = KBatch::ArgCrypt.parse(key_spec)
      end
    end
    let(:watcher) { KBatch::RuntimeWatcher.new(pool, redis_url: url) }
    let(:client) { KBatch::Client.new(config: config, producer: Object.new, redis_pool: pool, watcher: watcher) }
    let(:engine) { KBatch::Worker::Engine.new(config: config, redis_pool: pool, watcher: watcher) }

    before { pool.with(&:flushdb) }
    after { pool.with(&:flushdb) }

    module FeatureSpecLog
      LOG = Hash.new { |h, k| h[k] = [] }
    end

    class FeatureOkWorker
      include KBatch::Worker
      kbatch_options queue: :default
      def perform(args)
        FeatureSpecLog::LOG[:ran] << [job_id, args]
      end
    end

    class FeatureSecretWorker
      include KBatch::Worker
      kbatch_options queue: :default, encrypt: true, retries: 3
      def perform(args)
        FeatureSpecLog::LOG[:secret] << args
        raise "boom #{args['card'][0, 2]}" if args["fail"]
      end
    end

    class FeatureDeadWorker
      include KBatch::Worker
      kbatch_options queue: :default
      def perform(_args)
        raise KBatch::PermanentError, "dead on arrival"
      end
    end

    class FeatureLimitedWorker
      include KBatch::Worker
      kbatch_options queue: :default, retries: 1
      def perform(_args)
        KBatch::RateLimit.concurrent("spec-gate", 1, lease: 60).within { FeatureSpecLog::LOG[:limited] << job_id }
      end
    end

    class FeatureExecUniqWorker
      include KBatch::Worker
      kbatch_options queue: :default, uniq: :while_executing, uniq_ttl: 120, retries: 2
      def perform(args)
        FeatureSpecLog::LOG[:exec_uniq] << [job_id, args]
        raise "transient" if args["fail_once"]
      end
    end

    before do
      FeatureSpecLog::LOG.clear
      allow(KBatch).to receive(:client).and_return(client)
    end

    def push_ready(env)
      env = { "v" => 1, "rt" => "ruby", "q" => "default", "prio" => 50, "att" => 0, "max_att" => 5, "enq_at" => (Time.now.to_f * 1000).to_i }.merge(env)
      hdr = [env["id"], env["rt"], env["q"], "", "", env["bid"].to_s, env["bseq"].to_i, env["att"], env["max_att"], "", env["type"]].join("\t")
      pool.with do |r|
        r.rpush("kb:q:ruby:050:default:ready", "#{hdr}\n#{Oj.dump(env, mode: :compat)}")
        r.sadd("kb:queues:active", "ruby:050:default")
      end
    end

    def run_engine
      engine.process_sync_once!
    end

    def redis(&blk)
      pool.with(&blk)
    end

    it "settles an expired job as a batch SUCCESS: skipped, not dead-lettered, uniq released, counted" do
      batch = KBatch::Batch.create(description: "exp", client: client, on_success: "FeatureOkWorker", on_complete: "FeatureOkWorker")
      batch.send(:add_batch_jobs, 2)
      past = ((Time.now.to_f - 5) * 1000).to_i
      push_ready("id" => "e1", "type" => "FeatureOkWorker", "args" => {}, "bid" => batch.id, "bseq" => 1, "exp_at" => past)
      push_ready("id" => "e2", "type" => "FeatureOkWorker", "args" => { "x" => 1 }, "bid" => batch.id, "bseq" => 2)
      batch.seal!

      run_engine
      st = batch.status
      expect([st[:status], st[:completed_count], st[:failed_count]]).to eq(["success", 2, 0])
      expect(FeatureSpecLog::LOG[:ran].map(&:first)).to eq(["e2"]) # e1 never ran
      expect(redis { |r| r.llen("kb:outbox:dlt") }).to eq(0)
      expect(redis { |r| r.hget("kb:stats:total", "expired") }).to eq("1")
      expect(redis { |r| r.hget("kb:stats:total", "ok") }).to eq("1")
      # on_success and on_complete callbacks were staged exactly once each.
      cbs = redis { |r| r.lrange("kb:outbox:callbacks", 0, -1) }.map { |c| Oj.load(c)["args"]["event"] }
      expect(cbs.sort).to eq(%w[complete success])
    end

    it "wraps jobs in server middleware, decrypts args for the job only, and keeps retries encrypted" do
      seen = []
      config.server_middleware.add(lambda { |_worker, env, &blk|
        seen << env["args"] # middleware sees the encrypted form (safe to log)
        blk.call
      })
      push_ready("id" => "s1", "type" => "FeatureSecretWorker", "args" => config.arg_crypt.encrypt({ "card" => "4111-SECRET", "fail" => true }))
      run_engine

      expect(seen.size).to eq(1)
      expect(KBatch::ArgCrypt.encrypted?(seen.first)).to be(true)
      expect(FeatureSpecLog::LOG[:secret]).to eq([{ "card" => "4111-SECRET", "fail" => true }])

      retry_json = redis { |r| r.lindex("kb:outbox:delayed", 0) }
      expect(retry_json).not_to be_nil
      expect(retry_json).not_to include("4111-SECRET")
      retry_env = Oj.load(retry_json)
      expect(KBatch::ArgCrypt.encrypted?(retry_env["args"])).to be(true)
      expect(retry_env["att"]).to eq(1)
      expect(retry_env["err"]).to eq("boom 41") # error messages are NOT encrypted (documented)
    end

    it "reschedules an over-limit job without consuming an attempt and without counting an error" do
      redis { |r| r.zadd("kb:rl:spec-gate", ((Time.now.to_f + 60) * 1000).to_i, "other-holder") } # gate is full
      push_ready("id" => "l1", "type" => "FeatureLimitedWorker", "args" => {}, "max_att" => 1)
      run_engine

      expect(FeatureSpecLog::LOG[:limited]).to be_empty
      item = redis { |r| r.lindex("kb:outbox:delayed", 0) }
      env = Oj.load(item)
      expect(env["att"]).to eq(0)
      expect(env["rs"]).to eq(1)
      expect(env["run_at"]).to be > (Time.now.to_f * 1000).to_i
      expect(redis { |r| r.llen("kb:outbox:dlt") }).to eq(0)
      expect(redis { |r| r.hget("kb:stats:total", "resched") }).to eq("1")
      expect(redis { |r| r.hget("kb:stats:total", "retry") }).to be_nil
    end

    it "falls back to an ordinary failure once a job was rescheduled MAX_RESCHEDULES times" do
      redis { |r| r.zadd("kb:rl:spec-gate", ((Time.now.to_f + 60) * 1000).to_i, "other-holder") }
      push_ready("id" => "l2", "type" => "FeatureLimitedWorker", "args" => {}, "max_att" => 0, "rs" => KBatch::RateLimit::MAX_RESCHEDULES)
      run_engine
      expect(redis { |r| r.llen("kb:outbox:dlt") }).to eq(1)
    end

    it "fires on_death once, on the first dead job, before the batch finishes" do
      batch = KBatch::Batch.create(description: "death", client: client, on_death: "FeatureOkWorker", on_complete: "FeatureOkWorker")
      batch.send(:add_batch_jobs, 3)
      push_ready("id" => "d1", "type" => "FeatureDeadWorker", "args" => {}, "bid" => batch.id, "bseq" => 1)
      push_ready("id" => "d2", "type" => "FeatureDeadWorker", "args" => {}, "bid" => batch.id, "bseq" => 2)
      batch.seal!
      run_engine

      events = redis { |r| r.lrange("kb:outbox:callbacks", 0, -1) }.map { |c| Oj.load(c)["args"]["event"] }
      expect(events).to eq(["death"]) # batch still running (job 3 not added), two deaths, one callback
      expect(batch.status[:status]).to eq("running")
    end

    it "encrypts and routes jobs for handlers registered by another runtime (specs are loaded lazily)" do
      redis do |r|
        r.hset("kb:cfg:handlers", "go.payment", Oj.dump({ "job_type" => "go.payment", "runtime" => "go", "queue" => "payments", "priority" => 15, "max_attempts" => 4, "encrypt" => true }, mode: :compat))
      end
      sent = []
      producer = Object.new
      producer.define_singleton_method(:produce_sync) { |topic:, key:, payload:| sent << Oj.load(payload) }
      c = KBatch::Client.new(config: config, producer: producer, redis_pool: pool, watcher: watcher)
      c.enqueue_many([{ job_type: "go.payment", args: { card: "4111-SECRET" } }])

      expect(sent.size).to eq(1)
      expect(sent.first["q"]).to eq("payments")
      expect(sent.first["prio"]).to eq(15)
      expect(KBatch::ArgCrypt.encrypted?(sent.first["args"])).to be(true)
      expect(Oj.dump(sent.first)).not_to include("4111-SECRET")
    end

    it "stops fetching while quiet but keeps in-flight bookkeeping, and resumes" do
      push_ready("id" => "q1", "type" => "FeatureOkWorker", "args" => {})
      engine.quiet!
      expect(engine.quiet?).to be(true)
      expect(run_engine).to eq(0)
      expect(redis { |r| r.llen("kb:q:ruby:050:default:ready") }).to eq(1)
      engine.resume!
      expect(run_engine).to eq(1)
    end

    it "routes delayed & retry envelopes into cascading Kafka tiers and caps queue names at 64 bytes" do
      sent = []
      producer = Object.new
      producer.define_singleton_method(:produce_sync) { |topic:, key:, payload:| sent << [topic, key, Oj.load(payload)] }
      c = KBatch::Client.new(config: config, producer: producer, redis_pool: pool, watcher: watcher)

      c.enqueue_in(30, "FeatureOkWorker", { s: "near" })
      c.enqueue_in(600, "FeatureOkWorker", { s: "10m" })
      c.enqueue_in(3 * 3600, "FeatureOkWorker", { s: "3h" })
      c.enqueue_in(3 * 86_400, "FeatureOkWorker", { s: "3d" }, queue: "q" * 120)

      expect(sent.map(&:first)).to eq([
        KBatch::Keys::TOPIC_DELAYED,
        KBatch::Keys::TOPIC_SCHED_2M,
        KBatch::Keys::TOPIC_SCHED_2H,
        KBatch::Keys::TOPIC_SCHED_24H
      ])
      expect(sent[0][2]["hop_at"]).to be_nil
      expect(sent[1][2]["hop_at"]).to be_within(5_000).of(sent[1][2]["enq_at"] + 120_000)
      expect(sent[3][2]["q"].bytesize).to eq(KBatch::Keys::MAX_QUEUE_NAME_LEN)
      # Zero Redis pointers written at enqueue time!
      expect(redis { |r| r.zcard(KBatch::Keys::KEY_SCHED_PENDING) }).to eq(0)

      now_ms = (Time.now.to_f * 1000).to_i
      retry_env = { "q" => "default", "att" => 1, "run_at" => now_ms + 30_000 }
      expect(KBatch::Keys.route_delayed_topic(retry_env, now_ms)).to eq(KBatch::Keys::TOPIC_RETRY_15S)
      expect(retry_env["hop_at"]).to eq(now_ms + 15_000)
    end

    it "stores compact int64 uniq owner tokens (OBJ_ENCODING_INT) and supports 0-queue-RAM uniq: :while_executing" do
      sent = []
      producer = Object.new
      producer.define_singleton_method(:produce_sync) { |topic:, key:, payload:| sent << Oj.load(payload) }
      c = KBatch::Client.new(config: config, producer: producer, redis_pool: pool, watcher: watcher)

      # 1. until_executed lock uses Redis OBJ_ENCODING_INT ("int") instead of 36B UUID string!
      res = c.enqueue("FeatureOkWorker", { order: 42 }, uniq: true)
      rkey = KBatch::Uniq.redis_key_from_hex(sent.last["ufp"])
      expect(redis { |r| r.object("ENCODING", rkey) }).to eq("int")
      push_ready(sent.last)
      run_engine
      expect(redis { |r| r.exists?(rkey) }).to be(false)
      expect(res[:deduped]).to be(false)

      # 2. while_executing writes ZERO Redis keys while queued on Kafka, deduplicates active holders,
      #    and releases the lock even when a run fails and schedules a retry!
      sent.clear
      c.enqueue("FeatureExecUniqWorker", { acct: 99 })
      c.enqueue("FeatureExecUniqWorker", { acct: 99 })
      expect(sent.size).to eq(2)
      exec_rkey = KBatch::Uniq.redis_key_from_hex(sent.first["ufp"])
      expect(redis { |r| r.exists?(exec_rkey) }).to be(false) # 0 bytes in Redis while queued!

      # Simulate another pod currently executing the same fingerprint:
      redis { |r| r.set(exec_rkey, KBatch::Uniq.owner_token("other-pod-job"), ex: 120) }
      push_ready(sent.first)
      run_engine
      expect(FeatureSpecLog::LOG[:exec_uniq]).to be_empty # deduped at execution time!
      expect(redis { |r| r.exists?(exec_rkey) }).to be(true) # other pod's lock untouched!

      # Clear other pod's lock; now a failing run that schedules a retry MUST release its while_executing lock!
      redis { |r| r.del(exec_rkey) }
      c.enqueue("FeatureExecUniqWorker", { acct: 99, fail_once: true })
      fail_env = sent.last
      fail_rkey = KBatch::Uniq.redis_key_from_hex(fail_env["ufp"])
      push_ready(fail_env)
      run_engine
      expect(FeatureSpecLog::LOG[:exec_uniq].size).to eq(1)
      expect(redis { |r| r.llen(KBatch::Keys::KEY_OUTBOX_DELAYED) }).to eq(1)
      expect(redis { |r| r.exists?(fail_rkey) }).to be(false)
    end

    it "uses O(1) Redis Hash memory for sliding window rate limiters and compacts succeeded batch bitmaps" do
      win = KBatch::RateLimit.window("o1-ruby-win", 50_000, :minute, redis_pool: pool)
      150.times { win.within {} }
      expect(redis { |r| r.type("kb:rl:o1-ruby-win") }).to eq("hash")
      expect(redis { |r| r.hlen("kb:rl:o1-ruby-win") }).to be_between(1, 26)
      expect(win.info[:used]).to be_between(145, 155)

      # Succeeded batch eliminates :seq key and deletes :touchbit/:okbit/:failbit immediately on completion!
      b = KBatch::Batch.create(description: "compact-ruby", client: client)
      b.send(:add_batch_jobs, 2)
      expect(redis { |r| r.exists?(KBatch::Keys.batch_seq_key(b.id)) }).to be(false)
      push_ready("id" => "cb1", "type" => "FeatureOkWorker", "args" => {}, "bid" => b.id, "bseq" => 1)
      push_ready("id" => "cb2", "type" => "FeatureOkWorker", "args" => {}, "bid" => b.id, "bseq" => 2)
      b.seal!
      run_engine
      expect(b.status[:status]).to eq("success")
      expect(redis { |r| r.exists?(KBatch::Keys.batch_touchbit_key(b.id)) }).to be(false)
      expect(redis { |r| r.exists?(KBatch::Keys.batch_okbit_key(b.id)) }).to be(false)
      expect(redis { |r| r.exists?(KBatch::Keys.batch_failbit_key(b.id)) }).to be(false)
    end

    it "routes KBatch::RateLimit to a dedicated rate_limit_redis_url when configured" do
      # Without rate_limit_redis_url, Client reuses its core redis_pool.
      expect(client.rate_limit_redis_pool).to equal(client.redis_pool)

      # With rate_limit_redis_url pointing to a separate DB, kb:rl:* keys never touch core Redis.
      rl_url = config.redis_url.sub(%r{/\d+\z}, "/14")
      rl_cfg = KBatch::Configuration.new
      rl_cfg.redis_url = config.redis_url
      rl_cfg.rate_limit_redis_url = rl_url
      rl_cfg.rate_limit_redis_pool_size = 4
      split_client = KBatch::Client.new(config: rl_cfg, redis_pool: pool, watcher: watcher)
      expect(split_client.rate_limit_redis_pool).not_to equal(split_client.redis_pool)

      split_client.rate_limit_redis_pool.with(&:flushdb)
      begin
        allow(KBatch).to receive(:client).and_return(split_client)
        lim = KBatch::RateLimit.window("dedicated-rl-test", 100, :minute)
        5.times { lim.within {} }
        expect(lim.info[:used]).to eq(5)
        expect(split_client.rate_limit_redis_pool.with { |r| r.exists?("kb:rl:dedicated-rl-test") }).to be(true)
        expect(redis { |r| r.exists?("kb:rl:dedicated-rl-test") }).to be(false)

        lim.reset!
        expect(split_client.rate_limit_redis_pool.with { |r| r.exists?("kb:rl:dedicated-rl-test") }).to be(false)
      ensure
        split_client.rate_limit_redis_pool.with(&:flushdb) rescue nil
        split_client.close
      end
    end
  end
end
