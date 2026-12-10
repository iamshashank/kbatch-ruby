# KBatch (`kbatch` Ruby Gem — v2)

[![CI](https://github.com/iamshashank/kbatch-ruby/actions/workflows/ci.yml/badge.svg)](https://github.com/iamshashank/kbatch-ruby/actions/workflows/ci.yml)
[![coverage](.github/badges/coverage.svg)](https://github.com/iamshashank/kbatch-ruby/actions/workflows/ci.yml)

Production-grade distributed background job, workflow batch, and multi-tenant fair-queuing engine for Ruby & Rails—powered by **Apache Kafka** for durable, virtually unlimited backlog storage and **Redis 7+** strictly for bounded dispatch windows, atomic leases, and compact bitmaps. 100% wire-, batch-, uniqueness-, encryption-, and rate-limit-compatible with [`kbatch-go`](../kbatch-go).

---

## Table of Contents

1. [Architecture Overview & Bounded Redis Memory Model](#1-architecture-overview--bounded-redis-memory-model)
2. [Installation & Rails Setup](#2-installation--rails-setup)
3. [Configuration Reference](#3-configuration-reference)
4. [Defining Workers & Enqueuing Jobs](#4-defining-workers--enqueuing-jobs)
5. [Batches, Callbacks & Cross-Runtime (Ruby + Go) Workflows](#5-batches-callbacks--cross-runtime-ruby--go-workflows)
6. [Delayed Jobs, Retries, Cascading Timing Wheel & Expiring Jobs](#6-delayed-jobs-retries-cascading-timing-wheel--expiring-jobs)
7. [Job Uniqueness (`until_executed` vs `while_executing`)](#7-job-uniqueness-until_executed-vs-while_executing)
8. [Argument Encryption at Rest](#8-argument-encryption-at-rest)
9. [Distributed Rate Limiters](#9-distributed-rate-limiters)
10. [Multi-Tenant Fairness (WFQ) & Tenant Guard](#10-multi-tenant-fairness-wfq--tenant-guard)
11. [Recurring Cron Schedules](#11-recurring-cron-schedules)
12. [Guarantees & Non-Guarantees](#12-guarantees--non-guarantees)
13. [Concurrency Deep Dive: Single Topic vs. Multiple Topics, Partitions & Worker Pools](#13-concurrency-deep-dive-single-topic-vs-multiple-topics-partitions--worker-pools)
14. [Instrumentation & Observability: Prometheus, Grafana, New Relic, Datadog & OTel](#14-instrumentation--observability-prometheus-grafana-new-relic-datadog--otel)
15. [Programmatic Ruby API (`Sidekiq::API` Style) & Web Console](#15-programmatic-ruby-api-sidekiqapi-style--web-console)
16. [Signals, Rolling Restarts & Production Checklist](#16-signals-rolling-restarts--production-checklist)

---

## 1. Architecture Overview & Bounded Redis Memory Model

Traditional Redis-backed job queues store every waiting, delayed, and retrying job payload in Redis RAM—causing multi-tens-of-GB memory spikes and `OOM` outages during downstream incidents or 100M-job backfills. Traditional Kafka-only job runners tie worker concurrency to Kafka partition counts and suffer from consumer-group rebalance storms when a single job runs slowly.

**KBatch v2 combines the strengths of both systems while eliminating their failure modes:**

```text
  Rails / Go Producers
         │
         ├── Live Jobs ────────────────► kbatch.jobs.<queue>  /  kbatch.fair.{time,throughput}
         ├── Scheduled (>= 2m) ────────► kbatch.sched.{24h, 2h, 15m, 2m} ──┐
         └── Retries (>= 15s) ─────────► kbatch.retry.{2h, 15m, 2m, 15s} ──┴─► kbatch.delayed (<2m / <15s)
                                                                                      │
                                      ┌───────────────────────────────────────────────┘
                                      ▼
                        kbatch-control (Go Control Plane, 2+ HA pods)
                  • Feeders stream Kafka -> bounded Redis ready windows
                  • Pauses Kafka partitions when Redis window or RAM >= 80%
                  • Flushes worker outboxes, dispatches due pointers, reclaims dead leases
                                      │
                                      ▼
                     Redis 7+ (`maxmemory-policy noeviction`)
                  • Ready windows: <= 5,000 jobs/plain queue, <= 500 jobs/tenant
                  • Near-horizon delay ZSET (`kb:sched:pending`): <= 50,000 pointers
                  • Active leases (`kb:leases`) + 3-bit/job batch bitmaps
                                      │
                 ┌────────────────────┴────────────────────┐
                 ▼                                         ▼
   Ruby Pre-Forked Workers (`bundle exec kbatch`)     Go Worker Pods (`kbatch.NewWorker`)
   • CoW master forks W processes × C threads         • Goroutine pool polling Redis
   • Zero Kafka consumer sockets in workers!          • Shares batches, limiters & uniq locks
```

### How Redis Memory Stays Strictly Bounded at 100M+ Jobs
- **Bounded Ready Windows:** Only up to `window_max` (default `5,000`) jobs per plain queue and `500` jobs per active WFQ tenant sit in Redis; the remaining 100M+ jobs stay on sequential Kafka disk. Payloads `>= 256 B` are transparently gzip-compressed.
- **Cascading Kafka Timing Wheel (`0 B` in Redis for long delays/retries):** Retries `>= 15s` and scheduled jobs `>= 2m` wait on fixed-step Kafka tier topics (`kbatch.retry.*`, `kbatch.sched.*`) consuming **zero Redis bytes**. Only the final `<15s` / `<2m` precision head enters `kb:sched:pending` (hard-capped at `50,000` pointers with Kafka backpressure).
- **Zero-Queue-RAM Uniqueness Option (`uniq: :while_executing`):** Deduplicates active executions without writing any Redis keys while jobs wait in Kafka. `until_executed` locks use 24-byte binary XXH64 keys and `OBJ_ENCODING_INT` signed 64-bit owner tokens (`~96 B`/lock).
- **$O(1)$ Sliding-Window Rate Limiters:** Sliding `window` limiters use a 25-sub-bucket Redis Hash (`<= 26` fields, `~260 B` constant RAM even at `limit = 1_000_000`).
- **Immediate Batch Compaction:** Sequence numbers live inside `kb:b:<id>` (no separate `:seq` key), and `:touchbit` / `:okbit` / `:failbit` bitmaps are deleted immediately when a batch reaches `success`.
- **80% Redis RAM Circuit Breaker:** If Redis `used_memory / maxmemory` reaches `80%`, `kbatch-control` feeders pause Kafka ingestion cluster-wide (resuming at `76%` hysteresis) so active worker ACKs, leases, and batch completions always have headroom to drain Redis safely.

---

## 2. Installation & Rails Setup

### Prerequisites & 60-Second Local Start
- **Ruby 3.2+**, **Apache Kafka 3.x+**, **Redis 7.0+** (`maxmemory-policy noeviction`), and at least one running **`kbatch control`** daemon (from `kbatch-go`).
- **Multi-Tenant Fairness Partition Cap:** By default, `kbatch control` provisions `kbatch.fair.time` and `kbatch.fair.throughput` with **128 partitions** (`KBATCH_FAIR_PARTITIONS=128`), which caps head-of-line-isolated parallel fair tenants at **128** on Kafka. Set `KBATCH_FAIR_PARTITIONS` higher (e.g. `256` or `512`) *before* first topic creation if you expect more concurrent heavy tenants. Both Go (`StickyKeyPartitioner` / Murmur2) and Ruby (`murmur2_random`) hash `tenant_id` with identical Kafka Murmur2 so both runtimes always route the same tenant to the same partition.
- **Try everything in Docker:** Run `make up` in `kbatch-demo` and open **`http://localhost:3001/kbatch`** (Console) and **`http://localhost:3001`** (interactive demo triggers).

Add `kbatch` to your `Gemfile`:

```ruby
gem "kbatch"
```

Create `config/initializers/kbatch.rb`:

```ruby
KBatch.configure do |c|
  c.brokers           = ENV.fetch("KBATCH_BROKERS", "localhost:9092").split(",")
  c.redis_url         = ENV.fetch("KBATCH_REDIS_URL", "redis://localhost:6379/0")
  c.service_name      = ENV.fetch("KBATCH_SERVICE_NAME", "billing-rails")
  c.env               = Rails.env
  c.redis_pool_size   = Integer(ENV.fetch("KBATCH_REDIS_POOL", "25"))
  c.concurrency       = Integer(ENV.fetch("KBATCH_CONCURRENCY", "5"))
  c.workers           = Integer(ENV.fetch("KBATCH_WORKERS", "0")) # 0 = Etc.nprocessors
  c.drain_timeout_sec = "unlimited" # wait for in-flight jobs on SIGTERM up to k8s grace period

  # Record operator identity in KBatch audit logs for Web Console actions:
  c.web_actor = ->(env) { env["warden"]&.user&.email || env["REMOTE_USER"] }
end
```

Mount the built-in Material UI Operations Console in `config/routes.rb` (uses **only Redis**, zero Kafka connections in Rails web pods):

```ruby
authenticate :user, ->(u) { u.admin? } do
  mount KBatch::Web => "/kbatch"
end
```

> **Note on Fork Safety & Lazy Kafka Producer:** `WaterDrop` (`librdkafka`) is initialized **lazily** on the first `.perform_async` / `KBatch.enqueue` call. Pure Ruby worker processes forked by `bundle exec kbatch` never open Kafka sockets unless a job's `#perform` enqueues child jobs.

---

## 3. Configuration Reference

| Option | Env Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `brokers` | `KBATCH_BROKERS` | `["localhost:9092"]` | Comma-separated Kafka bootstrap servers (used by producers). |
| `redis_url` | `KBATCH_REDIS_URL` | `"redis://localhost:6379/0"` | Dedicated KBatch Redis 7+ URL (`maxmemory-policy noeviction`). |
| `redis_pool_size` | `KBATCH_REDIS_POOL` | `20` | Connection pool size per process (worker auto-raises to `max(concurrency + 6, redis_pool_size)`). |
| `workers` | `KBATCH_WORKERS` | `0` (`Etc.nprocessors`) | OS worker processes forked by `KBatch::Supervisor` (`1` = single-process mode). |
| `concurrency` | `KBATCH_CONCURRENCY` | `4` | Worker execution threads per OS process. |
| `prefetch` | `KBATCH_PREFETCH` | `1` | Multiplier on idle thread slots per Redis `checkout_batch` call (capped at 32/call). |
| `queues` | CLI `-q a,b` | `[]` (all Ruby queues) | Restricts a worker pool to specific plain queues (empty = all Ruby plain + fair queues). |
| `lease_ttl_sec` | `KBATCH_LEASE_TTL_SEC` | `180.0` | Worker job lease TTL in seconds; renewed automatically every `lease_ttl_sec / 3`. |
| `drain_timeout_sec` | `KBATCH_DRAIN_TIMEOUT` | `30.0` | Seconds to wait for running jobs on `SIGTERM` (`"unlimited"` or `< 0` waits indefinitely while renewing leases). |
| `spill_to_redis` | `KBATCH_SPILL` | `true` (`!= "0"`) | Spills failed Kafka produces to `kb:outbox:callbacks` so transient broker blips don't fail web requests. |
| `max_spill_size` | `KBATCH_MAX_SPILL` | `100_000` | Hard cap on `kb:outbox:callbacks` items accepted via producer spill to protect Redis RAM. |
| `arg_crypt` | `KBATCH_ENCRYPTION_KEYS` | `nil` (from env) | AES-256-GCM keyring (`"k2:<base64>,k1:<base64>"`) for `encrypt: true` workers. |
| `web_auth` | — | `nil` | Optional `->(rack_env) { bool }` guard when not using Devise/route constraints. |
| `web_actor` | — | `nil` | `->(rack_env) { string }` actor name recorded in `kb:audit` on UI mutations. |
| `client_middleware` | — | `MiddlewareChain` | Outermost-first chain wrapping every enqueued envelope before Kafka produce. |
| `server_middleware` | — | `MiddlewareChain` | Outermost-first chain wrapping every checked-out job's `#perform`. |

---

## 4. Defining Workers & Enqueuing Jobs

### Defining a Ruby Worker
Include `KBatch::Worker`. Zero YAML routing files are required—workers publish their `kbatch_options` spec to `kb:cfg:handlers` on startup so both Ruby and Go producers automatically route by `job_type`.

```ruby
class Orders::SyncWorker
  include KBatch::Worker

  kbatch_options(
    queue: :orders,          # target Kafka topic: kbatch.jobs.orders
    priority: 20,            # 0 = highest, 50 = default, 100+ = low
    retries: 5,              # max retry attempts before kbatch.dead_letter
    timeout: 180,            # advisory handler timeout (seconds)
    uniq: :while_executing,  # false | true (:until_executed) | :while_executing
    uniq_ttl: 3600,          # uniqueness lock TTL (seconds)
    fairness: :time,         # nil | :time | :throughput (enables WFQ multi-tenant scheduling)
    encrypt: false           # true = AES-256-GCM encrypt args before Kafka/Redis
  )

  def perform(args)
    # Keys in `args` are always Strings ("order_id", not :order_id) for Go <-> Ruby JSON parity.
    # Helper accessors available inside #perform:
    #   job_id, batch_id, tenant_id, attempt, kbatch_envelope
    OrderSyncService.call(
      order_id: args.fetch("order_id"),
      tenant_id: tenant_id,
      attempt: attempt
    )
  end
end
```

### Enqueuing Jobs One-by-One

```ruby
# Idiomatic class helpers (queue / retries / uniqueness come from kbatch_options)
Orders::SyncWorker.perform_async({ order_id: 101 }, tenant_id: "acme")
Orders::SyncWorker.perform_in(300, { order_id: 102 }, tenant_id: "acme") # 5 minutes

# Absolute schedule (max horizon 14 days) + deadline: skipped, never retried, if not started in time
Orders::SyncWorker.perform_async(
  { order_id: 103 },
  run_at: 2.hours.from_now,
  expire_at: 3.hours.from_now
)

# Per-call overrides: custom id (idempotency key), priority, retries, uniqueness, encryption
Orders::SyncWorker.perform_async(
  { order_id: 104 },
  id: "sync-order-104",
  priority: 5,
  retries: 2,
  uniq: true,              # until_executed; or uniq: :while_executing for 0 B of Redis while queued
  uniq_ttl: 600,
  encrypt: true            # needs KBATCH_ENCRYPTION_KEYS
)

# Enqueue a Go handler by name from Rails (routing is auto-discovered from kb:cfg:handlers)
KBatch.enqueue("segment.export", { segment_id: 42 }, tenant_id: "acme")
KBatch.enqueue_in(60, "segment.export", { segment_id: 43 })
KBatch.enqueue_at(2.hours.from_now, "ledger.reconcile", { account_id: 9 })

# The result tells you what happened
res = KBatch.enqueue("segment.export", { segment_id: 44 }, uniq: true)
res[:job_id]    # => "7f1c..."
res[:deduped]   # => true when an identical unique job is already queued
```

Per-call options (all work on `perform_async`, `perform_in`, `KBatch.enqueue*`, `enqueue_many` items and `batch.push`):

| Option | Meaning |
| :--- | :--- |
| `tenant_id:` | WFQ tenant for fair scheduling & tenant guard |
| `queue:` / `priority:` / `retries:` | Per-call override of `kbatch_options` (`priority` 0 = highest) |
| `run_at:` / `perform_in(sec, ...)` | Delay up to 14 days (cascading Kafka timing wheel, `0 B` Redis) |
| `expire_at:` | Skip (no retry, no DLT, batch counts it as success) if not started by then |
| `uniq: true \| :while_executing`, `uniq_ttl:` | Deduplicate (see section 7); the result has `deduped: true` when skipped |
| `encrypt: true` | AES-256-GCM args at rest |
| `id:` | Your own job id, usable as an idempotency key |

### Bulk Enqueue (`KBatch.enqueue_many`)

`enqueue_many` claims all uniqueness locks in one Redis pipeline and produces to Kafka in 500-record async batches, so it is the right call for anything beyond a few jobs. Items may mix Ruby and Go handlers; results come back in the same order as the input.

```ruby
Order.where(synced: false).in_batches(of: 5_000) do |rel|
  items = rel.pluck(:id, :tenant_id).map do |id, tenant|
    { job_type: "Orders::SyncWorker", args: { order_id: id }, tenant_id: tenant.to_s, uniq: true }
  end
  results = KBatch.enqueue_many(items) # same order as `items`
  deduped = results.count { |r| r[:deduped] }
  puts "enqueued=#{results.size - deduped} deduped=#{deduped}"
end
```

> Prefer chunks of ~1,000-5,000 items. If Kafka is down, jobs are durably spilled to the Redis outbox (`result[:spooled]`) and forwarded by `kbatch-control` once it recovers, so a successful return always means "accepted".

### Controlling Failure & Retry Behavior Inside `#perform`
- **Normal `StandardError`:** Retried with Sidekiq-style jittered polynomial backoff `min(24h, 5 + attempt^4 + rand(0..9)*(attempt + 1))` up to `retries`.
- **`raise KBatch::RetryAfterError.new("429 upstream", delay_sec: 45)`:** Consumes 1 retry attempt using your exact custom delay (`45s`).
- **`raise KBatch::PermanentError, "invalid payload"`:** Skips remaining retries and routes immediately to the Dead Letter Topic (`kbatch.dead_letter`) + settles batch `failbit`.

---

## 5. Batches, Callbacks & Cross-Runtime (Ruby + Go) Workflows

KBatch supports Sidekiq-Enterprise-style batches with `on_complete`, `on_success`, and `on_death` callbacks—including **polyglot batches** where Ruby and Go workers execute legs of the same batch and trigger callbacks in either language:

```ruby
batch = KBatch::Batch.create(
  description: "End-of-Day Tenant Settlement",
  on_success:  { job_type: "Billing::SendReceiptWorker", args: { org_id: 77 } },
  on_complete: { job_type: "Billing::AuditBatchWorker",  args: { org_id: 77 } },
  on_death:    { job_type: "Alerts::PagerDutyWorker",    args: { severity: "high" } }
)

# `batch.jobs` pushes items (chunked) and atomically seals the batch at the end of the block:
batch.jobs do
  batch.push("Billing::PrepareLedgerWorker", { org_id: 77 }, tenant_id: "org_77")
  batch.push("invoice.render_pdf", { org_id: 77 }, runtime: "go", tenant_id: "org_77")
end

# Inspect progress in O(1)
st = batch.status
st.status          # "running" | "success" | "complete" | "cancelled"
st.total_jobs      # => 2
st.completed_count # => 2
st.failed_count    # => 0
st.pending_count   # => 0
st.progress        # => 1.0

# Cancel in <50ms across all Go + Ruby pods via Redis Pub/Sub:
batch.cancel!
```

### Pushing Jobs One-by-One and in Bulk

`batch.push` adds one job, `batch.push_many` reserves a window of sequence numbers and publishes the whole array in one round trip. Both can be called repeatedly (and from several threads) before the batch is sealed; the block form seals for you.

```ruby
batch = KBatch::Batch.create(
  description: "End-of-Day Tenant Settlement",
  on_success:  { job_type: "Billing::SendReceiptWorker", args: { org_id: 77 } },
  on_complete: { job_type: "segment.export",             args: { segment_id: 1 } }, # Go callback!
  on_death:    { job_type: "Alerts::PagerDutyWorker",    args: { severity: "high" } }
)

# Block form: seals automatically when the block returns.
batch.jobs do
  batch.push("Orders::SyncWorker", { order_id: 1 }, tenant_id: "org_77")            # one by one
  batch.push_many(                                                                   # in bulk
    (2..1_001).map { |i| { job_type: "Orders::SyncWorker", args: { order_id: i }, tenant_id: "org_77" } }
  )
end

st = batch.status   # O(1)
puts "#{st.status} #{st.completed_count}/#{st.total_jobs} failed=#{st.failed_count} #{(st.progress * 100).round}%"

batch.cancel!       # stops all queued jobs on every Go + Ruby pod in <50ms
batch
```

Without the block form, call `batch.seal!` yourself after the **last** push. Callbacks can only fire on a sealed batch.

### Polyglot Batches (Ruby + Go in One Batch)

```ruby
batch = KBatch::Batch.create(
  description: "Polyglot settlement",
  on_success: { job_type: "batch.done", args: { org_id: 77 } }, # Go callback
  on_death:   { job_type: "Billing::SendReceiptWorker", args: { org_id: 77 } }
)
batch.jobs do
  batch.push("Orders::SyncWorker", { order_id: 7 })                                 # Ruby (class name)
  batch.push("invoice.render_pdf", { org_id: 77 }, runtime: "go", queue: "pdf")     # Go
end
batch
```

The mirror image (a Go producer pushing Ruby jobs, Go callbacks, a Go worker pool) is in the [`kbatch-go` cookbook](../kbatch-go/README.md#cookbook-enqueue-bulk-batches-cron--cross-runtime). Quick reference:

| Producer | Target handler | How to enqueue | How routing is decided |
| :--- | :--- | :--- | :--- |
| Ruby | Ruby | `Orders::SyncWorker.perform_async(args)` | Class helper uses its own `kbatch_options` |
| Ruby | Go | `KBatch.enqueue("segment.export", args)` | Auto-discovered from `kb:cfg:handlers` (published by Go workers on boot); force with `runtime: "go"` |
| Go | Go | `cl.Enqueue(ctx, "segment.export", args)` | Auto-discovered from `kb:cfg:handlers` |
| Go | Ruby | `cl.Enqueue(ctx, "Orders::SyncWorker", args)` | A `::` in the job type means Ruby; otherwise `kbatch.WithRuntime(kbatch.RuntimeRuby)` |

Rules that make cross-runtime safe: `args` is always a JSON **object**; Ruby handlers see **string keys** (`args["order_id"]`), Go handlers decode into a struct via `json` tags; uniqueness fingerprints, encryption keys (`KBATCH_ENCRYPTION_KEYS`), batches, callbacks and cron schedules are byte-compatible across both runtimes, so any combination works inside one batch.

### Callback Semantics
- **`on_death`:** Fires **at most once**, immediately when the **first** job in the batch permanently fails (hits DLT), without waiting for sibling jobs to finish.
- **`on_complete`:** Fires once every job in the sealed batch has reached a terminal state (`ok`, `expired`, or `dlt`).
- **`on_success`:** Fires once every job in the sealed batch succeeded (`ok` or `expired`, with `failed_count == 0`). If a `"complete"` batch's failed jobs are later replayed from DLT and succeed, the batch upgrades `"complete" -> "success"` and fires `on_success`.
- **Callback Queue / Dedicated Topic Routing:** You can pass `queue: "callbacks"` (or any dedicated queue name, like Sidekiq's `batch.callback_queue`) in `on_complete` / `on_success` / `on_death`. Queue precedence is: per-batch `queue:` → callback worker's registered `kbatch_options queue:` → `KBatch::Keys::CALLBACKS_QUEUE` (`"callbacks"`, routing to `kbatch.jobs.<rt>.callbacks`). Using a dedicated `callbacks` topic ensures callbacks never lag behind regular job queues.
- Every callback receives `"batch_id"` and `"event"` (`"success" | "complete" | "death"`) merged into its `args`.

---

## 6. Delayed Jobs, Retries, Cascading Timing Wheel & Expiring Jobs

### Cascading Kafka Timing Wheel (Up to 14 Days, Bounded Redis RAM)
- Maximum `run_at` schedule horizon: **14 days**.
- **Scheduled jobs (`attempt == 0`):**
  - `< 2 minutes` from `now`: produced to `kbatch.delayed` and indexed in `kb:sched:pending` for millisecond-accurate dispatch and UI `run_now!` / `cancel!` visibility.
  - `>= 2 minutes` from `now`: routed automatically into `kbatch.sched.2m`, `kbatch.sched.15m`, `kbatch.sched.2h`, or `kbatch.sched.24h` (`0 B` in Redis while waiting!). `kbatch-control` cascades them down as each fixed step elapses until `< 2m` remains.
- **Retries & Rate-Limit Reschedules (`attempt > 0 || rs > 0`):**
  - `< 15 seconds`: routed to `kbatch.delayed`.
  - `>= 15 seconds`: routed into `kbatch.retry.15s`, `kbatch.retry.2m`, `kbatch.retry.15m`, or `kbatch.retry.2h` (`0 B` in Redis!).

### Expiring Jobs (`expire_at:` / `valid_till:`)
```ruby
Orders::SyncWorker.perform_async({ order_id: 9 }, expire_at: 10.minutes.from_now)
```
If a job's deadline passes before a worker starts executing it, KBatch skips `#perform`, does **not** retry or dead-letter it, releases any uniqueness lock, increments `expired` metrics, and counts it as a **batch success** (matching Sidekiq Pro expiring job semantics).

---

## 7. Job Uniqueness (`until_executed` vs `while_executing`)

Uniqueness fingerprints are computed over `(job_type, canonical_sorted_plaintext_args)` using a 128-bit dual-XXHash64 digest—**byte-identical between Go and Ruby**.

| Mode | Option | Redis RAM While Queued on Kafka | Deduplication Window | Best For |
| :--- | :--- | :--- | :--- | :--- |
| **Until Executed** | `uniq: true` (or `uniq_mode: :until_executed`) | `~96 B` per unique queued job (`24 B` key + `OBJ_ENCODING_INT` token) | From `.perform_async` until terminal `ok`/`expired`/`dlt` (held across retries!) | Preventing duplicate enqueues of webhook/sync jobs while a copy is already queued or retrying. |
| **While Executing** | `uniq: :while_executing` | **`0 bytes`** | Only while a worker slot is actively inside `#perform` (released on `ok`, `dlt`, **and** `retry`/`resched`!) | Massive 100M-job Kafka backlogs where you want zero Redis lock RAM for queued jobs, while guaranteeing two workers never run `#perform` for the same entity simultaneously. |

---

## 8. Argument Encryption at Rest

Generate a 32-byte AES-256-GCM key and set `KBATCH_ENCRYPTION_KEYS`:

```bash
export KBATCH_ENCRYPTION_KEYS="k1:$(openssl rand -base64 32)"
```

Enable encryption per worker (`kbatch_options encrypt: true`) or per call (`KBatch.enqueue(..., encrypt: true)`):
- Plaintext `args` are encrypted **before** leaving the producer (`{"_kbe" => "v1.k1.<nonce+ciphertext+tag>"}`), so Kafka segments, Redis ready lists, retry envelopes, DLT records, and server middleware logs never see plaintext secrets.
- Uniqueness digests are computed **before** encryption so identical secret args still deduplicate.
- **Zero-downtime key rotation:** Prepend a new key (`KBATCH_ENCRYPTION_KEYS="k2:<new>,k1:<old>"`). Producers encrypt with `k2`; workers decrypt both `k2` and `k1`.
- **Fail-closed:** Enqueuing or executing an encrypted job without keys raises `KBatch::ArgCrypt::NoKeys`. *(Note: Ruby exception messages/backtraces are stored in plaintext—never interpolate raw card/secret values into `raise` messages.)*

---

## 9. Distributed Rate Limiters

`KBatch::RateLimit` enforces cluster-wide limits across **all Ruby and Go worker pods** using a single atomic Redis Lua script (`rate_limit.lua`):

```ruby
class Partners::PushWebhookWorker
  include KBatch::Worker

  # 1. Concurrent limiter (semaphore with crash-safe lease expiry in seconds)
  CONCURRENCY_GATE = KBatch::RateLimit.concurrent("partner-webhook-inflight", 15, lease: 180)

  # 2. Sliding-window limiter (O(1) 25-sub-bucket Redis Hash — ~260B RAM at ANY limit!)
  SLIDING_QUOTA    = KBatch::RateLimit.window("partner-webhook-rate", 500, :minute)

  # 3. Fixed-interval bucket limiter (:second, :minute, :hour, :day, or numeric seconds)
  HOURLY_CAP       = KBatch::RateLimit.bucket("partner-webhook-hourly", 20_000, :hour)

  def perform(args)
    CONCURRENCY_GATE.within do
      SLIDING_QUOTA.within do
        HOURLY_CAP.within { PartnerClient.post(args) }
      end
    end
  end
end
```

- When a limiter is full, `#within` raises `KBatch::OverLimitError`. The worker engine reschedules the job with jitter **without consuming a retry attempt** and **without counting an error** (status `resched`), up to `KBatch::RateLimit::MAX_RESCHEDULES` (`20`), after which it falls through as an ordinary failure.
- Inspect or reset any limiter in $O(1)$: `SLIDING_QUOTA.info` (`{ limit:, used:, remaining:, ttl_ms: }`), `SLIDING_QUOTA.reset!`.

### Choosing the Right Rate Limiter (`concurrent` vs `window` vs `bucket`)

| Limiter | What It Limits | Redis Structure & RAM | Boundary Behavior | Wait / Retry Behavior | Best Used For |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`concurrent`** | Max **simultaneous in-flight** executions at any instant across all pods. | ZSET (`kb:rl:<name>`) storing active holder tokens scored by lease expiry (`~80 B × limit`). | N/A — slot is released immediately when `#within` returns (or auto-reclaimed after `lease` seconds if a pod crashes). | Polls with jittered exponential backoff because it cannot predict when an active holder will finish. | Protecting **connection pools**, **DB primaries**, **slow partner APIs**, or **memory-heavy jobs** (e.g. PDF generation, ML inference) where concurrency — not total calls/min — causes overload. |
| **`window`** | Max calls in **any rolling interval** (e.g. any 60-second span, no boundary spikes). | $O(1)$ 25-sub-bucket Redis Hash (`<= 26` fields, `~260 B` constant RAM even at `limit = 1_000_000`). | **Smooth — zero boundary burst.** Interpolates the oldest overlapping sub-bucket so a burst at `00:59` + `01:00` cannot double the allowed rate. | Returns the exact sub-bucket wait time until capacity opens up, plus small jitter. | **External REST / webhook APIs** (Stripe, Twilio, Shopify, Slack) that enforce strict rolling RPM/RPS quotas and return `429 Too Many Requests` on boundary bursts. |
| **`bucket`** | Max calls per **fixed epoch-aligned interval** (e.g. `14:00:00–14:59:59`, resets at `15:00:00`). | Single Redis String counter (`kb:rl:<name>:<epoch_slot>`, `~64 B` RAM) with `PEXPIRE`. | **Hard reset at interval boundary.** Allows up to `2× limit` across a boundary (e.g. `limit` at `14:59:59` and `limit` at `15:00:00`), then blocks until the next boundary. | Sleeps until the exact start of the next fixed interval (`interval - (now % interval)`), plus jitter. | **Daily / hourly billing quotas**, **vendor monthly/hourly caps** that reset on the clock (e.g. "20,000 emails/hour" or "100,000 API calls/day"), or ultra-cheap coarse throttling. |

**Rule of thumb:**
- Use **`concurrent`** when the downstream bottleneck is *parallelism* (connections, CPU, RAM).
- Use **`window`** for *smooth per-second / per-minute API rate limits* (default choice for third-party APIs).
- Use **`bucket`** for *clock-aligned hourly / daily quotas* or when you want the absolute cheapest single-`INCR` counter.
- You can **nest** them (as shown above) — e.g. `concurrent` to cap open sockets + `window` to cap requests/minute + `bucket` to cap daily spend.

### Disabling & Live-Configuring Rate Limiters (Web UI + Env)

- **Disable locally via env:** Set `KBATCH_RATE_LIMITING_ENABLED=0` (or `KBatch.config.rate_limiting_enabled = false`) to bypass all rate limiters with **zero Redis Lua calls**.
- **Disable or tune live from the Web UI (`/kbatch/config` → Rate Limiting):**
  - Toggle **Rate Limiting Enabled / Disabled** cluster-wide (`kb:cfg:cluster["rate_limiting_enabled"]`).
  - Create, edit, disable, or reset individual named limiters (`kb:cfg:ratelimits`) — changes propagate to all Go and Ruby workers within **2 seconds** without restarts.
- **Offload to a dedicated Redis:** Set `KBATCH_RATE_LIMIT_REDIS_URL` if rate-limited traffic exceeds 10–15% of total volume to keep `rate_limit.lua` completely off the core coordinator Redis.

---

## 10. Multi-Tenant Fairness (WFQ) & Tenant Guard

Noisy-neighbor protection is built into KBatch's two WFQ lanes (`fairness: :time` and `fairness: :throughput`):

- **`fairness: :time`:** Charges a tenant's virtual clock by `actual_duration_ms / weight`. One tenant running slow 30s exports cannot starve 500 other tenants running fast 20ms webhooks!
- **`fairness: :throughput`:** Charges `1.0 / weight` per job (weighted round-robin by job count).
- **Dynamic Weights, Concurrency Caps & Pauses (zero restarts, `<50ms` propagation):**
  ```ruby
  KBatch::Tenants.set_weight!("enterprise_acme", weight: 5.0, max_in_flight: 40)
  KBatch::Tenants.pause!("runaway_tenant")
  KBatch::Tenants.unpause!("runaway_tenant")
  ```
- **Automatic Tenant Guard:** Evaluates sliding 5-minute per-tenant error rates and automatically throttles (`weight = 0.1`) or pauses failing tenants:
  ```ruby
  KBatch::Tenants.configure_guard!(enabled: true, min_samples: 25, error_rate_threshold: 0.5, action: "throttle")
  ```

---

## 11. Recurring Cron Schedules

KBatch runs cluster-singleton cron schedules inside `kbatch-control` using Redis `SET NX` per-minute fire locks and backs up definitions to the compacted `kbatch.config` Kafka topic (**zero SQL tables required**). A schedule can target a Ruby or a Go handler, and can be managed from Ruby, from Go (`client.UpsertCron`), or from the web console; they all write the same `kb:cfg:cron` hash.

```ruby
KBatch.upsert_cron(
  name: "hourly-billing-reconcile",
  cron: "0 * * * *",              # 5-field cron, or @every_minute @hourly @daily @weekly @monthly
  tz: "America/New_York",
  job_type: "Billing::ReconcileWorker",
  queue: :billing,
  args: { mode: "incremental" },
  misfire_policy: "fire_once"     # "skip" | "backfill" (max 100 missed fires)
)

# A Go handler, nightly (runtime inferred from kb:cfg:handlers; force with runtime: "go")
KBatch.upsert_cron(name: "nightly-export", cron: "0 2 * * *", job_type: "segment.export",
                   args: { segment_id: 42 }, tenant_id: "acme")

KBatch.crons.each do |c|
  puts "#{c.name} #{c.cron} enabled=#{c.enabled?} next=#{c.next_run_at} last_job=#{c.last_job_id}"
end

KBatch.disable_cron("nightly-export")
KBatch.enable_cron("nightly-export")
KBatch.trigger_cron("nightly-export")            # fire once right now
KBatch.delete_cron("hourly-billing-reconcile")
```

- **Cron syntax:** standard 5 fields (`*/5 9-17 * * 1-5`, ...) or `@every_minute`, `@hourly`, `@daily`, `@weekly`, `@monthly`.
- **Timezone:** any IANA zone (`tz:`); DST is handled by evaluating the expression in that zone.
- **Misfire policy** (control plane was down when a fire was due): `fire_once` (default, one catch-up fire), `skip`, or `backfill` (up to 100 missed fires).
- **Exactly one fire** per scheduled minute even with many `kbatch-control` pods (Redis `SET NX EX 7d` per fire instant). Each fire is a normal job with the deterministic id `cron:<name>:<unix_ts>`, so retries, tenant fairness, priority and batches apply; handler `uniq` settings are **not** applied to cron fires, so make handlers idempotent (or guard them with a `KBatch::RateLimit.concurrent` limiter) if a slow run must never overlap the next fire.
- Edits take effect on the next 1s control tick; invalid expressions/timezones are rejected at `upsert_cron` time.

---

## 12. Guarantees & Non-Guarantees

Designing reliable distributed systems requires knowing **both** what your job system guarantees and where your application code remains responsible.

### What KBatch Guarantees

| Area | Guarantee | Mechanism |
| :--- | :--- | :--- |
| **Job Execution** | **At-Least-Once Execution** | Producers write to Kafka with `request.required.acks = -1` (all in-sync replicas). Workers check out jobs under a time-bounded lease (`kb:leases`) renewed every `lease_ttl / 3`. If a worker `SIGKILL`s, OOMs, or loses network, `kbatch-control` reclaims the expired lease and retries or dead-letters the job. |
| **Stale Worker Fencing** | **Monotonic Fence Protection on State Transitions** | Every checkout and lease reclaim increments `kb:fence:seq`. `ack_batch.lua` and `renew_leases.lua` verify `fence == current_fence`, so a GC-paused "zombie" worker whose lease already expired can never overwrite retry state or double-count metrics. |
| **Batch Completion & Callbacks** | **Exact Bitmap Convergence & Race-Free Sealing** | Each batch job owns a 1-based `bseq` bit across `touchbit` / `okbit` / `failbit`. Even if fast workers complete every job **before** the producer calls `batch.seal!`, `seal_batch.lua` and `ack_batch.lua` coordinate atomically so `on_complete` and `on_success` are staged to `kb:outbox:callbacks` once and never missed. |
| **Redis Memory Safety** | **Bounded Coordinator RAM at 100M+ Jobs** | Ready windows (`5,000`/queue, `500`/tenant), near-horizon `kb:sched:pending` (`50,000`), cascading Kafka delay/retry tiers (`0 B` in Redis), $O(1)$ window rate limiters (`<= 26` hash fields), active queue/stats cardinality caps, and the **80% Redis RAM high-watermark circuit breaker** prevent unbounded Redis growth. |
| **Purge & Cancel Accounting** | **Zero Leaked Batch Slots or Uniqueness Locks** | `Queue#purge!` and `ScheduledSet#cancel!` never `DEL` raw Redis lists blindly—every purged/cancelled job settles through `ack_batch.lua` into `kbatch.dead_letter`, setting batch `failbit`s and releasing uniqueness locks. |
| **Encryption Confidentiality** | **End-to-End Ciphertext in Storage** | For `encrypt: true` jobs, `args` are AES-256-GCM encrypted before leaving the producer and decrypted only in memory right before `#perform` (retries, DLT, Redis ready lists, and UI views never hold plaintext `args`). |

### What KBatch Explicitly Does NOT Guarantee (Non-Guarantees)

1. **NO Exactly-Once Side Effects (`#perform` MUST Be Idempotent):**
   - KBatch guarantees **at-least-once** execution, **not** exactly-once execution of external side effects.
   - Duplicate `#perform` runs can occur if:
     - A worker executes an external API call or commits a DB write and crashes/OOMs milliseconds before `flush_acks_now!` reaches Redis.
     - A worker stalls longer than `lease_ttl_sec` without renewing its lease (e.g., stuck C-extension blocking the process or prolonged network partition), causing `kbatch-control` to reclaim and re-run the job.
     - A Kafka produce times out on the network after the broker committed it, and `spill_to_redis` spools a second copy to `kb:outbox:callbacks`.
   - **Rule:** Guard external mutations in `#perform` with idempotency keys, `INSERT ... ON CONFLICT DO NOTHING`, or state-machine guards.
2. **NO Strict FIFO Ordering:**
   - Jobs are **not** guaranteed to execute or finish in strict enqueue order:
     - Multiple worker threads/pods check out and execute jobs from the bounded Redis ready list **in parallel**—job `#2` can finish before job `#1`.
     - Failed jobs enter backoff retry tiers while subsequent jobs proceed immediately.
     - Rate-limited jobs (`OverLimitError`) reschedule behind non-throttled jobs.
     - Multi-tenant WFQ intentionally reorders across tenants by virtual time so small tenants jump ahead of bulk-flooding tenants.
   - *(If two steps must run strictly sequentially, enqueue Step B from the end of Step A's `#perform` or from a Batch `on_success` callback.)*
3. **NO Hard Real-Time Wall-Clock Dispatch:**
   - `perform_in` / `enqueue_at(t)` guarantees **not before `t`**, **not** "at the exact millisecond `t`". Actual start time is `t + tier_cascade_step_jitter + control_poll_interval + queue_wait_time`.
4. **NO Guaranteed Deduplication During a Redis Outage (Uniqueness Fails Open):**
   - By design, both `uniq: true` (`until_executed`) and `uniq: :while_executing` **fail open** (incrementing `kbatch.uniq.failed_open`) if Redis is unreachable so job ingestion and processing do not halt. Treat KBatch uniqueness as a high-efficiency load/concurrency reducer, not a substitute for a SQL `UNIQUE` index on financial ledgers.
5. **NO Preemptive Ruby Thread Murder on `timeout`:**
   - Calling `Thread#kill` (`Timeout.timeout`) around arbitrary code in Ruby corrupts mutexes and connection pools. Configure explicit network/query timeouts (`open_timeout`, `read_timeout`, PostgreSQL `statement_timeout`) inside `#perform` and keep `lease_ttl_sec` above your worst-case handler timeout.
6. **NO Protection Against Misconfigured Redis Eviction (`allkeys-lru` / `volatile-lru`):**
   - KBatch requires `maxmemory-policy noeviction` + AOF (`appendonly yes`). If Redis is configured to silently evict keys under memory pressure, batch bitmaps, uniqueness locks, or lease hashes can be evicted inconsistently. (`kbatch-control` actively checks `maxmemory-policy` and raises a critical health alert in `/kbatch` if it is not `noeviction`.)

---

## 13. Concurrency Deep Dive: Single Topic vs. Multiple Topics, Partitions & Worker Pools

Understanding how concurrency flows through KBatch lets you tune throughput from **100 jobs/sec to 100,000+ jobs/sec** without wasting pods or starving queues.

### Why KBatch Concurrency Is Decoupled from Kafka Partitions

In a conventional Kafka consumer worker (e.g., Racecar / Karafka), **1 Kafka partition can be consumed by at most 1 consumer thread in a group**. If a topic has `1` partition, `99` out of `100` worker pods sit completely idle! Worse, one slow 60-second job blocks every job behind it on that partition (head-of-line blocking) or triggers `max.poll.interval.ms` consumer rebalance storms.

**KBatch eliminates both bottlenecks:**
1. **Workers NEVER join a Kafka consumer group.** Only `kbatch-control` (`Feeder`) consumes Kafka topics sequentially in large batches (`PollBatchMax`, e.g. 200–500 records) and pushes them into bounded Redis ready lists (`kb:q:<rt>:<prio>:<queue>:ready`).
2. **All worker pods pull concurrently from Redis via `checkout_batch.lua`.** Each worker thread/goroutine leases only what it has free slots for (`idle_slots * prefetch`, capped at 32) under an individual per-job lease (`kb:leases`).
3. **Result:** Even if a topic has **1 single Kafka partition**, **50 Ruby/Go worker pods (hundreds of processes/threads)** execute jobs from that single partition simultaneously at 100% CPU—and one slow 10-minute job holds only 1 worker thread slot while every other slot keeps draining the queue at full speed!

---

### Scenario A: Workers with 1 Single Topic (e.g., `queue: :default` -> `kbatch.jobs.default`)

```text
[ kbatch.jobs.default (1 or P partitions) ]
              │
              ▼  (sequential batch fetch by kbatch-control Feeder)
[ Redis: kb:q:ruby:050:default:ready (bounded <= 5,000 jobs) ]
              │
   ┌──────────┼──────────┬──────────┐   (atomic checkout_batch.lua)
   ▼          ▼          ▼          ▼
 Pod 1      Pod 2      Pod 3     Pod N   (each running W processes × C threads)
```

- **Execution Concurrency:** Determined strictly by total worker slots across all pods:
  \[\text{Max Concurrent Jobs} = \text{Pods} \times W_{\text{processes}} \times C_{\text{threads}}\]
  Whether `kbatch.jobs.default` has `1` partition or `32` partitions, `10 pods × 4 processes × 5 threads = 200 jobs` run in parallel!
- **When does Kafka partition count `P` matter on 1 topic?**
  - `P` determines **Feeder ingestion parallelism** across `kbatch-control` pods, **not** worker execution parallelism.
  - **1 partition** easily sustains **~10,000–25,000 jobs/sec** of Feeder ingestion from Kafka into Redis.
  - Increase to **`6–16` partitions** when:
    1. A single topic sustains `> 20,000 jobs/sec` throughput so multiple `kbatch-control` pods split partition ingestion in parallel, or
    2. You want broker disk/network I/O spread evenly across a multi-broker Kafka cluster.
- **Priority Ordering Inside 1 Queue vs. Across Queues:**
  - Within the same `queue: :default`, if you enqueue jobs with `priority: 10` and `priority: 50`, KBatch creates separate Redis ready lists (`kb:q:ruby:010:default:ready` and `kb:q:ruby:050:default:ready`), and `checkout_batch.lua` always drains `010` before `050` **among jobs already inside the 5,000-job Redis window**.
  - **Important caveat with 1 topic:** If 5,000,000 low-priority jobs sit ahead of a new `priority: 10` job **on the same Kafka topic**, the `priority: 10` job sits at the tail of that Kafka topic until the Feeder reaches its offset! **That is exactly why you use multiple topics (multiple queues) when backlogs can grow deep.**

---

### Scenario B: Workers with Multiple Topics (Multiple Queues: `critical`, `orders`, `mailers`, `bulk`)

Every plain queue name maps 1:1 to its own dedicated Kafka topic (`kbatch.jobs.<queue>`) and its own independent bounded Redis ready window (`window_max`, default `5,000`):

```text
kbatch.jobs.critical ──► kb:q:ruby:005:critical:ready (<= 5,000) ──┐
kbatch.jobs.orders   ──► kb:q:ruby:020:orders:ready   (<= 5,000) ──┼──► checkout_batch.lua ──► Worker Pools
kbatch.jobs.bulk     ──► kb:q:ruby:090:bulk:ready     (<= 5,000) ──┘      (drains 005 -> 020 -> 090!)
```

1. **Zero Cross-Topic Kafka Head-of-Line Blocking:**
   - Suppose `kbatch.jobs.bulk` has a **50,000,000-job backlog** on Kafka disk. Its Redis ready window fills to `5,000`, and `kbatch-control` pauses **only** `kbatch.jobs.bulk`'s Kafka partitions!
   - Meanwhile, `kbatch.jobs.critical` and `kbatch.jobs.orders` remain 100% unpaused—a newly enqueued `critical` job lands in Redis in `<5ms` and is checked out ahead of `bulk` (`005 < 090`) on the very next worker poll!
2. **Two Ways to Deploy Workers Across Multiple Topics:**
   - **Shared Priority-Aware Fleet (`queues: []` — default):**
     ```bash
     bundle exec kbatch -w 4 -c 8
     ```
     Every worker checks out across all active Ruby queues in strict priority order (`000..999`, round-robining ties), while reserving a configurable budget for WFQ fair lanes. Simple, maximum hardware utilization.
   - **Dedicated Queue-Isolated Pools (`-q` / `config.queues`):**
     ```bash
     # Latency-SLO pool: ONLY runs critical & payments, never touches slow bulk jobs
     bundle exec kbatch -w 4 -c 5 -q critical,payments

     # Bulk throughput pool: isolated CPU/DB budget for heavy exports/imports
     bundle exec kbatch -w 8 -c 4 -q bulk,exports
     ```
     When `-q critical,payments` is passed, `checkout_batch.lua` restricts that pool strictly to those plain queues—guaranteeing a burst of slow 60-second `bulk` jobs can never occupy all worker threads needed by `critical`.

---

### Scenario C: Multi-Tenant Fair Topics (`kbatch.fair.time` & `kbatch.fair.throughput`)

When a worker specifies `fairness: :time` or `fairness: :throughput`, jobs route to the shared lane topic (`kbatch.fair.time` or `kbatch.fair.throughput`) keyed by `tenant_id`:
- **Per-Tenant Bounded Windows (`500` jobs/tenant):** `feeder_fair.lua` maintains `kb:fair:<lane>:ready:<rt>:<tenant>` capped at `500` items per tenant.
- **Per-Tenant Concurrency Cap (`max_in_flight`):** Even if you run 500 worker threads, setting `KBatch::Tenants.set_weight!("tenant_a", max_in_flight: 10)` guarantees at most `10` threads cluster-wide execute `tenant_a` simultaneously, leaving `490` threads free for other tenants.
- **Note on Hot Tenants & Partitions:** Producers key fair messages by `tenant_id`. If a single mega-tenant enqueues 5M jobs while 1,000 small tenants share the same Kafka partition, give `kbatch.fair.time` `12–32` partitions so small tenants hash onto unpaused partitions while the mega-tenant's partition pauses at its 500-job Redis cap.

---

### Ruby Worker Sizing Formulas (Processes × Threads × Pools)

Because MRI Ruby has a Global VM Lock (GVL) per OS process, `bundle exec kbatch` uses a **hybrid pre-forking + multi-threaded** architecture:
- **`-w` (`workers`, OS Processes):** Bypasses the GVL for CPU-bound JSON/crypto/serialization work. Preloads Rails before `GC.compact` + `Process.fork` for Copy-on-Write RAM sharing.
  - **Recommended:** `W = vCPUs` on dedicated worker pods (default `0` auto-detects `Etc.nprocessors`).
- **`-c` (`concurrency`, Threads per Process):** Overlaps network/SQL/HTTP I/O wait inside each forked process.
  - **CPU-heavy jobs:** `-c 2` to `-c 4`
  - **Typical Rails SQL + HTTP jobs:** `-c 5` to `-c 10`
  - **Pure external HTTP waiting jobs:** `-c 10` to `-c 20`
- **Database (`database.yml`) & Redis Pool Sizing (per OS process!):**
  Each forked Ruby child establishes its own `ActiveRecord` and `Redis` connection pool:
  ```yaml
  # config/database.yml — sized PER OS PROCESS (total DB conns per pod = W * pool)
  production:
    pool: <%= Integer(ENV.fetch("KBATCH_CONCURRENCY", 5)) + 2 %>
  ```
  *(Verify total DB connections across the fleet: `Pods × W × (C + 2) < Postgres max_connections` or route through PgBouncer.)*

---

## 14. Instrumentation & Observability: Prometheus, Grafana, New Relic, Datadog & OTel

KBatch ships with vendor-neutral W3C `traceparent` distributed tracing, built-in APM hooks, and cluster-wide Prometheus metrics.

---

### A. Connecting KBatch to Prometheus & Grafana

#### How It Works (Zero Worker-Scraping Required!)
Every Ruby and Go worker atomically increments cumulative per-queue and per-job-type counters in Redis (`kb:stats:total`) inside `ack_batch.lua`, and heartbeats its live slot usage to `kb:live:worker:*`. The Go `kbatch-control` pods read those aggregates and expose **the entire Go + Ruby cluster's metrics** on a single HTTP endpoint (`KBATCH_METRICS_ADDR=:9464` -> `/metrics` and `/healthz`). You never need to expose ports on ephemeral pre-forked Ruby worker processes!

#### 1. Start `kbatch-control` with Metrics Enabled
```bash
KBATCH_BROKERS=kafka-1:9092,kafka-2:9092 \
KBATCH_REDIS_URL=redis://redis-kbatch:6379/0 \
KBATCH_METRICS_ADDR=:9464 \
kbatch control
```

#### 2. Configure `prometheus.yml`
When running 2+ HA `kbatch-control` pods, scrape all of them and use `max by (...)` on cluster gauges/counters so HA replicas deduplicate cleanly:

```yaml
scrape_configs:
  - job_name: "kbatch-control"
    scrape_interval: 10s
    static_configs:
      - targets:
          - "kbatch-control-a.internal:9464"
          - "kbatch-control-b.internal:9464"
```

#### 3. Essential Grafana PromQL Queries & Alerts

| Panel / Metric | PromQL Query |
| :--- | :--- |
| **Cluster Job Throughput (Go + Ruby, by status)** | `sum by (status) (max by (queue, status) (rate(kbatch_cluster_jobs_total[1m])))` |
| **Throughput by Queue** | `sum by (queue) (max by (queue, status) (rate(kbatch_cluster_jobs_total{status="ok"}[1m])))` |
| **Average Handler Duration (ms) by Queue** | `max by (queue) (rate(kbatch_cluster_job_duration_ms_total[5m])) / clamp_min(max by (queue) (rate(kbatch_cluster_jobs_total{status="ok"}[5m])), 0.001)` |
| **Cluster Error Rate (%)** | `100 * sum(max by (queue, status) (rate(kbatch_cluster_jobs_total{status=~"retry\|dlt"}[5m]))) / clamp_min(sum(max by (queue, status) (rate(kbatch_cluster_jobs_total{status=~"ok\|retry\|dlt"}[5m]))), 0.001)` |
| **Worker Slot Saturation (by runtime `go` / `ruby`)** | `max by (runtime) (kbatch_pipeline_worker_busy_slots) / clamp_min(max by (runtime) (kbatch_pipeline_worker_total_slots), 1)` |
| **Kafka Backlog (Execution Queues)** | `sum(max by (topic, partition) (kbatch_kafka_partition_lag))` |
| **Delayed & Retry Jobs (Near-Horizon + Kafka Tiers)** | `max(kbatch_pipeline_scheduled) + max(kbatch_pipeline_scheduled_tiered) + max(kbatch_pipeline_retries_tiered)` |
| **Redis 80% Memory Circuit Breaker Active** | `max(kbatch_redis_backpressure_active) == 1` |
| **Orphaned Worker Leases Reclaimed / sec** | `sum(rate(kbatch_leases_reclaimed_total[5m]))` |

A ready-to-import Grafana dashboard (`kbatch-demo/monitoring/grafana/dashboards/kbatch.json`) and Prometheus alert ruleset (`kbatch-demo/monitoring/prometheus/alerts.yml`) ship in the companion `kbatch-demo` repository.

---

### B. Connecting KBatch to New Relic

KBatch integrates natively with **New Relic APM, Distributed Tracing, Errors Inbox, and Custom Metrics** across both Ruby and Go.

#### 1. Built-in Zero-Config Ruby APM & Distributed Tracing
As soon as `gem "newrelic_rpm"` is in your `Gemfile`, `KBatch::Telemetry` automatically:
1. **Producer Side (`Rails Web -> Kafka`):** Injects the active New Relic web transaction's W3C `traceparent` header into the KBatch job envelope (`env["tp"]`) via `NewRelic::Agent::DistributedTracing.insert_distributed_trace_headers`.
2. **Worker Side (`Redis -> Ruby Worker`):** Wraps every `#perform` execution inside:
   - `NewRelic::Agent::Tracer.in_transaction(name: "OtherTransaction/KBatch/<JobType>", category: :task)` (shows up under **Non-web / Background Transactions** in New Relic APM!).
   - `NewRelic::Agent::DistributedTracing.accept_distributed_trace_headers({ "traceparent" => tp }, "Kafka")` so a single trace waterfall connects your Rails controller -> Kafka -> Go Control Plane -> Ruby/Go Worker -> SQL/HTTP calls!
   - Attaches custom attributes (`kbatch.job_id`, `kbatch.job_type`, `kbatch.queue`, `kbatch.tenant_id`, `kbatch.batch_id`, `kbatch.attempt`) for NRQL filtering.
   - Reports unhandled job exceptions via `NewRelic::Agent.notice_error` (while ignoring expected `KBatch::OverLimitError` rate-limit reschedules so your error rate stays clean!).

#### 2. Ensuring Pre-Forked Ruby Workers Report to New Relic (`config/initializers/kbatch_newrelic.rb`)
Because `bundle exec kbatch` preloads Rails and forks child OS processes, ensure the New Relic Ruby agent starts its harvest thread in worker processes and reconnects cleanly across forks:

```ruby
# Environment variables on your kbatch worker deployment:
#   NEW_RELIC_LICENSE_KEY=<your_key>
#   NEW_RELIC_APP_NAME="my-app-kbatch-workers"
#   NEW_RELIC_AGENT_ENABLED=true

if defined?(NewRelic::Agent)
  KBatch.configure do |c|
    # Record end-to-end queue wait latency & custom New Relic metrics on every job:
    c.server_middleware.add(lambda do |_worker, env, &block|
      if env["enq_at"].to_i.positive? && env["att"].to_i.zero?
        queue_wait_ms = [(Time.now.to_f * 1000).to_i - env["enq_at"].to_i, 0].max
        ::NewRelic::Agent.record_metric("Custom/KBatch/QueueWaitMs/#{env['q']}", queue_wait_ms / 1000.0)
        ::NewRelic::Agent.add_custom_attributes("kbatch.queue_wait_ms" => queue_wait_ms)
      end
      block.call
    end)
  end
end
```

If you run multi-process `bundle exec kbatch -w 4` and `newrelic_rpm` was started before fork in `config/environment.rb`, add `NewRelic::Agent.after_fork(force_reconnect: true)` in a lazy boot hook or run New Relic's auto-resuming harvest thread (`newrelic_rpm >= 9.x` detects PID changes automatically on transaction start!).

#### 3. Forwarding Cluster-Wide Backlog & Queue Depth to New Relic (NRQL Dashboards)
Run a lightweight 15-second sampler (e.g., in one process or a 1-minute KBatch Cron job!) to push `KBatch.stats` into New Relic Custom Events:

```ruby
class Observability::NewRelicStatsWorker
  include KBatch::Worker
  kbatch_options queue: :ops, retries: 0, uniq: :while_executing

  def perform(_args)
    return unless defined?(NewRelic::Agent)

    s = KBatch.stats
    ::NewRelic::Agent.record_custom_event("KBatchClusterSample", {
      enqueued:       s.enqueued,
      ready_size:     s.ready_size,
      kafka_backlog:  s.kafka_backlog,
      running_size:   s.running_size,
      scheduled_size: s.scheduled_size,
      retry_size:     s.retry_size,
      dead_size:      s.dead_size,
      jobs_left:      s.jobs_left,
      busy_slots:     s.busy_slots,
      total_slots:    s.total_concurrency
    })

    s.queues.each do |queue_name, depth|
      ::NewRelic::Agent.record_metric("Custom/KBatch/QueueDepth/#{queue_name}", depth)
    end
  end
end

# Register once: KBatch.upsert_cron(name: "nr_cluster_stats", cron: "@every_minute", job_type: "Observability::NewRelicStatsWorker")
```

#### 4. Connecting `kbatch-control` & Go Workers to New Relic
`kbatch-go` includes a built-in OTLP/HTTP exporter that auto-configures itself when `NEW_RELIC_LICENSE_KEY` is set—zero extra collectors required:

```bash
export NEW_RELIC_LICENSE_KEY="<your_ingest_license_key>"
export KBATCH_SERVICE_NAME="kbatch-control"
export NEW_RELIC_ENVIRONMENT="production"
# (For EU accounts, also set OTEL_EXPORTER_OTLP_ENDPOINT="https://otlp.eu01.nr-data.net")
```
For metrics in New Relic, point New Relic's Prometheus OpenMetrics integration (or Prometheus `remote_write` -> `https://metric-api.newrelic.com/prometheus/v1/write?prometheus_server=kbatch`) at `kbatch-control:9464/metrics`.

---

### C. Connecting to Datadog, OpenTelemetry & `ActiveSupport::Notifications`

- **Datadog (`ddtrace` + DogStatsD):**
  Set `DD_AGENT_HOST=127.0.0.1` (or `KBATCH_DOGSTATSD_ADDR=127.0.0.1:8125`). Both Go and Ruby stream counters (`kbatch.jobs.enqueued`, `kbatch.jobs.processed`, `kbatch.uniq.deduped`), distributions (`kbatch.jobs.duration_ms`), and `Datadog::Tracing.trace("kbatch.perform", ...)` spans automatically.
- **OpenTelemetry Ruby:**
  If `OpenTelemetry.tracer_provider` is initialized, KBatch automatically links parent spans on enqueue and emits `CONSUMER` spans (`kbatch.perform.<JobType>`) on execution.
- **`ActiveSupport::Notifications`:**
  ```ruby
  ActiveSupport::Notifications.subscribe("perform.kbatch") do |_name, start, finish, _id, payload|
    Rails.logger.info("[KBatch] #{payload[:job_type]} jid=#{payload[:job_id]} dur=#{((finish - start) * 1000).round(1)}ms")
  end
  ```

---

## 15. Programmatic Ruby API (`Sidekiq::API` Style) & Web Console

Every inspection helper executes in `<1ms` using $O(1)$ Redis hashes and pre-aggregated Kafka lag snapshots—even when 100M jobs sit on Kafka disk:

```ruby
# Cluster summary
s = KBatch.stats
s.to_h # => { processed:, failed:, retried:, dead_lettered:, enqueued:, ready_size:, kafka_backlog:, running_size:, scheduled_size:, retry_size:, dead_size:, jobs_left:, workers_size:, busy_slots:, total_concurrency:, queues:, batches: }

# Queue inspection & live controls
q = KBatch.queue("orders")
q.counts                                        # => { size:, ready:, kafka_backlog:, running:, scheduled:, retries:, jobs_left:, paused: }
q.peek(limit: 20)                               # inspect buffered envelopes (encrypted args auto-redacted!)
q.configure!(window_max: 3000, timeout_ms: 90_000)
q.pause!(by: "incident-42")
q.unpause!
q.purge!(wait: true, by: "incident-42")         # safely drains ready window -> DLT (settles batches & uniq!)

# Near-horizon scheduled, retry & dead-letter sets
KBatch.scheduled.page(limit: 25).each { |entry| entry.run_now! if entry.queue == "orders" }
KBatch.scheduled.page(limit: 10).first&.cancel!(wait: true)
KBatch.dead.page(limit: 50).each { |d| d.replay!(wait: true) if d.error_class == "Net::ReadTimeout" }
KBatch.dead.clear!(by: "cleanup")

# Live processes, active leases & operator audit trail
KBatch.processes.workers                        # Go + Ruby worker pods, PIDs, busy/total slots, quiet state
KBatch.work.by_queue                            # active leased job counts per queue
KBatch.audit_log(50)                            # recent UI & API mutations with actor + timestamp
```

---

## 16. Signals, Rolling Restarts & Production Checklist

### Zero-Dropped-Job Rolling Restarts
Run the multi-core pre-forking supervisor via:

```bash
bundle exec kbatch -r ./config/environment.rb -w 4 -c 6
```

`KBatch::Supervisor` and `KBatch::Worker::Engine` handle standard Unix signals (forwarding from master to all forked children):
- **`SIGTSTP` or `SIGUSR1` (Quiet):** Immediately stops checking out new jobs from Redis while in-flight jobs keep running and renewing their leases (`quiet: true` appears in `KBatch.processes` and the Web Console).
- **`SIGUSR2` (Resume):** Exits quiet mode and resumes fetching jobs.
- **`SIGTERM` or `SIGINT` (Graceful Drain):** Stops fetching, waits up to `drain_timeout_sec` (`"unlimited"` waits until all in-flight jobs finish while background lease renewal & ACK flushing remain active!), flushes final ACKs synchronously, deletes worker heartbeat, and exits `0`.

**Kubernetes `preStop` + `terminationGracePeriodSeconds` recommendation:**
```yaml
terminationGracePeriodSeconds: 300
lifecycle:
  preStop:
    exec:
      command: ["/bin/sh", "-c", "kill -TSTP 1 && sleep 5"]
```

### Production Readiness Checklist
1. **Dedicated Redis 7+ Instance:** Configure `maxmemory <bytes>`, `maxmemory-policy noeviction`, and `appendonly yes` (`appendfsync everysec`). Never share KBatch's coordinator Redis with an `allkeys-lru` Rails cache!
2. **At Least 2 `kbatch-control` Pods:** Run 2+ `kbatch control` pods for high availability (Kafka consumer groups automatically partition Feeder & TierConsumer work; Redis leader locks protect singleton Cron & Reconciler loops).
3. **Kafka Topic Durability:** Set `replication.factor >= 3`, `min.insync.replicas >= 2`, and retention `>= 14d` on `kbatch.jobs.*` / `kbatch.retry.*` (`>= 30d` on `kbatch.sched.*` and `kbatch.dead_letter`; `cleanup.policy=compact` on `kbatch.config` — `kbatch-control` provisions these defaults automatically).
4. **Idempotent `#perform` Methods:** Ensure handlers tolerate rare at-least-once redeliveries safely.
5. **Alerting:** Enable Prometheus/New Relic alerts on `KBatchControlPlaneDown`, `KBatchNoWorkers`, `KBatchRedisMemoryBackpressure`, `KBatchOutboxStuck`, and `KBatchDeadLetters`.

---

## Running Tests

```bash
# Fast unit + wire-parity specs (no external services needed):
bundle exec rspec

# Full suite including real-Redis Lua state machine, rate limiter, batch compaction & worker engine specs
# (point KBATCH_TEST_REDIS_URL at an isolated throwaway DB — it calls FLUSHDB!):
KBATCH_TEST_REDIS_URL=redis://127.0.0.1:16379/15 bundle exec rspec
```

### CI & Coverage

GitHub Actions (`.github/workflows/ci.yml`) runs the full suite on Ruby 3.2 and 3.3 against a real Redis 7 service on every push and pull request, so the Lua state machines, rate limiters, batch compaction and worker engine are exercised for real. Line coverage (SimpleCov) is shown in the job summary, uploaded as an HTML artifact, and written to `.github/badges/coverage.svg` (the badge above) on every push to the default branch.

```bash
COVERAGE=1 KBATCH_TEST_REDIS_URL=redis://127.0.0.1:16379/15 bundle exec rspec
open coverage/index.html
```
