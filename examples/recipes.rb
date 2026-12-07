# frozen_string_literal: true

# Cookbook for the KBatch producer API. Every README example lives here (syntax-checked in CI via
# `ruby -c examples/recipes.rb`). Run one recipe from a Rails console / runner:
#
#   bundle exec ruby -Ilib -e 'require "kbatch"; load "examples/recipes.rb"; Recipes.enqueue_one_by_one'

require "kbatch"

# --- Workers used by the recipes ------------------------------------------------------------

class Orders::SyncWorker
  include KBatch::Worker
  kbatch_options queue: :orders, priority: 20, retries: 5, timeout: 180

  def perform(args)
    OrderSyncService.call(order_id: args.fetch("order_id"), tenant_id: tenant_id, attempt: attempt)
  end
end

# Batch callback: receives "batch_id" and "event" ("success" | "complete" | "death") merged into args.
class Billing::SendReceiptWorker
  include KBatch::Worker
  kbatch_options queue: :billing

  def perform(args)
    Receipts.deliver(org_id: args.fetch("org_id"), batch_id: args.fetch("batch_id"), event: args.fetch("event"))
  end
end

class Billing::ReconcileWorker
  include KBatch::Worker
  kbatch_options queue: :billing, retries: 3

  def perform(args)
    Ledger.reconcile(mode: args.fetch("mode", "incremental"))
  end
end

module Recipes
  module_function

  # 1. One-by-one enqueue: immediate, delayed, scheduled, expiring, unique, encrypted.
  def enqueue_one_by_one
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
  end

  # 2. Bulk enqueue: one Redis pipeline for uniqueness + 500-record async Kafka batches.
  def bulk_enqueue
    Order.where(synced: false).in_batches(of: 5_000) do |rel|
      items = rel.pluck(:id, :tenant_id).map do |id, tenant|
        { job_type: "Orders::SyncWorker", args: { order_id: id }, tenant_id: tenant.to_s, uniq: true }
      end
      results = KBatch.enqueue_many(items) # same order as `items`
      deduped = results.count { |r| r[:deduped] }
      puts "enqueued=#{results.size - deduped} deduped=#{deduped}"
    end
  end

  # 3. Batch with callbacks: push many jobs, seal, watch progress, cancel.
  def batch_workflow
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
  end

  # 4. Recurring cron schedules (cluster-singleton, fired by kbatch-control; no SQL tables).
  def cron_schedules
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
  end

  # 5. Cross-runtime: a single batch spans Ruby and Go; callbacks run in either language.
  def cross_runtime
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
  end
end
