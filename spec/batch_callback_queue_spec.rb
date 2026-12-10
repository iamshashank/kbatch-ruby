# frozen_string_literal: true

require "spec_helper"

RSpec.describe "KBatch::Batch callback queue routing" do
  let(:watcher) { instance_double(KBatch::RuntimeWatcher, refresh_if_stale!: nil, handler: nil) }
  let(:client)  { instance_double(KBatch::Client, watcher: watcher) }

  it "uses explicit queue override on the callback spec when provided" do
    raw = KBatch::Batch.build_callback_json(
      "b_1", "complete",
      { job_type: "Billing::AuditWorker", queue: "callbacks_high", args: { org_id: 7 } },
      client
    )
    env = Oj.load(raw, mode: :compat)
    expect(env["q"]).to eq("callbacks_high")
    expect(env["args"]["batch_id"]).to eq("b_1")
    expect(env["args"]["event"]).to eq("complete")
  end

  it "defaults to KBatch::Keys::CALLBACKS_QUEUE when handler is unregistered and no queue is passed" do
    raw = KBatch::Batch.build_callback_json(
      "b_2", "success",
      { job_type: "Unregistered::CallbackWorker" },
      client
    )
    env = Oj.load(raw, mode: :compat)
    expect(env["q"]).to eq(KBatch::Keys::CALLBACKS_QUEUE)
  end

  it "falls back to the registered handler queue when no per-batch queue override is passed" do
    allow(watcher).to receive(:handler).with("Billing::RegisteredCB").and_return(
      { "runtime" => "ruby", "queue" => "callbacks" }
    )
    raw = KBatch::Batch.build_callback_json(
      "b_3", "complete",
      { job_type: "Billing::RegisteredCB" },
      client
    )
    env = Oj.load(raw, mode: :compat)
    expect(env["q"]).to eq("callbacks")
  end
end
