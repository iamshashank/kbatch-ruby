# frozen_string_literal: true

require "digest"

module KBatch
  # Redis Lua state machines shared with kbatch-go.
  #
  # lib/kbatch/lua/*.lua are byte-identical copies of kbatch-go/scripts/lua (enforced by
  # kbatch-go's TestLuaParityWithRuby; refresh with `make sync-lua` in kbatch-go).
  module LuaScripts
    DIR = File.expand_path("lua", __dir__)

    FILES = {
      create_batch: "create_batch",
      add_jobs: "add_jobs",
      seal_batch: "seal_batch",
      cancel_batch: "cancel_batch",
      delete_batch: "delete_batch",
      mutate_config: "mutate_config",
      spill_outbox: "spill_outbox",
      checkout: "checkout_batch",
      renew: "renew_leases",
      ack: "ack_batch",
      acquire_uniq: "acquire_uniq",
      release_uniq: "release_uniq",
      rate_limit: "rate_limit"
    }.freeze

    SCRIPTS = FILES.transform_values { |f| File.read(File.join(DIR, "#{f}.lua")).freeze }.freeze
    SHAS = SCRIPTS.transform_values { |src| Digest::SHA1.hexdigest(src) }.freeze

    module_function

    def eval_script(redis_conn, name, keys:, argv:)
      redis_conn.evalsha(SHAS.fetch(name), keys: keys, argv: argv)
    rescue Redis::CommandError => e
      raise unless e.message.include?("NOSCRIPT")

      redis_conn.eval(SCRIPTS.fetch(name), keys: keys, argv: argv)
    end
  end
end
