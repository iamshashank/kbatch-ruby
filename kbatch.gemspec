require_relative "lib/kbatch/version"

Gem::Specification.new do |spec|
  spec.name          = "kbatch"
  spec.version       = KBatch::VERSION
  spec.authors       = ["Shashank Yadav"]
  spec.email         = ["shashank.yadav@partech.com"]
  spec.summary       = "High-throughput Kafka + Redis job & batch system with multi-tenant WFQ and Go interoperability"
  spec.description   = <<~DESC
    KBatch v2 combines Apache Kafka sequential disk durability with a bounded Redis
    dispatch window, 3-bit-per-job Sidekiq-Enterprise-style batches, two-lane multi-tenant
    Weighted Fair Queuing (WFQ), pre-forked GVL-free Ruby multi-core execution, full
    New Relic / Datadog / OpenTelemetry / Prometheus observability, and seamless Go <-> Ruby
    job interchange without MySQL or static YAML manifests.
  DESC
  spec.homepage      = "https://github.com/partech/kbatch-ruby"
  spec.license       = "MIT"
  spec.required_ruby_version = ">= 3.0.0"

  spec.files         = Dir["lib/**/*", "exe/*", "*.gemspec", "README.md", "LICENSE"]
  spec.bindir        = "exe"
  spec.executables   = ["kbatch"]
  spec.require_paths = ["lib"]

  spec.add_dependency "connection_pool", ">= 2.2"
  spec.add_dependency "oj",              ">= 3.0"
  spec.add_dependency "rack",            ">= 2.2"
  spec.add_dependency "redis",           ">= 4.0"
  spec.add_dependency "waterdrop",       ">= 2.4"

  spec.add_development_dependency "rspec", "~> 3.0"
  spec.add_development_dependency "rack-test", ">= 2.0"
end
