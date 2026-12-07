# frozen_string_literal: true

# Coverage is opt-in (COVERAGE=1) so a plain `bundle exec rspec` stays fast.
# CI runs it and publishes the percentage badge from coverage/.last_run.json.
if ENV["COVERAGE"]
  require "simplecov"
  SimpleCov.start do
    root File.expand_path("..", __dir__)
    add_filter "/spec/"
    add_filter "/lib/kbatch/web/public/"
    track_files "lib/**/*.rb"
    enable_coverage :line
  end
end
