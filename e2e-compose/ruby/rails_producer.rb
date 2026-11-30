# frozen_string_literal: true

require "sidekiq"
require "securerandom"
require "json"

STDOUT.sync = true

redis_url     = ENV.fetch("REDIS_URL", "redis://valkey:6379/0")
producer_id   = ENV.fetch("PRODUCER_ID", "rails-producer-1")
total_batches = ENV.fetch("TOTAL_BATCHES", "250").to_i
batch_size    = ENV.fetch("BATCH_SIZE", "40").to_i
batch_pause   = ENV.fetch("BATCH_PAUSE_SEC", "0.015").to_f

Sidekiq.configure_client do |config|
  config.redis = { url: redis_url, size: 8 }
end

puts "================================================================================"
puts "  [Rails Producer: #{producer_id}] Connected to #{redis_url}"
puts "  Submitting #{total_batches} batches x #{batch_size} random tasks (#{total_batches * batch_size} total)"
puts "================================================================================"

CURRENCIES = %w[EUR USD GBP JPY CHF].freeze
REGIONS    = %w[eu-west eu-central us-east ap-south].freeze
WEBHOOKS   = %w[invoice.paid order.fulfilled payout.settled].freeze

haskell_enqueued = 0
ruby_enqueued    = 0
start_time       = Process.clock_gettime(Process::CLOCK_MONOTONIC)

total_batches.times do |b|
  # Weighted pick: Haskell kinds 0..2 get 2/9 each, Ruby kinds 3..5 get 1/9 each
  # => Haskell jobs are enqueued 2x as often as Ruby jobs (66.7% vs 33.3%).
  roll      = rand(9)
  task_kind = roll < 6 ? roll / 2 : roll - 3

  case task_kind
  when 0
    # Haskell Task #1: InvoiceSettlementWorker (critical)
    args_list = Array.new(batch_size) do |i|
      [{
        "invoice_id"   => (b * 1000) + i + 1,
        "amount_cents" => 12_500,
        "currency"     => CURRENCIES[b % CURRENCIES.size]
      }]
    end
    Sidekiq::Client.push_bulk(
      "class" => "InvoiceSettlementWorker",
      "queue" => "critical",
      "retry" => 25,
      "args"  => args_list
    )
    haskell_enqueued += batch_size
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCRBY", "stat:enqueued:haskell", batch_size)
        p.call("INCRBY", "stat:enqueued:InvoiceSettlementWorker", batch_size)
        p.call("INCRBY", "stat:enqueued:producer:#{producer_id}", batch_size)
      end
    end

  when 1
    # Haskell Task #2: FraudRiskScoringWorker (critical)
    args_list = Array.new(batch_size) do |i|
      [{
        "transaction_id" => (b * 10_000) + i + 1,
        "account_id"     => 42_000 + (i % 50),
        "risk_bps"       => 150
      }]
    end
    Sidekiq::Client.push_bulk(
      "class" => "FraudRiskScoringWorker",
      "queue" => "critical",
      "retry" => 15,
      "args"  => args_list
    )
    haskell_enqueued += batch_size
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCRBY", "stat:enqueued:haskell", batch_size)
        p.call("INCRBY", "stat:enqueued:FraudRiskScoringWorker", batch_size)
        p.call("INCRBY", "stat:enqueued:producer:#{producer_id}", batch_size)
      end
    end

  when 2
    # Haskell Task #3: LedgerBatchRollupWorker (default)
    args_list = Array.new(batch_size) do |i|
      [{
        "ledger_id"     => (b * 500) + i + 1,
        "entries_count" => 250,
        "region"        => REGIONS[b % REGIONS.size]
      }]
    end
    Sidekiq::Client.push_bulk(
      "class" => "LedgerBatchRollupWorker",
      "queue" => "default",
      "retry" => 20,
      "args"  => args_list
    )
    haskell_enqueued += batch_size
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCRBY", "stat:enqueued:haskell", batch_size)
        p.call("INCRBY", "stat:enqueued:LedgerBatchRollupWorker", batch_size)
        p.call("INCRBY", "stat:enqueued:producer:#{producer_id}", batch_size)
      end
    end

  when 3
    # Ruby Sidekiq Task #1: ActionMailerDeliveryWorker (default)
    args_list = Array.new(batch_size) do |i|
      ["UserMailer", "payment_receipt", "deliver_now", (b * 1000) + i]
    end
    Sidekiq::Client.push_bulk(
      "class" => "ActionMailerDeliveryWorker",
      "queue" => "default",
      "retry" => 10,
      "args"  => args_list
    )
    ruby_enqueued += batch_size
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCRBY", "stat:enqueued:ruby", batch_size)
        p.call("INCRBY", "stat:enqueued:ActionMailerDeliveryWorker", batch_size)
        p.call("INCRBY", "stat:enqueued:producer:#{producer_id}", batch_size)
      end
    end

  when 4
    # Ruby Sidekiq Task #2: ActiveStorageAnalyzeWorker (low)
    args_list = Array.new(batch_size) do |i|
      ["blob_key_#{b}_#{i}", "image/png", 262_144]
    end
    Sidekiq::Client.push_bulk(
      "class" => "ActiveStorageAnalyzeWorker",
      "queue" => "low",
      "retry" => 5,
      "args"  => args_list
    )
    ruby_enqueued += batch_size
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCRBY", "stat:enqueued:ruby", batch_size)
        p.call("INCRBY", "stat:enqueued:ActiveStorageAnalyzeWorker", batch_size)
        p.call("INCRBY", "stat:enqueued:producer:#{producer_id}", batch_size)
      end
    end

  else
    # Ruby Sidekiq Task #3: WebhookNotificationWorker (default)
    args_list = Array.new(batch_size) do |i|
      [WEBHOOKS[i % WEBHOOKS.size], "https://hooks.example.internal/v1/events", (b * 1000) + i]
    end
    Sidekiq::Client.push_bulk(
      "class" => "WebhookNotificationWorker",
      "queue" => "default",
      "retry" => 8,
      "args"  => args_list
    )
    ruby_enqueued += batch_size
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCRBY", "stat:enqueued:ruby", batch_size)
        p.call("INCRBY", "stat:enqueued:WebhookNotificationWorker", batch_size)
        p.call("INCRBY", "stat:enqueued:producer:#{producer_id}", batch_size)
      end
    end
  end

  if ((b + 1) % 50).zero?
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - start_time
    total   = haskell_enqueued + ruby_enqueued
    rate    = total / [elapsed, 0.001].max
    puts format(
      "[%s] Progress: %d/%d batches | Enqueued=%d (Haskell=%d, Ruby=%d) | Rate=%.0f jobs/sec",
      producer_id, b + 1, total_batches, total, haskell_enqueued, ruby_enqueued, rate
    )
  end

  sleep(batch_pause) if batch_pause.positive?
end

elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - start_time
total   = haskell_enqueued + ruby_enqueued
puts format(
  "[%s] DONE: Enqueued %d total tasks (Haskell=%d, Ruby=%d) in %.2fs (%.0f tasks/sec)",
  producer_id, total, haskell_enqueued, ruby_enqueued, elapsed, total / [elapsed, 0.001].max
)
