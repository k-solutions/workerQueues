# frozen_string_literal: true

require "sidekiq"
require "sidekiq/fetch"
require "sidekiq/component"
require "digest"
require "json"

STDOUT.sync = true

redis_url = ENV.fetch("REDIS_URL", "redis://valkey:6379/0")

RUBY_HANDLED_CLASSES = %w[
  ActionMailerDeliveryWorker
  ActiveStorageAnalyzeWorker
  WebhookNotificationWorker
].freeze

# Lua script allowing Ruby Sidekiq to coexist on shared queues (queue:critical,
# queue:default, queue:low) without popping Haskell-handled workerQueues jobs.
#
# KEYS       = queue keys in priority order
# ARGV[1]    = max jobs to claim in this call
# ARGV[2]    = max entries to scan per queue (bounds Valkey CPU per call)
# ARGV[3..N] = Ruby-handled class names
# Returns a flat array: { qkey1, raw1, qkey2, raw2, ... }
RUBY_CLAIM_BATCH_LUA = <<~LUA
  local max_claim = tonumber(ARGV[1])
  local max_scan  = tonumber(ARGV[2])
  local allowed = {}
  for i = 3, #ARGV do allowed[ARGV[i]] = true end

  local out, claimed = {}, 0
  for q = 1, #KEYS do
    if claimed >= max_claim then break end
    local qkey = KEYS[q]
    -- `kept` = number of scanned, NON-removed entries from the tail. Removed
    -- entries shift later items toward the tail, so only kept ones advance the window.
    local kept, scanned = 0, 0
    while scanned < max_scan and claimed < max_claim do
      local items = redis.call('LRANGE', qkey, -(kept + 256), -(kept + 1))
      local n = #items
      if n == 0 then break end
      for i = n, 1, -1 do
        local raw = items[i]
        scanned = scanned + 1
        local take = false
        local ok, job = pcall(cjson.decode, raw)
        if ok and type(job) == 'table' then
          local cls = job['wrapped'] or job['class']
          take = (type(cls) == 'string') and allowed[cls] == true
        end
        if take then
          redis.call('LREM', qkey, -1, raw)
          out[#out + 1] = qkey
          out[#out + 1] = raw
          claimed = claimed + 1
          if claimed >= max_claim then break end
        else
          kept = kept + 1
        end
        if scanned >= max_scan then break end
      end
      if n < 256 then break end
    end
  end
  return out
LUA

class CapabilityAwareRubyFetcher
  include Sidekiq::Component

  UnitOfWork = Struct.new(:queue, :job, :config) do
    def acknowledge
      # No-op, same as Sidekiq::BasicFetch
    end

    def queue_name
      queue.delete_prefix("queue:")
    end

    def requeue
      config.redis { |conn| conn.call("RPUSH", queue, job) }
    end
  end

  CLAIM_BATCH   = Integer(ENV.fetch("RUBY_FETCH_BATCH", "32"))
  MAX_SCAN      = Integer(ENV.fetch("RUBY_FETCH_MAX_SCAN", "4096"))
  IDLE_MIN_SEC  = 0.02
  IDLE_MAX_SEC  = 0.5 # keep < Sidekiq's 2s TIMEOUT so shutdown stays responsive
  SCRIPT_SHA    = Digest::SHA1.hexdigest(RUBY_CLAIM_BATCH_LUA)

  def initialize(cap)
    raise ArgumentError, "missing queue list" unless cap.queues

    @config = cap
    @strict = cap.mode == :strict
    @queues = cap.queues.map { |q| "queue:#{q}" }
    @queues.uniq! if @strict
    @buffer = Thread::Queue.new
    @refill_lock = Mutex.new
    @idle_sleep = IDLE_MIN_SEC
  end

  def retrieve_work
    uow = pop_buffered
    return uow if uow

    @refill_lock.synchronize do
      # Another thread may have refilled while we waited for the lock.
      uow = pop_buffered
      return uow if uow

      claimed = claim_batch
      if claimed.empty?
        sleep(@idle_sleep)
        @idle_sleep = [@idle_sleep * 2, IDLE_MAX_SEC].min
        return nil
      end
      @idle_sleep = IDLE_MIN_SEC
      first, *rest = claimed
      rest.each { |u| @buffer << u }
      first
    end
  end

  # Called on shutdown with jobs still running; also return anything claimed but not started.
  def bulk_requeue(inprogress)
    leftovers = []
    while (u = pop_buffered)
      leftovers << u
    end
    all = inprogress + leftovers
    return if all.empty?

    redis do |conn|
      conn.pipelined do |p|
        all.group_by(&:queue).each { |q, uows| p.call("RPUSH", q, *uows.map(&:job)) }
      end
    end
    logger.info("Pushed #{all.size} jobs back to Redis")
  rescue => ex
    logger.warn("Failed to requeue #{all&.size} jobs: #{ex.message}")
  end

  private

  def pop_buffered
    @buffer.pop(true)
  rescue ThreadError
    nil
  end

  def queues_cmd
    return @queues if @strict

    q = @queues.shuffle
    q.uniq!
    q
  end

  def claim_batch
    qs = queues_cmd
    args = [CLAIM_BATCH, MAX_SCAN, *RUBY_HANDLED_CLASSES]
    res = redis do |conn|
      conn.call("EVALSHA", SCRIPT_SHA, qs.size, *qs, *args)
    rescue RedisClient::CommandError => e
      raise unless e.message.start_with?("NOSCRIPT")

      conn.call("EVAL", RUBY_CLAIM_BATCH_LUA, qs.size, *qs, *args)
    end
    return [] unless res.is_a?(Array)

    res.each_slice(2).map { |q, job| UnitOfWork.new(q, job, @config) }
  end
end

# ------------------------------------------------------------------------------
# Real Ruby Sidekiq Job Handlers (3 Classes)
# ------------------------------------------------------------------------------

class ActionMailerDeliveryWorker
  include Sidekiq::Job
  sidekiq_options queue: :default, retry: 10

  def perform(mailer_class, mail_method, delivery_mode, recipient_id)
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCR", "stat:processed:ruby")
        p.call("INCR", "stat:ruby:ActionMailerDeliveryWorker")
      end
    end
  end
end

class ActiveStorageAnalyzeWorker
  include Sidekiq::Job
  sidekiq_options queue: :low, retry: 5

  def perform(blob_key, content_type, byte_size)
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCR", "stat:processed:ruby")
        p.call("INCR", "stat:ruby:ActiveStorageAnalyzeWorker")
      end
    end
  end
end

class WebhookNotificationWorker
  include Sidekiq::Job
  sidekiq_options queue: :default, retry: 8

  def perform(event_name, endpoint_url, event_id)
    Sidekiq.redis do |conn|
      conn.pipelined do |p|
        p.call("INCR", "stat:processed:ruby")
        p.call("INCR", "stat:ruby:WebhookNotificationWorker")
      end
    end
  end
end

Sidekiq.configure_server do |config|
  config.redis = { url: redis_url, size: Integer(ENV.fetch("SIDEKIQ_CONCURRENCY", "25")) + 5 }
  config.logger.level = Logger::WARN
  # Sidekiq 7.x: Capsule#fetcher is built from config[:fetch_class].new(capsule)
  config[:fetch_class] = CapabilityAwareRubyFetcher
end

Sidekiq.configure_client do |config|
  config.redis = { url: redis_url, size: 8 }
end

puts "================================================================================"
puts "  [Ruby Sidekiq Server] Initialized for classes: #{RUBY_HANDLED_CLASSES.join(', ')}"
puts "  Leaving Haskell workerQueues tasks untouched on shared queues!"
puts "================================================================================"
