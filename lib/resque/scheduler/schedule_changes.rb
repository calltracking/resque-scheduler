# frozen_string_literal: true

module Resque
  module Scheduler
    # Only the lock owner consumes the legacy set. Publish each pop in the same
    # transaction so even a crash before applying it leaves a replayable change.
    class ScheduleChanges
      HISTORY = 10_000
      BATCH = 128
      READ = <<~LUA.freeze
        local owner = redis.call('GET', KEYS[1])
        local limit = tonumber(ARGV[3])
        if owner and owner == ARGV[1] then
          if redis.call('GET', KEYS[2]) ~= owner then redis.call('SET', KEYS[2], owner) end
          for i = 1, limit do
            local name = redis.call('SPOP', KEYS[3])
            if not name then break end
            if redis.call('HEXISTS', KEYS[6], name) == 0 then
              redis.call('HDEL', KEYS[7], name)
            end
            redis.call('LPUSH', KEYS[4], name)
            redis.call('INCR', KEYS[5])
          end
          if redis.call('LLEN', KEYS[4]) > tonumber(ARGV[4]) then
            redis.call('LTRIM', KEYS[4], 0, tonumber(ARGV[4]) - 1)
          end
        end
        local head = tonumber(redis.call('GET', KEYS[5]) or '0')
        local count = head - tonumber(ARGV[2])
        local entries = {}
        if count > 0 then entries = redis.call('LRANGE', KEYS[4], 0, count - 1) end
        return {owner, redis.call('GET', KEYS[2]), head, entries,
                redis.call('SCARD', KEYS[3])}
      LUA

      #: (Lock::Base lock) -> void
      def initialize(lock)
        @lock = lock
        @keys = [lock.key, "#{lock.key}:publisher", 'schedules_changed',
                 "#{lock.key}:changes", "#{lock.key}:sequence",
                 'persistent_schedules', "#{lock.key}:intervals"]
        owner, publisher, head = Resque.redis.mget(lock.key, @keys[1], @keys[4])
        @cursor = head.to_i
        @legacy = owner && owner != publisher
      end

      #: () -> bool
      def legacy?
        !!@legacy
      end

      # A legacy owner can consume changes without publishing. Compare the
      # persisted entries once on takeover, retaining every unchanged timer.
      #: (bool leader) { (Array[String]?) -> void } -> bool
      def sync(leader)
        loop do
          owner, publisher, head, entries, pending = Resque.redis.eval(
            READ, keys: @keys, argv: [leader ? @lock.value : '', @cursor, BATCH, HISTORY]
          )
          return false if leader && owner != @lock.value

          @legacy = true if owner && owner != publisher
          if reconcile?(head, entries, owner, publisher)
            yield nil
            @legacy = false if owner == publisher
          elsif entries.any?
            yield entries.uniq
          end
          @cursor = head
          return true if !leader || pending.zero?
        end
      end

      private

      #: (Integer head, Array[String] entries, String? owner, String? publisher) -> bool
      def reconcile?(head, entries, owner, publisher)
        head - @cursor != entries.size || (@legacy && owner && owner == publisher)
      end
    end
  end
end
