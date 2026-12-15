# frozen_string_literal: true

require 'time'

module Resque
  module Scheduler
    # Rufus polls independently in each process. Keep the last tick briefly so
    # a follower that polled just before a graceful release can still serve it.
    class RecurringHandoff
      WINDOW = 2
      CLAIM = <<~LUA.freeze
        if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
        if redis.call('SET', KEYS[2], '1', 'NX', 'EX', 60) then return 1 end
        return 0
      LUA

      #: (Lock::Base lock) -> void
      def initialize(lock)
        @lock = lock
        @mutex = Mutex.new
        @pending = {}
        @active = false
        @legacy_until = 0
      end

      # Plain every timers otherwise start at a different phase on each host.
      #: (String name, Rufus::Scheduler::EveryJob job, legacy: bool) -> void
      def align(name, job, legacy:)
        return if job.first_at

        key = "#{@lock.key}:intervals"
        period = job.frequency
        anchor = job.next_time.to_f
        if legacy
          # Old leaders truncate to seconds. Use the middle of that second
          # to bound the error and avoid clustering at the cron boundary.
          last = Resque.get_last_enqueued_at(name)
          anchor = Time.parse(last).to_f + 0.5 if last && !last.empty?
        end
        Resque.redis.hsetnx(key, name, anchor.to_s)
        anchor = Resque.redis.hget(key, name).to_f
        steps = ((Time.now.to_f - anchor) / period).floor + 1
        job.next_time += anchor + steps * period - job.next_time.to_f
      end

      #: (String name, Rufus::Scheduler::Job job, EtOrbi::EoTime time) { () -> void } -> void
      def fire(name, job, time, &enqueue)
        due = job.previous_time
        return if !due || due > time

        tick = proc { dispatch(name, job, due, &enqueue) }
        active = @mutex.synchronize do
          @pending[name] = [due.to_f, tick] if !@active
          @active
        end
        tick.call if active
      end

      # A pre-upgrade leader records wall time but knows nothing about claims.
      #: () -> void
      def legacy_handoff
        @legacy_until = Time.now.to_f + WINDOW
      end

      #: (bool active) -> void
      def activate(active)
        pending = @mutex.synchronize do
          @active = active
          cutoff = Time.now.to_f - WINDOW
          @pending.delete_if { |_, (due, _)| due < cutoff }
          next {} if !active
          @pending.tap { @pending = {} }
        end
        pending.each_value { |_, tick| tick.call }
      end

      private

      #: (String name, Rufus::Scheduler::Job job, EtOrbi::EoTime due) { () -> void } -> void
      def dispatch(name, job, due)
        if Scheduler.dynamic
          return if Resque.schedule_entry(name) != Resque.fetch_schedule(name)
        end
        return if !Scheduler.scheduled_jobs[name].equal?(job)
        if due.to_f < @legacy_until
          last = Resque.get_last_enqueued_at(name)
          return if last && !last.empty? && Time.parse(last).to_i >= due.to_i
        end

        key = "#{@lock.key}:tick:#{(due.to_f * 1000).round}:#{name}"
        return if Resque.redis.eval(CLAIM, keys: [@lock.key, key], argv: [@lock.value]).zero?
        yield
      end
    end
  end
end
