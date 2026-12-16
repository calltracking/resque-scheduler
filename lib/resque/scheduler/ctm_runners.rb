# vim:fileencoding=utf-8

require 'time'

module Resque
  module Scheduler
    # The entry points this fork adds so the schedule and the delayed queue can
    # run as separate processes. They live here rather than in scheduler.rb so
    # that file stays as close to upstream as possible and rebasing onto a new
    # release stays cheap.
    module CtmRunners
      # Where Resque.last_enqueued_at keeps the last enqueue of each entry.
      LAST_ENQUEUED_AT = 'delayed:last_enqueued_at'.freeze
      # Seconds a readiness record lives without a new pass of the loop.
      READY_TTL = 3

      # Set by run_delayed_only. See #run_delayed_only for why the delayed
      # loop can drop the master lock.
      attr_writer :delayed_lockless

      def delayed_lockless?
        @delayed_lockless == true
      end

      # Runs only the delayed-job loop, and runs it without the master lock
      # (never returns).
      #
      # #run drives the schedule and the delayed queue from one loop in one
      # process, so a slow pass over a large dynamic schedule holds up delayed
      # jobs queued behind it. Splitting the two into separate processes keeps
      # delayed throughput off the scheduler's critical path.
      #
      # Dropping the master lock is safe because
      # #enqueue_items_in_batch_for_timestamp does its work inside a
      # WATCH/MULTI on the timestamp bucket and reports a lost race by
      # returning -1, so several processes can drain the same timestamp
      # without enqueueing anything twice.
      def run_delayed_only
        procline 'Starting Delayed'

        # trap signals
        register_signal_handlers

        # Quote from the resque/worker.
        # Fix buffering so we can `rake resque:scheduler > scheduler.log` and
        # get output from the child in there.
        $stdout.sync = true
        $stderr.sync = true

        self.delayed_lockless = true

        begin
          @th = Thread.current

          loop do
            begin
              handle_delayed_items
            rescue *INTERMITTENT_ERRORS => e
              log! e.message
            end
            poll_sleep
          end

        rescue Interrupt
          log 'Exiting'
        end
      end

      # Runs only the schedule (never returns) and leaves the delayed queue to
      # #run_delayed_only. Holds the master lock, so exactly one of these
      # enqueues recurring jobs.
      #
      # Every process loads the schedule before it competes for the lock, and a
      # follower keeps its timers running without enqueueing. A promotion then
      # only compares the persisted entries with the loaded ones. Building every
      # timer again takes long enough at a large schedule for cron entries to
      # miss their occurrence and for every interval timer to start over.
      #: () -> void
      def run_scheduled_only
        procline 'Starting Scheduler'

        # trap signals
        register_signal_handlers

        $stdout.sync = true
        $stderr.sync = true

        begin
          @th = Thread.current
          @am_master = false
          load_schedule!
          procline 'Child scheduler'

          loop do
            begin
              poll_schedule
            rescue *INTERMITTENT_ERRORS => e
              log! e.message
              @am_master = false
              release_master_lock
            end
            poll_sleep
          end

        rescue Interrupt
          log 'Exiting'
        end
      ensure
        @am_master = false
        release_master_lock
      end

      # One pass of the #run_scheduled_only loop.
      #: () -> void
      def poll_schedule
        leader = master?
        if leader && !@am_master
          promote
          procline 'Master scheduler'
        elsif !leader && @am_master
          @am_master = false
          procline 'Child scheduler'
        end

        apply_schedule_changes if leader && dynamic
        publish_readiness
      end

      # Turns a follower into the leader. Its timers stay paused until they
      # match the persisted entries, so a schedule that was removed while it
      # followed cannot fire, and a timer that comes due in the meantime fires
      # after the pause instead of being skipped as a follower's tick. A change
      # that arrives after the comparison is applied before the timers resume.
      #: () -> void
      def promote
        rufus_scheduler.pause
        if dynamic
          reconcile_schedule
          apply_schedule_changes
        end
        resume_interval_timers
        @am_master = true
      ensure
        rufus_scheduler.resume
      end

      # Applies the entries that Resque.set_schedule and Resque.remove_schedule
      # announced. A notification that carries no change leaves the timer in
      # place: #update_schedule would start an interval timer over, and at a
      # promotion that undoes #resume_interval_timers.
      #: () -> void
      def apply_schedule_changes
        while (name = Resque.redis.spop(:schedules_changed))
          previous = Resque.fetch_schedule(name)
          config = Resque.reload_schedule_entry!(name)
          replace_timer(name, config) if previous != config
        end
      end

      # Brings the timers in line with the persisted entries. A timer whose
      # entry did not change stays in place and keeps its next time.
      #: () -> void
      def reconcile_schedule
        previous = Resque.schedule
        current = Resque.reload_schedule!
        (previous.keys | current.keys).each do |name|
          replace_timer(name, current[name]) if previous[name] != current[name]
        end
      end

      #: (String name, Hash[String, untyped]? config) -> void
      def replace_timer(name, config)
        unschedule_job(name)
        load_schedule_job(name, config) if config
      end

      # Interval timers run at a different phase in each process. A new leader
      # continues each one from the last enqueue of the previous leader, so the
      # spacing holds across the change.
      #: () -> void
      def resume_interval_timers
        timers = scheduled_jobs.select { |_, job| job.is_a?(Rufus::Scheduler::EveryJob) }
        return if timers.empty?

        now = Time.now.to_f
        recorded = Resque.redis.hmget(LAST_ENQUEUED_AT, *timers.keys)
        timers.each_value.zip(recorded) do |job, last|
          due = next_interval_time(last, job.frequency, now)
          job.next_time += due - job.next_time.to_f if due
        end
      end

      # Returns when an interval timer is due after the recorded last enqueue,
      # or nil when the record cannot place it. An overdue timer is due now, so
      # the next interval starts from the enqueue that follows. A record that
      # is unreadable, or more than one interval away from that, is from an
      # earlier life of the entry and is ignored. The record has whole-second
      # precision.
      #: (String? last, Numeric frequency, Float now) -> Float?
      def next_interval_time(last, frequency, now)
        return nil if last.nil? || last.empty?

        due = Time.parse(last).to_f + frequency
        (now - frequency..now + frequency).cover?(due) ? [due, now].max : nil
      rescue ArgumentError
        nil
      end

      # Tells a deploy that this process has loaded its schedule and is in the
      # loop, so it can take over. The value names the systemd invocation, which
      # tells a restarted service from the one it replaced.
      #: () -> void
      def publish_readiness
        ttl = [READY_TTL, (poll_sleep_amount * 3).ceil].max
        Resque.redis.setex(
          "#{master_lock.key}:ready:#{master_lock.value}", ttl,
          ENV.fetch('INVOCATION_ID', 'ready')
        )
      end

      # Runs one batch unless this process has no business doing so: the delayed
      # loop may be running lockless (see #run_delayed_only), and otherwise the
      # master lock decides. -1 means stop, the same value a lost batch
      # transaction returns.
      def enqueue_batch_or_stop(timestamp, batch_size)
        return -1 if !delayed_lockless? && !am_master

        enqueue_items_in_batch_for_timestamp(timestamp, batch_size)
      end

      # Schedules one entry with rufus and records it. A schedule rufus cannot
      # parse would otherwise take down the whole scheduler on boot, taking
      # every other entry with it. Returns whether the entry was scheduled.
      def schedule_job_safely(name, interval_type, args, &block)
        @scheduled_jobs[name] = rufus_scheduler.send(interval_type, *args, &block)
        true
      rescue => e
        log_error "[Bad Schedule] ignoring #{name} with: " \
                  "#{e.message}\n#{e.backtrace.join("\n")}"
        false
      end

      # Counts what the schedule fires, per job class. Host apps that define
      # StatsTracker get the metric; everyone else gets nothing. Never let
      # instrumentation stop a scheduled job from being queued.
      #
      # The metric name has been misspelled since 2022. Kept as-is so existing
      # dashboards keep resolving; renaming it is its own change, alongside them.
      def track_recurring_enqueue(config)
        return if !defined?(StatsTracker)

        StatsTracker.increment(
          'ResqueScheuler.enqueue',
          tags: ["class_name:#{config['class']}"]
        )
      rescue => e
        log! e.inspect
      end
    end
  end
end
