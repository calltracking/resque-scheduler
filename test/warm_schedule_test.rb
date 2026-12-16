# frozen_string_literal: true

require_relative 'test_helper'

context 'CTM scheduled-only handoff' do
  setup do
    Resque.data_store.redis.flushall
    @scheduler = Resque::Scheduler
    @scheduler.dynamic = true
    @scheduler.clear_schedule!
    @scheduler.instance_variable_set(:@am_master, false)
    @lock = @scheduler.master_lock
    @other = Resque::Scheduler::Lock::Resilient.new(@lock.key)
    @other.instance_variable_set(:@value, 'peer:123')
    @other.acquire!
    Resque.schedule = { 'cron' => cron, 'every' => interval }
    Resque.set_schedule('edited', cron.merge('persist' => true), false)
    Resque.set_schedule('removed', cron.merge('persist' => true), false)
    @scheduler.load_schedule!
    @scheduler.poll_schedule
  end

  teardown do
    @scheduler.clear_schedule!
    @scheduler.dynamic = false
    @scheduler.remove_instance_variable(:@am_master)
    Resque.schedule = {}
    Resque.data_store.redis.flushall
  end

  #: () -> Hash[String, String]
  def cron
    { 'class' => 'SomeIvarJob', 'cron' => '0 0 1 1 *' }
  end

  #: () -> Hash[String, String | Array[String]]
  def interval
    { 'class' => 'SomeIvarJob', 'every' => ['1h'] }
  end

  #: (String name) -> Rufus::Scheduler::Job
  def timer(name)
    @scheduler.scheduled_jobs.fetch(name)
  end

  # The previous leader stops and this process takes the lock.
  #: () -> void
  def promote
    @other.release
    @scheduler.poll_schedule
  end

  # The previous leader enqueued the entry this many seconds ago.
  #: (String name, Integer seconds_ago) -> Integer
  def record_last_enqueue(name, seconds_ago)
    last = Time.now.to_i - seconds_ago
    Resque.last_enqueued_at(name, Time.at(last).to_s)
    last
  end

  test 'a follower runs its timers and enqueues nothing' do
    timer('cron').call
    timer('every').call
    assert_equal @other.value, Resque.redis.get(@lock.key)
    assert_equal 0, Resque.size(:ivar)
  end

  test 'a follower leaves the change notifications for the leader' do
    assert_equal %w[cron edited every removed], Resque.redis.smembers(:schedules_changed).sort
  end

  test 'a loaded process reports that it is ready under its lock identity' do
    key = "#{@lock.key}:ready:#{@lock.identity_for(Process.pid)}"
    assert_equal ENV.fetch('INVOCATION_ID', 'ready'), Resque.redis.get(key)
    assert_operator Resque.redis.ttl(key), :>, 0
  end

  test 'a promotion keeps the timers of unchanged entries' do
    jobs = [timer('every'), timer('cron'), timer('edited')]
    next_times = jobs.map(&:next_time)
    rufus = @scheduler.rufus_scheduler
    promote
    assert_same rufus, @scheduler.rufus_scheduler
    assert_equal jobs, [timer('every'), timer('cron'), timer('edited')]
    assert_equal next_times, jobs.map(&:next_time)
  end

  test 'a promotion applies the changes that the previous leader consumed' do
    Resque.set_schedule('added', cron.merge('persist' => true), false)
    Resque.set_schedule('edited', interval.merge('persist' => true), false)
    Resque.remove_schedule('removed', false)
    Resque.redis.del(:schedules_changed)
    promote
    assert_instance_of Rufus::Scheduler::CronJob, timer('added')
    assert_instance_of Rufus::Scheduler::EveryJob, timer('edited')
    assert_equal %w[added cron edited every], @scheduler.scheduled_jobs.keys.sort
  end

  test 'a promotion pauses the timers until they match the persisted entries' do
    paused = nil
    compare = @scheduler.method(:reconcile_schedule)
    @scheduler.define_singleton_method(:reconcile_schedule) do
      paused = rufus_scheduler.paused? && !am_master
      compare.call
    end
    promote
    assert paused
    assert !@scheduler.rufus_scheduler.paused?
  ensure
    @scheduler.singleton_class.send(:remove_method, :reconcile_schedule)
  end

  test 'a promotion applies a late change before the timers resume' do
    removed_at_resume = nil
    compare = @scheduler.method(:reconcile_schedule)
    @scheduler.define_singleton_method(:reconcile_schedule) do
      compare.call
      Resque.remove_schedule('edited', false)
    end
    rufus = @scheduler.rufus_scheduler
    rufus.define_singleton_method(:resume) do
      removed_at_resume = !Resque::Scheduler.scheduled_jobs.key?('edited')
      super()
    end
    promote
    assert removed_at_resume
  ensure
    @scheduler.singleton_class.send(:remove_method, :reconcile_schedule)
    rufus.singleton_class.send(:remove_method, :resume)
  end

  test 'a new leader enqueues when a timer fires' do
    promote
    timer('cron').call
    assert_equal 1, Resque.size(:ivar)
  end

  test 'an interval timer continues from the last enqueue of the previous leader' do
    last = record_last_enqueue('every', 600)
    promote
    assert_in_delta last + 3600, timer('every').next_time.to_f, 0.001
  end

  test 'an interval timer that came due during the change is due at once' do
    record_last_enqueue('every', 3700)
    promote
    assert_in_delta Time.now.to_f, timer('every').next_time.to_f, 2
  end

  test 'an entry created again under a removed name does not continue the old phase' do
    record_last_enqueue('every', 4000)
    Resque.remove_schedule('every', false)
    Resque.schedule = { 'cron' => cron, 'every' => interval }
    next_time = timer('every').next_time
    promote
    assert_equal next_time, timer('every').next_time
  end

  test 'an unreadable last enqueue does not stop the promotion' do
    Resque.last_enqueued_at('every', 'not a time')
    next_time = timer('every').next_time
    promote
    assert_equal next_time, timer('every').next_time
  end

  test 'a last enqueue in the future does not move its timer' do
    record_last_enqueue('every', -600)
    next_time = timer('every').next_time
    promote
    assert_equal next_time, timer('every').next_time
  end

  test 'a last enqueue from an earlier life of the entry does not move its timer' do
    record_last_enqueue('every', 3 * 3600)
    next_time = timer('every').next_time
    promote
    assert_equal next_time, timer('every').next_time
  end

  test 'the leader keeps the timer of a notified entry that did not change' do
    promote
    original = timer('every')
    Resque.redis.sadd(:schedules_changed, ['every'])
    @scheduler.poll_schedule
    assert_same original, timer('every')
  end

  test 'the leader applies a notified change' do
    promote
    Resque.set_schedule('edited', interval.merge('persist' => true), false)
    @scheduler.poll_schedule
    assert_instance_of Rufus::Scheduler::EveryJob, timer('edited')
  end

  test 'a leader that lost the lock stops enqueueing' do
    promote
    Resque.redis.setex(@lock.key, 60, @other.value)
    @scheduler.poll_schedule
    timer('cron').call
    assert_equal 0, Resque.size(:ivar)
  end
end
