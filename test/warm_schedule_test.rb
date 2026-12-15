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
    @leader = Resque::Scheduler::ScheduleChanges.new(@other)
    publish
    Resque.load_local_schedule('cron' => cron, 'every' => interval)
    @handoff = Resque::Scheduler::RecurringHandoff.new(@lock)
    @scheduler.instance_variable_set(:@handoff, @handoff)
    @scheduler.instance_variable_set(:@changes, Resque::Scheduler::ScheduleChanges.new(@lock))
    @scheduler.load_schedule!
    @scheduler.poll_schedule
  end

  teardown do
    @scheduler.clear_schedule!
    @scheduler.dynamic = false
    @scheduler.instance_variable_set(:@handoff, nil)
    @scheduler.instance_variable_set(:@changes, nil)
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

  #: () -> void
  def publish
    @leader.sync(true) { |_| }
  end

  #: (String name) -> Rufus::Scheduler::Job
  def timer(name)
    @scheduler.scheduled_jobs.fetch(name)
  end

  #: () -> void
  def promote
    @other.release
    @scheduler.poll_schedule
  end

  test 'local boot does not notify the leader and only publishes readiness after load' do
    assert_equal 0, Resque.redis.scard(:schedules_changed)
    assert_operator Resque.redis.ttl("#{@lock.key}:ready:#{@lock.value}"), :>, 0
    assert_equal @other.value, Resque.redis.get(@lock.key)
  end

  test 'a follower independently replays additions, edits and removals without popping' do
    original = timer('every')
    Resque.set_schedule('new', cron.merge('persist' => true), false)
    @scheduler.poll_schedule
    assert_equal 1, Resque.redis.scard(:schedules_changed)
    publish
    @scheduler.poll_schedule
    assert_instance_of Rufus::Scheduler::CronJob, timer('new')

    Resque.set_schedule('new', interval.merge('persist' => true), false)
    publish
    @scheduler.poll_schedule
    assert_instance_of Rufus::Scheduler::EveryJob, timer('new')

    Resque.remove_schedule('new', false)
    publish
    @scheduler.poll_schedule
    assert_nil @scheduler.scheduled_jobs['new']
    assert_same original, timer('every')
  end

  test 'a warm promotion catches the final changes without scanning or resetting timers' do
    jobs = [timer('every'), timer('cron')]
    next_times = jobs.map(&:next_time)
    Resque.set_schedule('additional', cron.merge('persist' => true), false)
    publish
    Resque.set_schedule('pending', interval.merge('persist' => true), false)
    Resque.redis.expects(:hgetall).never
    promote
    assert_equal jobs, [timer('every'), timer('cron')]
    assert_equal next_times, jobs.map(&:next_time)
    assert_equal %w[additional cron every pending], @scheduler.scheduled_jobs.keys.sort
  ensure
    Resque.redis.unstub(:hgetall)
  end

  test 'a history gap reconciles persisted data without replacing unaffected jobs' do
    original = timer('every')
    Resque.set_schedule('new', cron.merge('persist' => true), false)
    publish
    Resque.redis.del("#{@lock.key}:changes")
    @scheduler.poll_schedule
    assert timer('new')
    assert_same original, timer('every')
  end

  test 'a legacy owner consuming changes out of band forces reconciliation at promotion' do
    Resque.redis.del("#{@lock.key}:publisher")
    @scheduler.poll_schedule
    original = timer('every')
    Resque.set_schedule('cron', interval.merge('persist' => true), false)
    Resque.redis.spop(:schedules_changed)
    promote
    assert_instance_of Rufus::Scheduler::EveryJob, timer('cron')
    assert_same original, timer('every')
  end

  test 'a demoted owner cannot pop, release the successor lock or enqueue' do
    promote
    Resque.redis.setex(@lock.key, 60, @other.value)
    Resque.set_schedule('new', cron.merge('persist' => true), false)
    timer('cron').previous_time = EtOrbi::EoTime.now
    timer('cron').call
    @lock.release
    @scheduler.poll_schedule
    assert_equal @other.value, Resque.redis.get(@lock.key)
    assert_equal 1, Resque.redis.scard(:schedules_changed)
    assert_equal 0, Resque.size(:ivar)
  end

  test 'an expired lease is not reacquired by a callback' do
    promote
    Resque.redis.del(@lock.key)
    timer('every').previous_time = EtOrbi::EoTime.now
    timer('every').call
    assert_nil Resque.redis.get(@lock.key)
    assert_equal 0, Resque.size(:ivar)
  end

  test 'only one copy of a tick straddling a release is enqueued' do
    job = timer('cron')
    job.previous_time = EtOrbi::EoTime.now
    job.call
    assert_equal 0, Resque.size(:ivar)
    promote
    job.call
    assert_equal 1, Resque.size(:ivar)
  end

  test 'a buffered callback cannot resurrect a removed override' do
    Resque.set_schedule('dynamic', cron.merge('persist' => true), false)
    publish
    @scheduler.poll_schedule
    job = timer('dynamic')
    job.previous_time = EtOrbi::EoTime.now
    job.call
    Resque.remove_schedule('dynamic', false)
    promote
    job.call
    assert_equal 0, Resque.size(:ivar)
  end

  test 'the first upgraded interval keeps the legacy cadence to the recorded second' do
    last = Time.now.to_i - 90
    Resque.last_enqueued_at('migrated', Time.at(last).to_s)
    @handoff.align('migrated', timer('every'), legacy: true)
    assert_in_delta last + 3600.5, timer('every').next_time.to_f, 0.001
  end

  test 'the old leader last enqueue protects a tick on the first upgrade' do
    Resque.redis.del("#{@lock.key}:publisher")
    @scheduler.poll_schedule
    job = timer('cron')
    job.previous_time = EtOrbi::EoTime.now
    job.call
    Resque.last_enqueued_at('cron', Time.now.to_s)
    promote
    assert_equal 0, Resque.size(:ivar)
  end
end
