from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED

from tests.conftest import sample


def test_duration_starts_at_submission_not_when_job_is_added(
    scheduler, exporter, clock
):
    scheduler.add("job", "my job")
    clock.now += 3600  # first run is scheduled one hour after the job is added

    scheduler.submit("job")
    clock.now += 2
    scheduler.finish(EVENT_JOB_EXECUTED, "job")

    assert sample(exporter, "apscheduler_job_last_duration_seconds", "my job") == 2
    assert sample(exporter, "apscheduler_job_duration_seconds_sum", "my job") == 2


def test_each_run_is_timed_from_its_own_submission(scheduler, exporter, clock):
    scheduler.add("job", "my job")

    scheduler.submit("job")
    clock.now += 2
    scheduler.finish(EVENT_JOB_EXECUTED, "job")
    clock.now += 60
    scheduler.submit("job")
    clock.now += 3
    scheduler.finish(EVENT_JOB_ERROR, "job")

    assert sample(exporter, "apscheduler_job_last_duration_seconds", "my job") == 3
    assert sample(exporter, "apscheduler_job_duration_seconds_sum", "my job") == 5
    assert sample(exporter, "apscheduler_job_duration_seconds_count", "my job") == 2
    assert sample(exporter, "apscheduler_job_errors_total", "my job") == 1


def test_adding_a_job_does_not_leave_a_pending_execution(scheduler, exporter, clock):
    scheduler.add("job", "my job")

    assert exporter._jobs_cache == {}
