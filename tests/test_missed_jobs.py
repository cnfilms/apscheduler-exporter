from apscheduler.events import EVENT_JOB_EXECUTED, EVENT_JOB_MISSED

from tests.conftest import FakeJob, sample


def test_missed_run_does_not_record_a_duration(scheduler, exporter, clock):
    scheduler.add("job", "my job")
    clock.now += 60

    # APScheduler submits the run, then the executor reports it as missed.
    scheduler.submit("job")
    scheduler.finish(EVENT_JOB_MISSED, "job")

    assert sample(exporter, "apscheduler_job_missed_total", "my job") == 1
    assert sample(exporter, "apscheduler_job_duration_seconds_count", "my job") == 0
    assert (
        exporter.registry.get_sample_value(
            "apscheduler_job_last_duration_seconds", {"job_name": "my job"}
        )
        is None
    )


def test_every_missed_run_is_counted(scheduler, exporter, clock):
    scheduler.add("job", "my job")

    scheduler.submit("job")
    scheduler.finish(EVENT_JOB_EXECUTED, "job")
    for _ in range(2):
        scheduler.submit("job")
        scheduler.finish(EVENT_JOB_MISSED, "job")

    assert sample(exporter, "apscheduler_job_done_total", "my job") == 1
    assert sample(exporter, "apscheduler_job_missed_total", "my job") == 2
    assert sample(exporter, "apscheduler_job_duration_seconds_count", "my job") == 1


def test_missed_run_is_counted_without_submission(scheduler, exporter, clock):
    scheduler.jobs["job"] = FakeJob("my job")

    scheduler.finish(EVENT_JOB_MISSED, "job")

    assert sample(exporter, "apscheduler_job_missed_total", "my job") == 1


def test_missed_run_of_ignored_job_is_not_counted(scheduler, exporter, clock):
    scheduler.add("_private", "private")

    scheduler.submit("_private")
    scheduler.finish(EVENT_JOB_MISSED, "_private")

    assert sample(exporter, "apscheduler_job_missed_total", "private") == 0
