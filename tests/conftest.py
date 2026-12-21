from datetime import datetime, timezone
from typing import Optional

import pytest
from apscheduler.events import (
    EVENT_JOB_ADDED,
    EVENT_JOB_SUBMITTED,
    JobEvent,
    JobExecutionEvent,
    JobSubmissionEvent,
)

from apscheduler_metrics import APSchedulerExporter

RUN_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


class FakeJob:
    def __init__(self, name: str):
        self.name = name


class FakeScheduler:
    """Minimal scheduler stub: records listeners and lets tests fire events."""

    def __init__(self):
        self.jobs: dict = {}
        self.listeners: list = []

    def add_listener(self, callback, mask):
        self.listeners.append((callback, mask))

    def get_job(self, job_id: str) -> Optional[FakeJob]:
        return self.jobs.get(job_id)

    def dispatch(self, event):
        for callback, mask in self.listeners:
            if event.code & mask:
                callback(event)

    def add(self, job_id: str, name: str):
        self.jobs[job_id] = FakeJob(name)
        self.dispatch(JobEvent(EVENT_JOB_ADDED, job_id, "default"))

    def submit(self, job_id: str, run_time: datetime = RUN_TIME):
        self.dispatch(
            JobSubmissionEvent(EVENT_JOB_SUBMITTED, job_id, "default", [run_time])
        )

    def finish(self, code: int, job_id: str, run_time: datetime = RUN_TIME):
        self.dispatch(JobExecutionEvent(code, job_id, "default", run_time))


class FakeClock:
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch) -> FakeClock:
    fake = FakeClock()
    monkeypatch.setattr("apscheduler_metrics.exporter.time.time", fake)
    return fake


@pytest.fixture
def scheduler() -> FakeScheduler:
    return FakeScheduler()


@pytest.fixture
def exporter(scheduler) -> APSchedulerExporter:
    return APSchedulerExporter(scheduler)


def sample(exporter: APSchedulerExporter, name: str, job_name: str) -> float:
    value = exporter.registry.get_sample_value(name, {"job_name": job_name})
    return 0.0 if value is None else value
