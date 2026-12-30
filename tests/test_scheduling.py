from datetime import datetime, timedelta, timezone

import fakeredis
import pytest
from fastapi.testclient import TestClient

from taskqueue.api import app, get_queue
from taskqueue.queue import JobQueue


class FakeClock:
    def __init__(self):
        self.now = 1_800_000_000.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def queue(clock):
    return JobQueue(fakeredis.FakeRedis(decode_responses=True), clock=clock)


@pytest.fixture
def client(queue):
    app.dependency_overrides[get_queue] = lambda: queue
    yield TestClient(app)
    app.dependency_overrides.clear()


def claim(queue):
    return queue.claim(timeout=0)


def test_scheduled_job_does_not_run_early(queue, clock):
    job_id = queue.enqueue("echo", {}, run_at=clock.now + 60)
    assert queue.get(job_id)["status"] == "scheduled"

    clock.now += 59
    assert claim(queue) is None
    clock.now += 1
    assert claim(queue)["id"] == job_id


def test_jobs_run_when_due_not_in_submission_order(queue, clock):
    later = queue.enqueue("echo", {}, run_at=clock.now + 60)
    sooner = queue.enqueue("echo", {}, run_at=clock.now + 10)
    clock.now += 10
    job = claim(queue)
    assert job["id"] == sooner
    queue.succeed(sooner, job["lease_token"], None)  # else its lease expires below
    assert claim(queue) is None
    clock.now += 50
    assert claim(queue)["id"] == later


def test_due_job_keeps_its_priority(queue, clock):
    urgent = queue.enqueue("echo", {}, "high", run_at=clock.now + 10)
    queue.enqueue("echo", {}, "normal")
    clock.now += 10
    assert claim(queue)["id"] == urgent


def test_api_accepts_delay_or_time(client, queue, clock):
    when = datetime.fromtimestamp(clock.now + 30, timezone(timedelta(hours=5, minutes=30)))
    for body in ({"delay_seconds": 30}, {"run_at": when.isoformat()}):
        response = client.post("/jobs", json={"task": "echo", **body}).json()
        assert response["status"] == "scheduled"
        assert queue.get(response["id"])["run_at"] == clock.now + 30


def test_time_in_the_past_runs_now(client):
    body = {"task": "echo", "run_at": "2020-01-01T00:00:00Z"}
    assert client.post("/jobs", json=body).json()["status"] == "queued"


@pytest.mark.parametrize(
    "body",
    [
        {"delay_seconds": -1},
        {"run_at": "2030-01-01T09:00:00"},  # no time zone
        {"delay_seconds": 5, "run_at": "2030-01-01T09:00:00Z"},
    ],
)
def test_api_rejects_bad_schedules(client, body):
    assert client.post("/jobs", json={"task": "echo", **body}).status_code == 422
