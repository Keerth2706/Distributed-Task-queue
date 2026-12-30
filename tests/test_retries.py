import fakeredis
import pytest
from fastapi.testclient import TestClient

from taskqueue.api import app, get_queue
from taskqueue.queue import JobQueue
from taskqueue.worker import run_one


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def queue(clock):
    client = fakeredis.FakeRedis(decode_responses=True)
    return JobQueue(client, retry_base=10, retry_cap=30, clock=clock)


def run(queue):
    return run_one(queue, timeout=0)


def test_failed_job_waits_before_retrying(queue, clock):
    job_id = queue.enqueue("fail", {})
    run(queue)

    job = queue.get(job_id)
    assert job["status"] == "retrying"
    assert job["attempts"] == 1
    assert clock.now + 5 <= job["retry_at"] <= clock.now + 10

    assert run(queue) is False  # not due yet
    clock.now = job["retry_at"]
    assert run(queue) is True
    assert queue.get(job_id)["attempts"] == 2


def test_job_is_dead_after_max_attempts(queue, clock):
    job_id = queue.enqueue("fail", {"message": "boom"}, max_attempts=3)
    for _ in range(3):
        assert run(queue) is True
        clock.now += 60

    job = queue.get(job_id)
    assert (job["status"], job["attempts"]) == ("dead", 3)
    assert job["error"] == "RuntimeError: boom"
    assert [j["id"] for j in queue.dead_jobs()] == [job_id]
    assert run(queue) is False


def test_retry_that_succeeds_clears_the_error(queue, clock):
    job_id = queue.enqueue("echo", {})
    token = queue.claim(timeout=0)["lease_token"]
    queue.fail(job_id, token, "temporary")
    clock.now += 60
    run(queue)

    job = queue.get(job_id)
    assert (job["status"], job["attempts"]) == ("succeeded", 2)
    assert "error" not in job and "retry_at" not in job


def test_retried_job_keeps_its_priority(queue, clock):
    urgent = queue.enqueue("fail", {}, "high")
    run(queue)
    normal = queue.enqueue("echo", {}, "normal")
    clock.now += 60

    assert queue.claim(timeout=0)["id"] == urgent
    assert queue.claim(timeout=0)["id"] == normal


def test_backoff_doubles_up_to_the_cap(queue):
    for attempts, full in [(1, 10), (2, 20), (3, 30), (8, 30)]:
        assert full / 2 <= queue.retry_delay(attempts) <= full


def test_requeue_only_works_once_and_only_for_dead_jobs(queue):
    app.dependency_overrides[get_queue] = lambda: queue
    client = TestClient(app)
    job_id = queue.enqueue("fail", {}, max_attempts=1)

    assert client.post(f"/jobs/{job_id}/requeue").status_code == 409
    run(queue)
    assert [j["id"] for j in client.get("/dead").json()] == [job_id]

    assert client.post(f"/jobs/{job_id}/requeue").status_code == 202
    assert client.post(f"/jobs/{job_id}/requeue").status_code == 409
    assert client.post("/jobs/missing/requeue").status_code == 404

    job = queue.get(job_id)
    assert (job["status"], job["attempts"]) == ("queued", 0)
    assert client.get("/dead").json() == []
    app.dependency_overrides.clear()
