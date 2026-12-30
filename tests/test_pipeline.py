import fakeredis
import pytest
from fastapi.testclient import TestClient

from taskqueue.api import app, get_queue
from taskqueue.queue import JobQueue
from taskqueue.worker import run_one


@pytest.fixture
def queue():
    return JobQueue(fakeredis.FakeRedis(decode_responses=True))


@pytest.fixture
def client(queue):
    app.dependency_overrides[get_queue] = lambda: queue
    yield TestClient(app)
    app.dependency_overrides.clear()


def submit(client, task, payload):
    response = client.post("/jobs", json={"task": task, "payload": payload})
    assert response.status_code == 202
    return response.json()["id"]


def test_job_goes_from_queued_to_succeeded(client, queue):
    job_id = submit(client, "echo", {"hello": "world"})
    assert client.get(f"/jobs/{job_id}").json()["status"] == "queued"

    assert run_one(queue) is True

    job = client.get(f"/jobs/{job_id}").json()
    assert job["status"] == "succeeded"
    assert job["result"] == {"hello": "world"}


def test_failing_job_is_recorded_and_worker_continues(client, queue):
    bad = submit(client, "fail", {"message": "boom"})
    good = submit(client, "echo", {})

    run_one(queue)
    run_one(queue)

    assert client.get(f"/jobs/{bad}").json()["error"] == "RuntimeError: boom"
    assert client.get(f"/jobs/{good}").json()["status"] == "succeeded"


def test_jobs_run_in_arrival_order(queue):
    first = queue.enqueue("echo", {})
    second = queue.enqueue("echo", {})
    assert queue.claim()["id"] == first
    assert queue.claim()["id"] == second


def test_empty_queue(queue):
    assert run_one(queue, timeout=0.2) is False


def test_unknown_task_is_rejected(client):
    assert client.post("/jobs", json={"task": "nope"}).status_code == 400


def test_unknown_job_is_404(client):
    assert client.get("/jobs/missing").status_code == 404
