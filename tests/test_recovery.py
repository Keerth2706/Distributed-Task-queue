"""Leases and heartbeats, with a fake clock so nothing has to wait."""

import time

import fakeredis
import pytest

from taskqueue import tasks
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
    return JobQueue(client, clock=clock, lease_seconds=10)


def claim(queue, worker="a"):
    return queue.claim(worker, timeout=0)


def test_expired_lease_is_given_to_another_worker(queue, clock):
    job_id = queue.enqueue("echo", {})
    claim(queue, "a")

    clock.now += 9
    assert claim(queue, "b") is None  # lease still valid

    clock.now += 2
    job = claim(queue, "b")
    assert (job["id"], job["worker"], job["attempts"]) == (job_id, "b", 2)


def test_heartbeat_keeps_the_lease(queue, clock):
    queue.enqueue("echo", {})
    job = claim(queue)
    for _ in range(5):
        clock.now += 8
        assert queue.heartbeat(job["id"], job["lease_token"]) is True
        assert claim(queue, "b") is None


def test_stale_worker_cannot_overwrite_the_new_owner(queue, clock):
    job_id = queue.enqueue("echo", {})
    old = claim(queue, "a")["lease_token"]
    clock.now += 11
    new = claim(queue, "b")["lease_token"]

    assert queue.heartbeat(job_id, old) is False
    assert queue.succeed(job_id, old, "from a") is False
    assert queue.fail(job_id, old, "from a") is None
    assert queue.get(job_id)["status"] == "running"

    assert queue.succeed(job_id, new, "from b") is True
    assert queue.get(job_id)["result"] == "from b"


def test_finished_job_is_never_reclaimed(queue, clock):
    queue.enqueue("echo", {})
    job = claim(queue)
    queue.succeed(job["id"], job["lease_token"], "ok")
    clock.now += 100
    assert claim(queue, "b") is None


def test_job_that_keeps_killing_workers_ends_up_dead(queue, clock):
    job_id = queue.enqueue("echo", {}, max_attempts=2)
    for _ in range(2):
        assert claim(queue)["id"] == job_id
        clock.now += 11

    assert claim(queue) is None
    job = queue.get(job_id)
    assert (job["status"], job["error"]) == ("dead", "worker lost: lease expired")
    assert [j["id"] for j in queue.dead_jobs()] == [job_id]


def test_worker_sends_heartbeats_during_a_long_task(monkeypatch):
    client = fakeredis.FakeRedis(decode_responses=True)
    queue = JobQueue(client, lease_seconds=0.6)
    stolen = []

    def slow(payload):
        time.sleep(1.5)  # much longer than the lease
        stolen.append(queue.claim("thief", timeout=0))
        return "done"

    monkeypatch.setitem(tasks.TASKS, "slow", slow)
    job_id = queue.enqueue("slow", {})
    run_one(queue, "a", timeout=0)

    assert stolen == [None]
    assert queue.get(job_id)["status"] == "succeeded"
