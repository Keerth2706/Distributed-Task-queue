"""Kill a real worker process mid-job and check that another one finishes it."""

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
import redis

from taskqueue.queue import JobQueue

TEST_URL = os.getenv("TEST_KILL_REDIS_URL", "redis://localhost:6379/13")
ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def queue():
    client = redis.Redis.from_url(TEST_URL, decode_responses=True)
    try:
        client.ping()
    except redis.ConnectionError:
        pytest.skip("Redis is not running")
    if client.dbsize():
        pytest.skip(f"{TEST_URL} is not empty, refusing to wipe it")
    yield JobQueue(client)
    client.flushdb()


@pytest.fixture
def start_worker():
    workers = []

    def start():
        env = {**os.environ, "REDIS_URL": TEST_URL, "LEASE_SECONDS": "2"}
        process = subprocess.Popen(
            [sys.executable, "-m", "taskqueue.worker"], cwd=ROOT, env=env
        )
        workers.append(process)
        return process

    yield start
    for process in workers:
        process.kill()
        process.wait()


def wait_for(queue, job_id, status, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = queue.get(job_id)
        if job["status"] == status:
            return job
        time.sleep(0.1)
    pytest.fail(f"job never became {status}: {queue.get(job_id)}")


def test_job_survives_a_killed_worker(queue, start_worker):
    job_id = queue.enqueue("sleep", {"seconds": 5})
    victim = start_worker()
    first = wait_for(queue, job_id, "running")

    victim.kill()  # no chance to clean up, like a crash or power cut
    victim.wait()
    start_worker()

    job = wait_for(queue, job_id, "succeeded")
    assert job["worker"] != first["worker"]
    assert job["attempts"] == 2
