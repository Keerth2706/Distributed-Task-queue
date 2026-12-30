"""Many workers against a real Redis server: every job is claimed exactly once."""

import os
import threading
from collections import Counter

import pytest
import redis

from taskqueue.queue import JobQueue

# A separate database, so the test never touches your development jobs.
TEST_URL = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")
JOBS = 1000
WORKERS = 10


def new_client():
    return redis.Redis.from_url(TEST_URL, decode_responses=True)


@pytest.fixture
def clean_redis():
    client = new_client()
    try:
        client.ping()
    except redis.ConnectionError:
        pytest.skip("Redis is not running")
    if client.dbsize():
        pytest.skip(f"{TEST_URL} is not empty, refusing to wipe it")
    yield client
    client.flushdb()


def test_no_job_is_claimed_twice(clean_redis):
    producer = JobQueue(clean_redis)
    submitted = {producer.enqueue("echo", {"n": n}) for n in range(JOBS)}

    claims = {f"worker-{i}": [] for i in range(WORKERS)}
    start = threading.Barrier(WORKERS)

    def work(worker_id):
        queue = JobQueue(new_client())  # each worker has its own connection
        start.wait()
        while job := queue.claim(worker_id, timeout=0):
            claims[worker_id].append(job["id"])

    threads = [threading.Thread(target=work, args=(w,)) for w in claims]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    counts = Counter(job_id for ids in claims.values() for job_id in ids)
    assert [j for j, n in counts.items() if n > 1] == []  # none twice
    assert set(counts) == submitted  # none lost
    assert sum(1 for ids in claims.values() if ids) > 1  # work was shared
