import fakeredis
import pytest

from taskqueue.queue import JobQueue


@pytest.fixture
def queue():
    return JobQueue(fakeredis.FakeRedis(decode_responses=True))


def test_higher_priority_runs_first_and_ties_are_fifo(queue):
    low = queue.enqueue("echo", {}, "low")
    normal_1 = queue.enqueue("echo", {}, "normal")
    high = queue.enqueue("echo", {}, "high")
    normal_2 = queue.enqueue("echo", {}, "normal")

    order = [queue.claim()["id"] for _ in range(4)]

    assert order == [high, normal_1, normal_2, low]


def test_claim_marks_job_running_and_records_worker(queue):
    queue.enqueue("echo", {})
    job = queue.claim("worker-a")
    assert job["status"] == "running"
    assert job["worker"] == "worker-a"
    assert queue.claim(timeout=0) is None
