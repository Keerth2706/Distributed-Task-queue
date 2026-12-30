"""Throughput and latency of the queue against a real Redis server.

    python -m benchmarks.load_test

Uses its own Redis database, which must be empty and is wiped between runs.
"""

import os
import platform
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import httpx
import redis

from taskqueue.queue import QUEUE_KEY, RUNNING_KEY, JobQueue

URL = os.getenv("BENCH_REDIS_URL", "redis://127.0.0.1:6379/12")
ENV = {**os.environ, "REDIS_URL": URL}
API_PORT = 8799

client = redis.Redis.from_url(URL, decode_responses=True)
queue = JobQueue(client)


@contextmanager
def processes(commands):
    started = [
        subprocess.Popen(c, env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for c in commands
    ]
    try:
        yield started
    finally:
        for process in started:
            process.kill()
            process.wait()


def workers(count):
    return processes([[sys.executable, "-m", "taskqueue.worker"]] * count)


def wait_until_done(ids, timeout=300):
    # Ask only for the two queue sizes while working: polling every job's status
    # would compete with the workers and distort the result.
    deadline = time.monotonic() + timeout
    while client.zcard(QUEUE_KEY) or client.zcard(RUNNING_KEY):
        if time.monotonic() > deadline:
            raise TimeoutError("jobs did not finish")
        time.sleep(0.25 if len(ids) > 1 else 0.02)
    failed = [i for i in ids if queue.get(i)["status"] != "succeeded"]
    assert not failed, f"{len(failed)} jobs did not succeed"


def throughput(worker_count, jobs, task, payload):
    """Jobs finished per second while draining a full queue."""
    client.flushdb()
    ids = [queue.enqueue(task, payload) for _ in range(jobs)]
    with workers(worker_count):
        wait_until_done(ids)
    finished = sorted(queue.get(i)["finished_at"] for i in ids)
    # Ignore the first and last tenth: workers starting up and running dry.
    low, high = jobs // 10, jobs - jobs // 10 - 1
    return (high - low) / (finished[high] - finished[low])


def pickup_latency(samples=100):
    """Milliseconds from submission to start when workers are idle."""
    client.flushdb()
    delays = []
    with workers(2):
        time.sleep(3)
        for n in range(samples):
            job_id = queue.enqueue("echo", {})
            wait_until_done([job_id])
            job = queue.get(job_id)
            delays.append((job["started_at"] - job["created_at"]) * 1000)
            time.sleep(n % 7 * 0.013)  # do not fall into step with the polling
    delays.sort()
    return statistics.median(delays), delays[int(samples * 0.95) - 1]


def api_submit_rate(requests=2000, concurrency=20):
    """POST /jobs per second against one API process."""
    client.flushdb()
    command = [sys.executable, "-m", "uvicorn", "taskqueue.api:app",
               "--port", str(API_PORT), "--log-level", "warning"]
    with processes([command]):
        with httpx.Client(base_url=f"http://127.0.0.1:{API_PORT}", trust_env=False) as http:
            for _ in range(100):
                try:
                    http.get("/dead")
                    break
                except httpx.ConnectError:
                    time.sleep(0.1)

            def submit(_):
                http.post("/jobs", json={"task": "echo"}).raise_for_status()

            start = time.perf_counter()
            with ThreadPoolExecutor(concurrency) as pool:
                list(pool.map(submit, range(requests)))
            return requests / (time.perf_counter() - start)


def main():
    if client.dbsize():
        sys.exit(f"{URL} is not empty, refusing to wipe it")
    print(f"{platform.system()} {platform.release()}, {os.cpu_count()} logical CPUs, "
          f"Python {platform.python_version()}, Redis {client.info()['redis_version']}\n")
    try:
        print("workers | no-op jobs/s | 50 ms jobs/s (ideal)")
        for count in (1, 2, 4, 8):
            noop = throughput(count, 3000, "echo", {})
            waiting = throughput(count, 150 * count, "sleep", {"seconds": 0.05})
            print(f"{count:7} | {noop:12.0f} | {waiting:13.0f} ({count * 20})", flush=True)

        median, p95 = pickup_latency()
        print(f"\npick-up latency, idle workers: median {median:.0f} ms, p95 {p95:.0f} ms")
        print(f"API submissions: {api_submit_rate():.0f} requests/s")
    finally:
        client.flushdb()


if __name__ == "__main__":
    main()
