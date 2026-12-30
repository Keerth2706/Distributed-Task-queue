import logging
import os
import socket
import threading
from contextlib import contextmanager

from .queue import DEFAULT_LEASE_SECONDS, JobQueue, connect
from .tasks import TASKS

log = logging.getLogger("worker")


@contextmanager
def heartbeats(queue: JobQueue, job_id: str, token: str):
    """Keep the lease alive from a background thread while the task runs."""
    done = threading.Event()

    def beat():
        while not done.wait(queue.lease_seconds / 3):
            try:
                if not queue.heartbeat(job_id, token):
                    return
            except Exception as exc:  # try again at the next beat
                log.warning("heartbeat for %s failed: %s", job_id, exc)

    thread = threading.Thread(target=beat, daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()


def run_one(queue: JobQueue, worker_id: str = "worker", timeout: float = 1) -> bool:
    """Claim and run at most one job. Returns False if the queue was empty."""
    job = queue.claim(worker_id, timeout)
    if job is None:
        return False
    log.info(
        "running %s (%s) attempt %d/%d",
        job["id"], job["task"], job["attempts"], job["max_attempts"],
    )
    job_id, token = job["id"], job["lease_token"]
    try:
        with heartbeats(queue, job_id, token):
            result = TASKS[job["task"]](job["payload"])
    except Exception as exc:  # a bad job must not take the worker down
        status = queue.fail(job_id, token, f"{type(exc).__name__}: {exc}")
        if status:
            log.warning("failed %s, now %s: %s", job_id, status, exc)
        else:
            log.warning("lost the lease on %s, failure ignored", job_id)
    else:
        if queue.succeed(job_id, token, result):
            log.info("succeeded %s", job_id)
        else:
            log.warning("lost the lease on %s, result discarded", job_id)
    return True


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    lease = float(os.getenv("LEASE_SECONDS", DEFAULT_LEASE_SECONDS))
    queue = JobQueue(connect(), lease_seconds=lease)
    worker_id = f"{socket.gethostname()}:{os.getpid()}"
    log.info("worker %s started", worker_id)
    try:
        while True:
            run_one(queue, worker_id)
    except KeyboardInterrupt:
        log.info("worker stopped")


if __name__ == "__main__":
    main()
