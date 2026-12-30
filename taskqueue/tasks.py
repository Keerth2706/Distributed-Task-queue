"""The work a job can do. Each task takes the payload and returns a JSON-able result."""

import random
import time


def echo(payload: dict):
    return payload


def sleep(payload: dict):
    seconds = float(payload.get("seconds", 1))
    time.sleep(seconds)
    return {"slept": seconds}


def fail(payload: dict):
    raise RuntimeError(payload.get("message", "task failed on purpose"))


def flaky(payload: dict):
    """Fails some of the time, to watch retries succeed."""
    if random.random() < float(payload.get("fail_rate", 0.5)):
        raise ConnectionError("temporary failure")
    return {"ok": True}


TASKS = {"echo": echo, "sleep": sleep, "fail": fail, "flaky": flaky}
