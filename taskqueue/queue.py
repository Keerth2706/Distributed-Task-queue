"""All Redis access lives here, so the API and worker never touch keys directly.

Redis layout:
    job:<id>        hash        everything known about one job
    queue:pending   sorted set  ids ready to run; lowest score runs first
    queue:delayed   sorted set  ids scheduled or awaiting retry; score = when due
    queue:dead      sorted set  ids that used up their attempts; score = when they died
    queue:running   sorted set  ids being worked on; score = when the lease expires
    queue:sequence  counter     arrival number, for FIFO within a priority

Status:  scheduled -> queued (if submitted to run later)
         queued -> running -> succeeded
                           -> retrying -> running -> ...
                           -> dead -> (manual requeue) -> queued

Leases: claiming a job gives a worker a time-limited lease and a one-off token.
Heartbeats extend the lease. If it expires, the worker is presumed dead and the
job is taken back. Only the holder of the current token can report a result.
"""

import json
import os
import random
import time
import uuid

import redis

QUEUE_KEY = "queue:pending"
DELAYED_KEY = "queue:delayed"
DEAD_KEY = "queue:dead"
SEQUENCE_KEY = "queue:sequence"
RUNNING_KEY = "queue:running"

# score = rank * PRIORITY_BAND + arrival number. The band is far larger than any
# arrival number, so priority always wins and ties run in arrival order.
PRIORITIES = {"high": 0, "normal": 1, "low": 2}
PRIORITY_BAND = 10**12
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_LEASE_SECONDS = 15.0

# Redis runs a script to completion before serving anyone else, so each script
# below happens as one step. (Job keys are built inside the scripts, which is
# fine on a single Redis server but would need changing for Redis Cluster.)

# Take back jobs whose lease expired, move due delayed jobs to pending, then take the
# most urgent job. KEYS: pending, delayed, sequence, running, dead.
# ARGV: now, worker id, band, lease seconds, lease token.
CLAIM_SCRIPT = """
local ranks = {high = 0, normal = 1, low = 2}
local function make_pending(id)
    local priority = redis.call('HGET', 'job:' .. id, 'priority')
    local score = ranks[priority] * tonumber(ARGV[3]) + redis.call('INCR', KEYS[3])
    redis.call('ZADD', KEYS[1], score, id)
    redis.call('HSET', 'job:' .. id, 'status', 'queued')
end

local expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', ARGV[1], 'LIMIT', 0, 100)
for _, id in ipairs(expired) do
    local key = 'job:' .. id
    redis.call('ZREM', KEYS[4], id)
    redis.call('HDEL', key, 'lease_token')
    redis.call('HSET', key, 'error', 'worker lost: lease expired')
    local tries = redis.call('HMGET', key, 'attempts', 'max_attempts')
    if tonumber(tries[1]) < tonumber(tries[2]) then
        make_pending(id)
    else
        -- A job that keeps killing its worker must not loop forever.
        redis.call('HSET', key, 'status', 'dead', 'finished_at', ARGV[1])
        redis.call('ZADD', KEYS[5], ARGV[1], id)
    end
end

local due = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1], 'LIMIT', 0, 100)
for _, id in ipairs(due) do
    redis.call('ZREM', KEYS[2], id)
    redis.call('HDEL', 'job:' .. id, 'retry_at')
    make_pending(id)
end

local popped = redis.call('ZPOPMIN', KEYS[1])
if #popped == 0 then return false end
local id = popped[1]
redis.call('HSET', 'job:' .. id, 'status', 'running', 'started_at', ARGV[1],
           'worker', ARGV[2], 'lease_token', ARGV[5])
redis.call('HINCRBY', 'job:' .. id, 'attempts', 1)
redis.call('ZADD', KEYS[4], tonumber(ARGV[1]) + tonumber(ARGV[4]), id)
return id
"""

# The next three scripts do nothing unless the caller still holds the lease.
# KEYS[1] is the job, KEYS[2] the running set; ARGV[1] the id, ARGV[2] the token.
OWNS_LEASE = """
if redis.call('HGET', KEYS[1], 'lease_token') ~= ARGV[2] then return 0 end
"""

# ARGV[3]: new lease expiry.
HEARTBEAT_SCRIPT = OWNS_LEASE + """
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
return 1
"""

# ARGV[3]: result, ARGV[4]: now.
SUCCEED_SCRIPT = OWNS_LEASE + """
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[1], 'lease_token', 'error')
redis.call('HSET', KEYS[1], 'status', 'succeeded', 'result', ARGV[3], 'finished_at', ARGV[4])
return 1
"""

# KEYS[3]: delayed, KEYS[4]: dead. ARGV[3]: error, ARGV[4]: now, ARGV[5]: retry time.
FAIL_SCRIPT = OWNS_LEASE + """
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[1], 'lease_token')
redis.call('HSET', KEYS[1], 'error', ARGV[3])
local tries = redis.call('HMGET', KEYS[1], 'attempts', 'max_attempts')
if tonumber(tries[1]) < tonumber(tries[2]) then
    redis.call('HSET', KEYS[1], 'status', 'retrying', 'retry_at', ARGV[5])
    redis.call('ZADD', KEYS[3], ARGV[5], ARGV[1])
    return 'retrying'
end
redis.call('HSET', KEYS[1], 'status', 'dead', 'finished_at', ARGV[4])
redis.call('ZADD', KEYS[4], ARGV[4], ARGV[1])
return 'dead'
"""

# Give a dead job a fresh set of attempts. Removing it from the dead set first
# means two simultaneous requeue requests cannot add it twice.
# KEYS: dead, pending, sequence, job. ARGV: job id, band.
REQUEUE_SCRIPT = """
if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return 0 end
local ranks = {high = 0, normal = 1, low = 2}
local priority = redis.call('HGET', KEYS[4], 'priority')
local score = ranks[priority] * tonumber(ARGV[2]) + redis.call('INCR', KEYS[3])
redis.call('HSET', KEYS[4], 'status', 'queued', 'attempts', 0)
redis.call('HDEL', KEYS[4], 'error', 'finished_at')
redis.call('ZADD', KEYS[2], score, ARGV[1])
return 1
"""


def connect() -> redis.Redis:
    url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    return redis.Redis.from_url(url, decode_responses=True)


def job_key(job_id: str) -> str:
    return f"job:{job_id}"


class JobQueue:
    def __init__(
        self,
        client: redis.Redis,
        retry_base: float = 2.0,
        retry_cap: float = 60.0,
        clock=time.time,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
    ):
        self.redis = client
        self.retry_base = retry_base
        self.retry_cap = retry_cap
        self.clock = clock  # tests replace this to skip waiting
        self.lease_seconds = lease_seconds
        self._heartbeat = client.register_script(HEARTBEAT_SCRIPT)
        self._succeed = client.register_script(SUCCEED_SCRIPT)
        self._fail = client.register_script(FAIL_SCRIPT)
        self._claim = client.register_script(CLAIM_SCRIPT)
        self._requeue = client.register_script(REQUEUE_SCRIPT)

    def enqueue(
        self,
        task: str,
        payload: dict,
        priority: str = "normal",
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        run_at: float | None = None,
    ) -> str:
        """Add a job. With run_at (Unix time) in the future, it waits until then."""
        job_id = uuid.uuid4().hex
        score = PRIORITIES[priority] * PRIORITY_BAND + self.redis.incr(SEQUENCE_KEY)
        now = self.clock()
        scheduled = run_at is not None and run_at > now
        # MULTI/EXEC: the job record and its queue entry are written together,
        # so a worker can never receive an id that has no record.
        with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(
                job_key(job_id),
                mapping={
                    "id": job_id,
                    "task": task,
                    "payload": json.dumps(payload),
                    "status": "scheduled" if scheduled else "queued",
                    "priority": priority,
                    "attempts": 0,
                    "max_attempts": max_attempts,
                    "created_at": now,
                },
            )
            if scheduled:
                pipe.hset(job_key(job_id), "run_at", run_at)
                pipe.zadd(DELAYED_KEY, {job_id: run_at})
            else:
                pipe.zadd(QUEUE_KEY, {job_id: score})
            pipe.execute()
        return job_id

    def claim(
        self, worker_id: str = "worker", timeout: float = 1, poll: float = 0.1
    ) -> dict | None:
        """Take the most urgent job and mark it running. None if nothing arrived."""
        # A script cannot block waiting for work, so an idle worker polls.
        deadline = time.monotonic() + timeout
        while True:
            job_id = self._claim(
                keys=[QUEUE_KEY, DELAYED_KEY, SEQUENCE_KEY, RUNNING_KEY, DEAD_KEY],
                args=[
                    self.clock(),
                    worker_id,
                    PRIORITY_BAND,
                    self.lease_seconds,
                    uuid.uuid4().hex,
                ],
            )
            if job_id:
                return self.get(job_id)
            if time.monotonic() >= deadline:
                return None
            time.sleep(poll)

    def heartbeat(self, job_id: str, token: str) -> bool:
        """Extend the lease. False if this worker no longer holds it."""
        return bool(
            self._heartbeat(
                keys=[job_key(job_id), RUNNING_KEY],
                args=[job_id, token, self.clock() + self.lease_seconds],
            )
        )

    def succeed(self, job_id: str, token: str, result) -> bool:
        """Record success. False (and nothing changes) if the lease was lost."""
        return bool(
            self._succeed(
                keys=[job_key(job_id), RUNNING_KEY],
                args=[job_id, token, json.dumps(result), self.clock()],
            )
        )

    def retry_delay(self, attempts: int) -> float:
        """Exponential backoff with jitter: about 2s, 4s, 8s ... up to the cap."""
        delay = min(self.retry_cap, self.retry_base * 2 ** (attempts - 1))
        # Jitter spreads out jobs that failed together, so they do not all come
        # back at the same instant and overload whatever just broke.
        return random.uniform(delay / 2, delay)

    def fail(self, job_id: str, token: str, error: str) -> str | None:
        """Record a failed attempt. Returns retrying or dead, None if the lease was lost."""
        attempts = int(self.redis.hget(job_key(job_id), "attempts"))
        now = self.clock()
        status = self._fail(
            keys=[job_key(job_id), RUNNING_KEY, DELAYED_KEY, DEAD_KEY],
            args=[job_id, token, error, now, now + self.retry_delay(attempts)],
        )
        return status or None

    def requeue(self, job_id: str) -> bool:
        """Send a dead job round again. False if it was not dead."""
        return bool(
            self._requeue(
                keys=[DEAD_KEY, QUEUE_KEY, SEQUENCE_KEY, job_key(job_id)],
                args=[job_id, PRIORITY_BAND],
            )
        )

    def dead_jobs(self, limit: int = 100) -> list[dict]:
        """Most recently dead first."""
        return [self.get(i) for i in self.redis.zrevrange(DEAD_KEY, 0, limit - 1)]

    def get(self, job_id: str) -> dict | None:
        job = self.redis.hgetall(job_key(job_id))
        if not job:
            return None
        job["payload"] = json.loads(job["payload"])
        if "result" in job:
            job["result"] = json.loads(job["result"])
        for field in ("attempts", "max_attempts"):
            if field in job:
                job[field] = int(job[field])
        for field in ("created_at", "started_at", "finished_at", "retry_at", "run_at"):
            if field in job:
                job[field] = float(job[field])
        return job
