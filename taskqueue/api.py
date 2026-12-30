from typing import Literal

from fastapi import Depends, FastAPI, HTTPException
from pydantic import AwareDatetime, BaseModel, Field, model_validator

from .queue import DEFAULT_MAX_ATTEMPTS, JobQueue, connect
from .tasks import TASKS

app = FastAPI(title="Task Queue")
_queue = JobQueue(connect())


def get_queue() -> JobQueue:
    return _queue


class JobRequest(BaseModel):
    task: str
    payload: dict = Field(default_factory=dict)
    priority: Literal["high", "normal", "low"] = "normal"
    max_attempts: int = Field(DEFAULT_MAX_ATTEMPTS, ge=1, le=10)
    # To run later, give one of these. run_at must include a time zone.
    delay_seconds: float | None = Field(None, ge=0, le=365 * 24 * 3600)
    run_at: AwareDatetime | None = None

    @model_validator(mode="after")
    def only_one_schedule(self):
        if self.delay_seconds is not None and self.run_at is not None:
            raise ValueError("give delay_seconds or run_at, not both")
        return self


@app.post("/jobs", status_code=202)
def submit_job(request: JobRequest, queue: JobQueue = Depends(get_queue)):
    if request.task not in TASKS:
        raise HTTPException(400, f"unknown task '{request.task}'")
    run_at = None
    if request.run_at is not None:
        run_at = request.run_at.timestamp()
    elif request.delay_seconds is not None:
        run_at = queue.clock() + request.delay_seconds
    job_id = queue.enqueue(
        request.task, request.payload, request.priority, request.max_attempts, run_at
    )
    return {"id": job_id, "status": queue.get(job_id)["status"]}


@app.get("/dead")
def dead_jobs(queue: JobQueue = Depends(get_queue)):
    return queue.dead_jobs()


@app.post("/jobs/{job_id}/requeue", status_code=202)
def requeue_job(job_id: str, queue: JobQueue = Depends(get_queue)):
    if queue.get(job_id) is None:
        raise HTTPException(404, "job not found")
    if not queue.requeue(job_id):
        raise HTTPException(409, "only dead jobs can be requeued")
    return {"id": job_id, "status": "queued"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str, queue: JobQueue = Depends(get_queue)):
    job = queue.get(job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    job.pop("lease_token", None)  # internal to the worker that holds the job
    return job
