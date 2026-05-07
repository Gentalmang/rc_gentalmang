"""
Notification Service API
Author: Gentalmang (https://github.com/Gentalmang)
"""

import json
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import Depends, FastAPI, HTTPException
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.dashboard.router import router as dashboard_router
from app.models import JobStatus, NotificationJob, get_db, init_db
from app.redis_queue import queue
from app.schemas import JobResponse, NotificationRequest, StatsResponse


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield
    await queue.close()


app = FastAPI(
    title="Notification Service",
    description="Reliable HTTP notification relay.",
    version="1.0.0",
    lifespan=lifespan,
)
app.include_router(dashboard_router)


@app.post("/notifications", status_code=202, response_model=JobResponse)
async def submit_notification(
    req: NotificationRequest,
    db: Session = Depends(get_db),
):
    job = NotificationJob(
        id=str(uuid.uuid4()),
        target_url=str(req.target_url),
        method=req.method.upper(),
        headers=json.dumps(req.headers),
        body=req.body,
        created_at=datetime.now(timezone.utc),
        updated_at=datetime.now(timezone.utc),
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    await queue.enqueue(job.id)
    return job


@app.get("/notifications/{job_id}", response_model=JobResponse)
def get_job(job_id: str, db: Session = Depends(get_db)):
    job = db.query(NotificationJob).filter_by(id=job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.post("/notifications/{job_id}/retry", status_code=202)
async def retry_job(job_id: str, db: Session = Depends(get_db)):
    job = db.query(NotificationJob).filter_by(id=job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status not in (JobStatus.DEAD, JobStatus.FAILED):
        raise HTTPException(status_code=409, detail=f"Cannot retry job in status '{job.status}'")
    await queue.cancel_retry(job.id)
    job.status = JobStatus.PENDING
    job.attempt_count = 0
    job.last_error = None
    job.updated_at = datetime.now(timezone.utc)
    db.commit()
    await queue.enqueue(job.id)
    return {"job_id": job_id, "status": "re-enqueued"}


@app.get("/notifications", response_model=list[JobResponse])
def list_jobs(
    status: str | None = None,
    limit: int = 50,
    db: Session = Depends(get_db),
):
    q = db.query(NotificationJob).order_by(NotificationJob.created_at.desc())
    if status:
        try:
            q = q.filter(NotificationJob.status == JobStatus(status))
        except ValueError:
            raise HTTPException(status_code=400, detail=f"Invalid status: {status}")
    return q.limit(limit).all()


@app.get("/stats", response_model=StatsResponse)
def get_stats(db: Session = Depends(get_db)):
    rows = db.query(NotificationJob.status, func.count()).group_by(NotificationJob.status).all()
    counts = {r[0].value: r[1] for r in rows}
    total = sum(counts.values())
    done = counts.get("done", 0)
    return StatsResponse(
        total=total,
        pending=counts.get("pending", 0),
        delivering=counts.get("delivering", 0),
        done=done,
        failed=counts.get("failed", 0),
        dead=counts.get("dead", 0),
        success_rate=round(done / total * 100, 1) if total else 0.0,
    )


@app.get("/health")
def health():
    return {"status": "ok"}
