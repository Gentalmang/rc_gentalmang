from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.models import JobStatus, NotificationJob, get_db
from app.redis_queue import queue

router = APIRouter(prefix="/dashboard", tags=["dashboard"])
templates = Jinja2Templates(directory="app/dashboard/templates")


@router.get("/", response_class=HTMLResponse)
async def dashboard(
    request: Request,
    status: str | None = None,
    db: Session = Depends(get_db),
):
    q = db.query(NotificationJob).order_by(NotificationJob.created_at.desc())
    if status:
        q = q.filter(NotificationJob.status == JobStatus(status))
    jobs = q.limit(100).all()

    rows = db.query(NotificationJob.status, func.count()).group_by(NotificationJob.status).all()
    counts = {r[0].value: r[1] for r in rows}
    total = sum(counts.values())
    done = counts.get("done", 0)
    stats = {
        "total": total,
        "pending": counts.get("pending", 0),
        "delivering": counts.get("delivering", 0),
        "done": done,
        "failed": counts.get("failed", 0),
        "dead": counts.get("dead", 0),
        "success_rate": round(done / total * 100, 1) if total else 0,
    }

    return templates.TemplateResponse("dashboard.html", {
        "request": request,
        "jobs": jobs,
        "stats": stats,
        "current_status": status,
    })


@router.post("/{job_id}/retry")
async def dashboard_retry(job_id: str, db: Session = Depends(get_db)):
    job = db.query(NotificationJob).filter_by(id=job_id).first()
    if job and job.status in (JobStatus.DEAD, JobStatus.FAILED):
        await queue.cancel_retry(job.id)
        job.status = JobStatus.PENDING
        job.attempt_count = 0
        job.last_error = None
        job.updated_at = datetime.now(timezone.utc)
        db.commit()
        await queue.enqueue(job.id)
    return RedirectResponse(url="/dashboard/", status_code=303)
