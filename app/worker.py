"""Async delivery worker with exponential backoff."""

import asyncio
import json
import logging
from datetime import datetime, timezone

import aiohttp

from app.config import settings
from app.models import JobStatus, NotificationJob, SessionLocal, init_db
from app.redis_queue import queue

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


def _retry_delay(attempt: int) -> float:
    """Exponential backoff: 1s, 2s, 4s, … capped at 24h."""
    delay = settings.base_retry_delay * (2 ** attempt)
    return min(delay, settings.max_retry_delay)


async def deliver(job: NotificationJob, session: aiohttp.ClientSession) -> tuple[bool, str, int | None]:
    """Returns (success, error_msg, status_code)."""
    try:
        headers = json.loads(job.headers or "{}")
        async with session.request(
            method=job.method,
            url=job.target_url,
            headers=headers,
            data=job.body,
            timeout=aiohttp.ClientTimeout(total=30),
        ) as resp:
            body = await resp.text()
            if resp.status < 400:
                return True, "", resp.status
            # 4xx (except 429) = permanent failure, no retry
            if 400 <= resp.status < 500 and resp.status != 429:
                return False, f"Permanent HTTP {resp.status}: {body[:200]}", resp.status
            return False, f"HTTP {resp.status}: {body[:200]}", resp.status
    except asyncio.TimeoutError:
        return False, "Request timed out after 30s", None
    except Exception as e:
        return False, str(e), None


async def process_job(job_id: str, http_session: aiohttp.ClientSession):
    db = SessionLocal()
    try:
        job = db.query(NotificationJob).filter_by(id=job_id).first()
        if not job or job.status in (JobStatus.DONE, JobStatus.DEAD, JobStatus.DELIVERING):
            return

        job.status = JobStatus.DELIVERING
        job.attempt_count += 1
        job.updated_at = datetime.now(timezone.utc)
        db.commit()

        success, error, status_code = await deliver(job, http_session)

        if success:
            job.status = JobStatus.DONE
            job.last_error = None
            log.info("job=%s delivered to %s", job_id, job.target_url)
        else:
            job.last_error = error
            is_permanent = (
                status_code is not None
                and 400 <= status_code < 500
                and status_code != 429
            )
            if is_permanent or job.attempt_count >= settings.max_attempts:
                job.status = JobStatus.DEAD
                log.warning("job=%s dead after %d attempts: %s", job_id, job.attempt_count, error)
            else:
                delay = _retry_delay(job.attempt_count)
                job.status = JobStatus.FAILED
                job.next_retry_at = datetime.now(timezone.utc).replace(microsecond=0)
                await queue.schedule_retry(job_id, delay)
                log.info("job=%s retry #%d in %.0fs", job_id, job.attempt_count, delay)

        job.updated_at = datetime.now(timezone.utc)
        db.commit()
    finally:
        db.close()


async def retry_scheduler():
    """Move due retry jobs back onto the main queue."""
    while True:
        try:
            due = await queue.pop_due_retries()
            for job_id in due:
                await queue.enqueue(job_id)
                log.debug("re-enqueued retry job=%s", job_id)
        except Exception as e:
            log.error("retry scheduler error: %s", e)
        await asyncio.sleep(5)


async def main():
    init_db()
    log.info("Worker started")
    async with aiohttp.ClientSession() as http_session:
        asyncio.create_task(retry_scheduler())
        while True:
            try:
                job_id = await queue.dequeue(timeout=5)
                if job_id:
                    asyncio.create_task(process_job(job_id, http_session))
            except Exception as e:
                log.error("worker loop error: %s", e)
                await asyncio.sleep(1)


if __name__ == "__main__":
    asyncio.run(main())
