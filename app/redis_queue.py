import time

import redis.asyncio as aioredis

from app.config import settings

QUEUE_KEY = "notify:queue"
RETRY_ZSET_KEY = "notify:retry"


class NotificationQueue:
    def __init__(self):
        self._client: aioredis.Redis | None = None

    async def client(self) -> aioredis.Redis:
        if self._client is None:
            self._client = await aioredis.from_url(settings.redis_url, decode_responses=True)
        return self._client

    async def enqueue(self, job_id: str):
        r = await self.client()
        await r.lpush(QUEUE_KEY, job_id)

    async def dequeue(self, timeout: int = 5) -> str | None:
        r = await self.client()
        result = await r.brpop(QUEUE_KEY, timeout=timeout)
        if result:
            return result[1]
        return None

    async def schedule_retry(self, job_id: str, delay_seconds: float):
        r = await self.client()
        score = time.time() + delay_seconds
        await r.zadd(RETRY_ZSET_KEY, {job_id: score})

    async def cancel_retry(self, job_id: str):
        """Remove a job from the retry schedule (e.g. on manual retry)."""
        r = await self.client()
        await r.zrem(RETRY_ZSET_KEY, job_id)

    async def pop_due_retries(self) -> list[str]:
        r = await self.client()
        now = time.time()
        # Atomically fetch and remove all jobs due now
        pipe = r.pipeline()
        await pipe.zrangebyscore(RETRY_ZSET_KEY, "-inf", now)
        await pipe.zremrangebyscore(RETRY_ZSET_KEY, "-inf", now)
        results = await pipe.execute()
        return results[0] if results[0] else []

    async def close(self):
        if self._client:
            await self._client.aclose()


queue = NotificationQueue()
