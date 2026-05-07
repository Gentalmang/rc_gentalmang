from datetime import datetime

from pydantic import BaseModel, HttpUrl


class NotificationRequest(BaseModel):
    target_url: HttpUrl
    method: str = "POST"
    headers: dict[str, str] = {}
    body: str = ""


class JobResponse(BaseModel):
    id: str
    target_url: str
    method: str
    status: str
    attempt_count: int
    next_retry_at: datetime | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class StatsResponse(BaseModel):
    total: int
    pending: int
    delivering: int
    done: int
    failed: int
    dead: int
    success_rate: float
