from datetime import datetime, timezone
from enum import Enum as PyEnum

from sqlalchemy import (
    Column, DateTime, Enum, Integer, String, Text, create_engine
)
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from app.config import settings


class JobStatus(str, PyEnum):
    PENDING = "pending"
    DELIVERING = "delivering"
    DONE = "done"
    FAILED = "failed"   # transient failure, will retry
    DEAD = "dead"       # exhausted retries


class Base(DeclarativeBase):
    pass


class NotificationJob(Base):
    __tablename__ = "notification_jobs"

    id = Column(String, primary_key=True)
    target_url = Column(String, nullable=False)
    method = Column(String, default="POST")
    headers = Column(Text, default="{}")
    body = Column(Text, default="")
    status = Column(Enum(JobStatus), default=JobStatus.PENDING, index=True)
    attempt_count = Column(Integer, default=0)
    next_retry_at = Column(DateTime(timezone=True), nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc),
                        onupdate=lambda: datetime.now(timezone.utc))


engine = create_engine(settings.database_url)
SessionLocal = sessionmaker(bind=engine)


def init_db():
    Base.metadata.create_all(bind=engine)


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
