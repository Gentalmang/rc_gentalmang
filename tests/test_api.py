"""API layer tests using an in-memory SQLite DB and mocked Redis."""

import json
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.models import Base, get_db
from app.main import app

TEST_DB_URL = "sqlite:///./test_notify.db"
engine = create_engine(TEST_DB_URL, connect_args={"check_same_thread": False})
TestSessionLocal = sessionmaker(bind=engine)


@pytest.fixture(autouse=True)
def setup_db():
    Base.metadata.create_all(bind=engine)
    yield
    Base.metadata.drop_all(bind=engine)


def override_db():
    db = TestSessionLocal()
    try:
        yield db
    finally:
        db.close()


app.dependency_overrides[get_db] = override_db


@pytest.fixture
def client():
    with patch("app.redis_queue.queue.enqueue", new_callable=AsyncMock):
        with TestClient(app) as c:
            yield c


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_submit_notification(client):
    r = client.post("/notifications", json={
        "target_url": "https://httpbin.org/post",
        "method": "POST",
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps({"event": "test"}),
    })
    assert r.status_code == 202
    data = r.json()
    assert data["status"] == "pending"


def test_get_job(client):
    r = client.post("/notifications", json={"target_url": "https://httpbin.org/post"})
    job_id = r.json()["id"]

    r2 = client.get(f"/notifications/{job_id}")
    assert r2.status_code == 200
    assert r2.json()["id"] == job_id


def test_get_job_not_found(client):
    r = client.get("/notifications/nonexistent-id")
    assert r.status_code == 404


def test_list_jobs(client):
    client.post("/notifications", json={"target_url": "https://httpbin.org/post"})
    client.post("/notifications", json={"target_url": "https://httpbin.org/get"})

    r = client.get("/notifications")
    assert r.status_code == 200
    assert len(r.json()) == 2


def test_stats(client):
    client.post("/notifications", json={"target_url": "https://httpbin.org/post"})
    r = client.get("/stats")
    assert r.status_code == 200
    data = r.json()
    assert data["total"] == 1
    assert data["pending"] == 1


def test_retry_non_dead_job_rejected(client):
    r = client.post("/notifications", json={"target_url": "https://httpbin.org/post"})
    job_id = r.json()["id"]
    r2 = client.post(f"/notifications/{job_id}/retry")
    assert r2.status_code == 409
