"""Worker retry logic and delivery semantics tests."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.worker import _retry_delay, deliver
from app.models import NotificationJob, JobStatus


def make_job(**kwargs):
    defaults = dict(
        id="test-job",
        target_url="https://example.com/hook",
        method="POST",
        headers="{}",
        body="{}",
        attempt_count=0,
        status=JobStatus.PENDING,
    )
    defaults.update(kwargs)
    job = MagicMock(spec=NotificationJob)
    for k, v in defaults.items():
        setattr(job, k, v)
    return job


def test_retry_delay_exponential():
    assert _retry_delay(0) == 1.0
    assert _retry_delay(1) == 2.0
    assert _retry_delay(3) == 8.0


def test_retry_delay_capped():
    assert _retry_delay(100) == 86400  # 24h cap


@pytest.mark.asyncio
async def test_deliver_success():
    job = make_job()
    mock_resp = AsyncMock()
    mock_resp.status = 200
    mock_resp.text = AsyncMock(return_value="ok")
    mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
    mock_resp.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.request = MagicMock(return_value=mock_resp)

    success, error, status_code, _ = await deliver(job, mock_session)
    assert success is True
    assert error == ""


@pytest.mark.asyncio
async def test_deliver_permanent_4xx():
    job = make_job()
    mock_resp = AsyncMock()
    mock_resp.status = 404
    mock_resp.text = AsyncMock(return_value="not found")
    mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
    mock_resp.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.request = MagicMock(return_value=mock_resp)

    success, error, status_code, _ = await deliver(job, mock_session)
    assert success is False
    assert "Permanent" in error
    assert status_code == 404


@pytest.mark.asyncio
async def test_deliver_retryable_5xx():
    job = make_job()
    mock_resp = AsyncMock()
    mock_resp.status = 503
    mock_resp.text = AsyncMock(return_value="service unavailable")
    mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
    mock_resp.__aexit__ = AsyncMock(return_value=False)

    mock_session = MagicMock()
    mock_session.request = MagicMock(return_value=mock_resp)

    success, error, status_code, _ = await deliver(job, mock_session)
    assert success is False
    assert "Permanent" not in error
    assert status_code == 503
