"""Failure injection is confined to pytest or the explicitly isolated hrmtest stack."""

import asyncio
import os
import time

import httpx
import pytest

from ai_assistant import mcp_client
from data_generator import connect
from monitoring import services as services
from monitoring.postgres import quality

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="test stack only"),
]


def test_missing_topic(monkeypatch):
    missing = "hrm.public.nonexistent"
    monkeypatch.setattr(services, "TOPICS", [*services.TOPICS, missing])
    result = services.kafka()
    assert result["status"] == "failed" and missing in result["missing_or_invalid"]


def test_quality_violation():
    with connect() as db:
        old = db.execute("SELECT hire_date FROM employees WHERE employee_id=1").fetchone()[0]
        db.execute("UPDATE employees SET hire_date=current_date+1 WHERE employee_id=1")
    try:
        report = quality("source")
        assert (
            report["status"] == "degraded" and report["checks"]["invalid_attendance"]["count"] > 0
        )
    finally:
        with connect() as db:
            db.execute("UPDATE employees SET hire_date=%s WHERE employee_id=1", (old,))
    assert quality("source")["status"] == "healthy"


async def connector_check():
    base = "http://connect:8083/connectors/hrm-source"
    async with mcp_client.session() as client, httpx.AsyncClient(timeout=10) as api:
        try:
            (await api.put(base + "/pause")).raise_for_status()
            for _ in range(30):
                data = await mcp_client.execute(client, "get_debezium_status", {})
                if data.get("connector") == "PAUSED":
                    assert data["status"] == "failed"
                    break
                await asyncio.sleep(1)
            else:
                pytest.fail("MCP did not report paused CDC")
        finally:
            (await api.put(base + "/resume")).raise_for_status()
    for _ in range(40):
        if services.debezium()["status"] == "healthy":
            return
        time.sleep(1)
    pytest.fail("Connector failed to recover")


def test_pause_resume():
    asyncio.run(connector_check())


def test_stale_spark(monkeypatch, tmp_path):
    from pathlib import Path

    file = tmp_path / "stale.json"
    file.write_text('{"active":true,"heartbeat":0}')
    monkeypatch.setattr(services, "Path", lambda _: Path(file))
    assert services.spark()["status"] == "failed"
