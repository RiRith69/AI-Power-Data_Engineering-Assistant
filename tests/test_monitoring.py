import os

import pytest

from monitoring import services as m
from monitoring.postgres import database_health, tables


def test_disallowed():
    assert tables("warehouse", "employees; DROP TABLE employees")["status"] == "invalid"
    assert database_health("other")["status"] == "unavailable"


def test_unavailable(monkeypatch):
    monkeypatch.setenv("MONITOR_PASSWORD", "incorrect-secret")
    result = database_health("warehouse")
    assert result["status"] == "unavailable" and "incorrect-secret" not in str(result)


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
def test_live():
    result = m.overview()
    assert result["status"] == "healthy", result["problems"]
    checks = result["checks"]
    assert len(checks["lag"]["spark_backlog"]) == 6
    assert checks["spark"]["progress"]
    assert len(checks["freshness"]["tables"]) == 6
    assert checks["source"]["read_only"]
    assert checks["warehouse"]["read_only"]
