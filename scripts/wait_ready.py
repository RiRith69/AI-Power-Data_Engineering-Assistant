"""Wait for the six initial topics and the warehouse to converge before tests."""

import time

from monitoring.postgres import tables
from monitoring.services import overview

if __name__ == "__main__":
    for _ in range(60):
        report = overview()
        checks = report["checks"]
        counts = {r["table"]: r["rows"] for r in checks["freshness"].get("tables", [])}
        source = tables("source", "attendance").get("tables")
        backlog = checks["lag"].get("spark_backlog", {})
        if (
            report["status"] == "healthy"
            and source
            and counts.get("fact_attendance", 0) >= source[0]["rows"] > 0
            and checks["spark"].get("progress")
            and sum(backlog.values()) < 20
        ):
            print("Pipeline ready. Attendance rows", counts["fact_attendance"])
            break
        print("Waiting for snapshot or service recovery", report["problems"])
        time.sleep(4)
    else:
        raise SystemExit("Pipeline failed to become ready. Check Compose logs.")
