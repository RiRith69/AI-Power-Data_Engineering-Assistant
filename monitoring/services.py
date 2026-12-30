import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from debezium import TOPICS
from monitoring import probe
from monitoring.postgres import connection, database_health, quality, tables

BROKER = {"bootstrap.servers": "kafka:29092", "socket.timeout.ms": 3500, "log_level": 0}


@probe
def debezium():
    info = (
        httpx.get("http://connect:8083/connectors/hrm-source/status", timeout=4)
        .raise_for_status()
        .json()
    )
    states = [t["state"] for t in info["tasks"]]
    state = info["connector"]["state"]
    errors = []
    for item in [info["connector"], *info["tasks"]]:
        if item.get("trace"):
            errors.extend(re.findall(r"\b[A-Za-z]+(?:Exception|Error)\b", item["trace"])[:3])
    return {
        "connector": state,
        "tasks": states,
        "errors": errors,
        "status": "healthy" if states == ["RUNNING"] and state == "RUNNING" else "failed",
    }


@probe
def spark():
    snapshot = json.loads(Path("/state/status.json").read_text())
    age = round(time.time() - snapshot["heartbeat"], 1)
    return {
        "status": "healthy" if snapshot["active"] and 0 <= age < 20 else "failed",
        "heartbeat_age_seconds": age,
        "query": snapshot.get("status"),
        "progress": snapshot.get("progress"),
        "error": snapshot.get("error"),
    }


@probe
def kafka():
    client = Consumer(
        {
            **BROKER,
            "group.id": "hrm-observer",
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
        }
    )
    try:
        metadata = client.list_topics(timeout=4).topics
        missing = [
            t
            for t in TOPICS
            if t not in metadata or metadata[t].error or len(metadata[t].partitions) != 1
        ]
        parts = [TopicPartition(t, 0) for t in TOPICS if t not in missing]

        def sample():
            return {p.topic: client.get_watermark_offsets(p, timeout=3)[1] for p in parts}

        first = sample()
        time.sleep(1)
        ends = sample()
        return {
            "status": "failed" if missing else "healthy",
            "missing_or_invalid": missing,
            "topics": [
                {"topic": t, "end_offset": v, "events_in_sample": v - first[t]}
                for t, v in ends.items()
            ],
        }
    finally:
        client.close()


@probe
def lag(snapshot=None):
    snapshot = snapshot or kafka()
    if "topics" not in snapshot:
        return snapshot
    with connection("warehouse") as db:
        offsets = dict(db.execute("SELECT topic,next_offset FROM stream_offsets"))
    admin = AdminClient(BROKER)
    group_info = admin.list_consumer_groups(request_timeout=4).result(timeout=5)
    groups = [
        {"name": g.group_id, "state": str(g.state)}
        for g in group_info.valid
        if g.group_id == "hrm-connect" or g.group_id.startswith("spark-kafka-source-")
    ]
    backlog = {
        t["topic"]: max(0, t["end_offset"] - offsets[t["topic"]]) if t["topic"] in offsets else None
        for t in snapshot["topics"]
    }
    return {
        "groups": groups,
        "spark_backlog": backlog,
        "group_errors": [e.name() for e in group_info.errors],
        "status": "degraded"
        if len(backlog) != 6
        or None in backlog.values()
        or group_info.errors
        or any(v > 1000 for v in backlog.values())
        else "healthy",
    }


@probe
def recent_errors():
    with connection("warehouse") as db:
        records = db.execute("""SELECT topic,kafka_offset,reason,received_at FROM rejected_events
            ORDER BY received_at DESC LIMIT 10""").fetchall()
    history = Path("/state/errors.json")
    return {
        "spark_errors": json.loads(history.read_text()) if history.exists() else [],
        "rejected": [
            {"topic": t, "offset": o, "reason": r, "time": ts.isoformat()}
            for t, o, r, ts in records
        ],
    }


def overview():
    jobs = {
        "source": lambda: database_health("source"),
        "warehouse": lambda: database_health("warehouse"),
        "debezium": debezium,
        "kafka": kafka,
        "spark": spark,
        "freshness": tables,
        "source_quality": lambda: quality("source"),
        "warehouse_quality": quality,
        "errors": recent_errors,
    }
    with ThreadPoolExecutor(max_workers=7) as pool:
        pending = {key: pool.submit(fn) for key, fn in jobs.items()}
        checks = {key: f.result() for key, f in pending.items()}
    checks["lag"] = lag(checks["kafka"])
    problems = [k for k, v in checks.items() if v["status"] != "healthy"]
    if checks["source"].get("cdc_active") is False:
        problems.append("inactive replication slot")
    return {"status": "degraded" if problems else "healthy", "problems": problems, "checks": checks}


def errors():
    report = overview()
    return {
        "status": report["status"],
        "problems": report["problems"],
        "details": {
            k: v for k, v in report["checks"].items() if k == "errors" or v["status"] != "healthy"
        },
    }


if __name__ == "__main__":
    print(json.dumps(overview(), indent=2))
