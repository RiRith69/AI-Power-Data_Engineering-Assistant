import json
import os
import time
import uuid

import httpx
import pytest

from data_generator import connect
from debezium import TOPICS


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
def test_kafka_changes():
    from confluent_kafka import Consumer, TopicPartition

    status = httpx.get("http://connect:8083/connectors/hrm-source/status").json()
    assert status["tasks"][0]["state"] == "RUNNING"
    consumer = Consumer(
        {
            "bootstrap.servers": "kafka:29092",
            "group.id": str(uuid.uuid4()),
            "enable.auto.commit": False,
        }
    )
    try:
        deadline = time.monotonic() + 90
        while set(TOPICS) - set(consumer.list_topics(timeout=10).topics):
            assert time.monotonic() < deadline
            time.sleep(1)
        topic = "hrm.public.leave_requests"
        part = TopicPartition(topic, 0)
        part.offset = consumer.get_watermark_offsets(part, timeout=8)[1]
        consumer.assign([part])
        with connect() as db:
            key = db.execute("""INSERT INTO leave_requests(employee_id,leave_type,start_date,end_date,approval_status)
                SELECT min(employee_id),'annual',current_date+365,current_date+365,'pending' FROM employees
                RETURNING leave_id""").fetchone()[0]
            db.execute(
                "UPDATE leave_requests SET approval_status='rejected' WHERE leave_id=%s", (key,)
            )
            db.execute("DELETE FROM leave_requests WHERE leave_id=%s", (key,))
        events = []
        while time.monotonic() < deadline and len(events) < 3:
            m = consumer.poll(1)
            if m and not m.error() and m.value() and json.loads(m.key())["leave_id"] == key:
                msg = json.loads(m.value())
                assert msg["source"]["lsn"]
                events.append(msg["op"])
        assert events == ["c", "u", "d"]
    finally:
        consumer.close()
