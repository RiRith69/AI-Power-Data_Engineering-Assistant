import os
import time
from types import SimpleNamespace

import pytest

from data_generator import connect
from spark.sink import transform, warehouse, write


def event(offset, op="c"):
    return SimpleNamespace(
        topic="hrm.public.leave_requests",
        partition=0,
        offset=offset,
        tombstone=False,
        op=op,
        origin="leave_requests",
        key={"leave_id": "2000000000"},
        after={
            "leave_id": "2000000000",
            "employee_id": "1",
            "start_date": "20100",
            "end_date": "20101",
            "leave_type": "annual",
            "approval_status": "pending",
        },
    )


def test_transform():
    assert transform(event(0))[2]["leave_days"] == 2
    assert transform(event(0, "d"))[2] is None
    with pytest.raises(ValueError):
        transform(event(0, "bad"))


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
def test_replay_and_reject():
    with warehouse() as db:
        try:
            ev = event(10**12)
            query = "SELECT approval_status,deleted FROM fact_leave WHERE leave_id=2000000000"
            assert write(db, [ev], 1) == 0
            change = event(ev.offset + 1, "u")
            change.after["approval_status"] = "approved"
            write(db, [change], 2)
            write(db, [ev], 1)
            assert db.execute(query).fetchall() == [("approved", False)]
            write(db, [event(ev.offset + 2, "d")], 3)
            assert db.execute(query).fetchone()[1]
            assert write(db, [event(ev.offset + 3, "unknown")], 4) == 1
            assert db.execute(
                "SELECT 1 FROM rejected_events WHERE kafka_offset=%s", (ev.offset + 3,)
            ).fetchone()
        finally:
            db.rollback()


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
def test_stream():
    with connect() as db:
        count = db.execute("SELECT count(*) FROM attendance").fetchone()[0]
        key = db.execute("""INSERT INTO leave_requests(employee_id,leave_type,start_date,end_date,approval_status)
          SELECT min(employee_id),'sick',current_date+555,current_date+555,'approved' FROM employees
          ON CONFLICT(employee_id,start_date) DO UPDATE SET approval_status='approved' RETURNING leave_id""").fetchone()[
            0
        ]
    for action, expected in (
        (None, ("approved", False)),
        ("update", ("rejected", False)),
        ("delete", ("rejected", True)),
    ):
        with connect() as db:
            if action == "update":
                db.execute(
                    "UPDATE leave_requests SET approval_status='rejected' WHERE leave_id=%s", (key,)
                )
            if action == "delete":
                db.execute("DELETE FROM leave_requests WHERE leave_id=%s", (key,))
        for _ in range(90):
            with warehouse() as db:
                actual = db.execute(
                    "SELECT approval_status,deleted FROM fact_leave WHERE leave_id=%s", (key,)
                ).fetchone()
                if (
                    actual == expected
                    and db.execute(
                        "SELECT count(*) FROM fact_attendance WHERE employee_key>0 AND department_key>0 AND schedule_key>0"
                    ).fetchone()[0]
                    >= count
                ):
                    break
            time.sleep(2)
        else:
            pytest.fail(f"Warehouse failed to converge: expected {expected}, observed {actual}")
