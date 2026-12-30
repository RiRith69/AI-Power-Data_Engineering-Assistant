import os
from datetime import date

import psycopg
import pytest

from data_generator import connect
from data_generator.generate_initial_data import business_days, seed
from data_generator.stream_generator import tick


def test_calendar():
    assert list(business_days(date(2026, 1, 1), date(2026, 1, 6), {date(2026, 1, 1)})) == [
        date(2026, 1, 2),
        date(2026, 1, 5),
    ]


@pytest.fixture
def source():
    if os.getenv("TEST_PROJECT") != "hrmtest":
        pytest.skip("requires isolated hrmtest database")
    with connect() as db:
        try:
            yield db
        finally:
            db.rollback()


@pytest.mark.live
def test_history(source):
    assert source.execute("SHOW wal_level").fetchone()[0] == "logical"
    assert source.execute("SELECT count(*) FROM employees").fetchone()[0] == int(
        os.environ["EMPLOYEES"]
    )
    assert not seed(source, 5, 30, 22)
    assert source.execute("SELECT count(*) FROM attendance").fetchone()[0] > 0
    assert not source.execute("""SELECT 1 FROM attendance a JOIN employees e USING(employee_id)
        LEFT JOIN holidays h ON h.holiday_date=a.attendance_date
        LEFT JOIN leave_requests l ON l.employee_id=a.employee_id AND a.attendance_date BETWEEN l.start_date AND l.end_date
        WHERE a.attendance_date<e.hire_date OR h.holiday_id IS NOT NULL OR l.approval_status='approved'""").fetchone()
    for action in ("attendance", "transfer", "schedule", "leave", "cancel", "leave", "approve"):
        assert tick(source, action) == action


@pytest.mark.live
@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE employees SET department_id=-1",
        "UPDATE employees SET email='same@example.org'",
        "UPDATE attendance SET check_out=check_in-interval '1 day' WHERE check_in IS NOT NULL",
        "UPDATE leave_requests SET end_date=start_date-1",
        "INSERT INTO attendance(employee_id,attendance_date,attendance_status) SELECT employee_id,attendance_date,'absent' FROM attendance LIMIT 1",
    ],
)
def test_constraints(source, statement):
    with pytest.raises(psycopg.IntegrityError):
        source.execute(statement)


@pytest.mark.live
def test_readonly(source):
    with connect("monitor") as db:
        assert db.execute("SELECT 1 FROM employees LIMIT 1").fetchone()
        with pytest.raises(
            (psycopg.errors.ReadOnlySqlTransaction, psycopg.errors.InsufficientPrivilege)
        ):
            db.execute("DELETE FROM employees WHERE false")


@pytest.mark.live
def test_holiday_blocks_attendance(source, monkeypatch):
    from datetime import datetime
    from data_generator import stream_generator

    class HolidayClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2040, 1, 2, 18, tzinfo=tz)

    monkeypatch.setattr(stream_generator, "datetime", HolidayClock)
    source.execute("""INSERT INTO holidays(holiday_date, holiday_name)
        VALUES ('2040-01-02','Regression holiday') ON CONFLICT DO NOTHING""")
    tick(source, "attendance")
    assert not source.execute(
        "SELECT 1 FROM attendance WHERE attendance_date='2040-01-02'"
    ).fetchone()
    HolidayClock.now = classmethod(lambda cls, tz=None: cls(2040, 1, 3, 18, tzinfo=tz))
    tick(source, "attendance")
    assert source.execute("SELECT 1 FROM attendance WHERE attendance_date='2040-01-03'").fetchone()
