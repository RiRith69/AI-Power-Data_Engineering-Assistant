"""One committed business event per tick. Retry transient connection failures."""

import logging
import os
import random
import time
from datetime import datetime, timedelta

import psycopg

from data_generator import connect
from data_generator.generate_initial_data import TZ, business_days


def tick(db, action=None):
    today = datetime.now(TZ).date()
    emp = db.execute(
        "SELECT employee_id FROM employees WHERE employment_status='active' ORDER BY random() LIMIT 1"
    ).fetchone()
    if not emp:
        raise RuntimeError("Seed employees before starting the generator")
    eid = emp[0]
    action = action or random.choice(
        ["leave", "approve", "cancel", "attendance", "attendance", "schedule", "transfer"]
    )
    if action in ("approve", "cancel"):
        verb = "DELETE FROM" if action == "cancel" else "UPDATE"
        change = "" if action == "cancel" else " SET approval_status='approved'"
        if db.execute(
            f"""{verb} leave_requests{change} WHERE leave_id=(
            SELECT leave_id FROM leave_requests WHERE approval_status='pending'
            AND start_date>=%s ORDER BY leave_id LIMIT 1 FOR UPDATE SKIP LOCKED)""",
            (today,),
        ).rowcount:
            return action
    if action == "attendance":
        # Create today's shift and time sheet once, then allow corrections.
        if (
            today.weekday() < 5
            and not db.execute(
                """SELECT 1 FROM holidays WHERE holiday_date=%s
            UNION ALL SELECT 1 FROM leave_requests WHERE employee_id=%s AND %s BETWEEN start_date AND end_date
            AND approval_status='approved'""",
                (today, eid, today),
            ).fetchone()
        ):
            now = datetime.now(TZ)
            if now.hour >= 9:
                db.execute(
                    """INSERT INTO work_schedules(employee_id,work_date,start_time,end_time)
                    VALUES (%s,%s,'09:00','17:00') ON CONFLICT DO NOTHING""",
                    (eid, today),
                )
                arrival = now.replace(hour=9, minute=0, second=0, microsecond=0)
                if db.execute(
                    """INSERT INTO attendance(employee_id,attendance_date,check_in,check_out,attendance_status)
                    VALUES (%s,%s,%s,%s,'present') ON CONFLICT(employee_id,attendance_date)
                    DO UPDATE SET check_out=excluded.check_out
                    WHERE attendance.check_in IS NOT NULL AND attendance.check_out IS NULL
                    AND excluded.check_out IS NOT NULL""",
                    (eid, today, arrival, arrival + timedelta(hours=8) if now.hour >= 17 else None),
                ).rowcount:
                    return action
        # Correct historical time sheets even outside business hours.
        if db.execute(
            """UPDATE attendance SET check_out=check_out+
                CASE WHEN mod(extract(minute from check_out)::int,2)=0
                     THEN interval '1 minute' ELSE interval '-1 minute' END
                WHERE attendance_id=(SELECT attendance_id FROM attendance
                WHERE employee_id=%s AND check_out-check_in>interval '1 minute'
                ORDER BY random() LIMIT 1)""",
            (eid,),
        ).rowcount:
            return action
    if action == "transfer":
        db.execute(
            """UPDATE employees SET department_id=(SELECT department_id FROM departments
                    WHERE department_id<>employees.department_id ORDER BY random() LIMIT 1)
                    WHERE employee_id=%s""",
            (eid,),
        )
        return action
    holidays = {r[0] for r in db.execute("SELECT holiday_date FROM holidays")}
    future = list(business_days(today + timedelta(days=1), today + timedelta(days=90), holidays))
    existing = {
        r[0]
        for r in db.execute(
            "SELECT start_date FROM leave_requests WHERE employee_id=%s AND start_date>%s",
            (eid, today),
        )
    }
    available = [d for d in future if d not in existing]
    if not available:
        action = "schedule"
    day = random.choice(available or future)
    if (
        action != "schedule"
        and db.execute(
            """INSERT INTO leave_requests(employee_id,leave_type,
        start_date,end_date,reason,approval_status) VALUES (%s,'annual',%s,%s,'Personal','pending')
        ON CONFLICT DO NOTHING""",
            (eid, day, day),
        ).rowcount
    ):
        return "leave"
    db.execute(
        """INSERT INTO work_schedules(employee_id,work_date,start_time,end_time)
        VALUES (%s,%s,'09:00','17:00') ON CONFLICT(employee_id,work_date) DO UPDATE
        SET start_time=CASE WHEN work_schedules.start_time='09:00' THEN time '08:00' ELSE time '09:00' END""",
        (eid, day),
    )
    return "schedule"


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    seconds = float(os.getenv("EVENT_SECONDS", "5"))
    if not 0.2 <= seconds <= 3600:
        raise ValueError("EVENT_SECONDS must be between 0.2 and 3600")
    while True:
        try:
            with connect() as db:
                event = tick(db)
            logging.info("Committed %s", event)
        except psycopg.OperationalError:
            logging.warning("Source unavailable, retrying")
            time.sleep(5)
        time.sleep(seconds)
