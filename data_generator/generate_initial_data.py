"""Seed all tables in one transaction. Dates follow the Bangkok business calendar."""

import os
from datetime import datetime, time, timedelta
from random import Random
from zoneinfo import ZoneInfo

from faker import Faker

from data_generator import connect

TZ = ZoneInfo("Asia/Bangkok")
TEAMS = [
    "Engineering",
    "Finance",
    "Operations",
    "Marketing",
    "Sales",
    "Support",
    "People",
    "Design",
    "Legal",
    "Procurement",
]


def business_days(start, end, holidays):
    while start < end:
        if start.weekday() < 5 and start not in holidays:
            yield start
        start += timedelta(days=1)


def seed(db, count, days, seed_number):
    if not 1 <= count <= 5000 or not 7 <= days <= 366:
        raise ValueError("Use 1..5000 employees and 7..366 history days")
    db.execute("SELECT pg_advisory_xact_lock(71203)")
    if db.execute("SELECT EXISTS(SELECT FROM departments)").fetchone()[0]:
        return False
    rng = Random(seed_number)
    fake = Faker()
    fake.seed_instance(seed_number)
    today = datetime.now(TZ).date()
    start = today - timedelta(days=days)
    holidays = {start + timedelta(days=i * 19) for i in range(20)}
    for i, day in enumerate(sorted(holidays), 1):
        db.execute(
            "INSERT INTO holidays(holiday_date,holiday_name) VALUES (%s,%s)",
            (day, f"Company holiday {i}"),
        )
    teams = [
        db.execute(
            """INSERT INTO departments(department_name,description)
                           VALUES (%s,%s) RETURNING department_id""",
            (name, name + " division"),
        ).fetchone()[0]
        for name in TEAMS
    ]
    staff = []
    for i in range(count):
        staff.append(
            db.execute(
                """INSERT INTO employees(employee_name,gender,email,
            department_id,position,hire_date,employment_status)
            VALUES (%s,%s,%s,%s,%s,%s,'active') RETURNING employee_id""",
                (
                    fake.name(),
                    rng.choice(["female", "male", "other"]),
                    f"staff{i}@example.org",
                    rng.choice(teams),
                    rng.choice(["Associate", "Specialist", "Manager", "Analyst"]),
                    start - timedelta(days=rng.randint(1, 1800)),
                ),
            ).fetchone()[0]
        )
    dates = list(business_days(start, today, holidays))
    leaves = {}
    for employee in staff:
        day = rng.choice(dates)
        status = rng.choice(["approved", "approved", "rejected"])
        db.execute(
            """INSERT INTO leave_requests(employee_id,leave_type,start_date,end_date,
                       reason,approval_status) VALUES (%s,'annual',%s,%s,'Personal',%s)""",
            (employee, day, day, status),
        )
        if status == "approved":
            leaves[employee] = day
    with db.cursor().copy(
        "COPY work_schedules(employee_id,work_date,start_time,end_time) FROM STDIN"
    ) as copy:
        for employee in staff:
            for day in dates:
                copy.write_row((employee, day, "09:00", "17:00"))
    with db.cursor().copy(
        "COPY attendance(employee_id,attendance_date,check_in,check_out,attendance_status) FROM STDIN"
    ) as copy:
        for employee in staff:
            for day in dates:
                if leaves.get(employee) == day:
                    continue
                if rng.random() < 0.02:
                    copy.write_row((employee, day, None, None, "absent"))
                    continue
                delay = rng.randint(-20, 6)
                arrival = datetime.combine(day, time(9), TZ) + timedelta(minutes=delay)
                departure = datetime.combine(day, time(17), TZ) + timedelta(
                    minutes=rng.randint(0, 45)
                )
                copy.write_row(
                    (employee, day, arrival, departure, "late" if delay > 0 else "present")
                )
    return True


if __name__ == "__main__":
    with connect() as db:
        created = seed(
            db,
            int(os.getenv("EMPLOYEES", "500")),
            int(os.getenv("HISTORY_DAYS", "90")),
            int(os.getenv("RANDOM_SEED", "42")),
        )
    print("History committed" if created else "Already seeded, skipped")
