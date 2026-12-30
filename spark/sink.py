"""Bounded micro-batch writer. Only constants below can become SQL identifiers."""

import os
from collections import defaultdict
from datetime import date, datetime, timedelta

import psycopg

from debezium import TABLES, TOPICS

TARGETS = {
    "departments": ("dim_department", "department_id department_name description"),
    "employees": (
        "dim_employee",
        "employee_id employee_name department_id position hire_date employment_status",
    ),
    "work_schedules": (
        "dim_work_schedule",
        "schedule_id employee_id work_date start_time end_time",
    ),
    "attendance": (
        "fact_attendance",
        "attendance_id employee_id date_key check_in check_out attendance_status",
    ),
    "leave_requests": (
        "fact_leave",
        "leave_id employee_id start_key end_key leave_type approval_status leave_days",
    ),
}


def warehouse():
    return psycopg.connect(
        host="warehouse",
        dbname=os.environ["WAREHOUSE_DB"],
        user="writer",
        password=os.environ["WRITER_PASSWORD"],
        connect_timeout=5,
        options="-c statement_timeout=60000",
    )


def transform(event):
    table = event.topic.split(".")[-1]
    pk = TABLES[table]
    key = int(event.key[pk])
    if key <= 0 or event.op not in ("r", "c", "u", "d") or event.origin != table:
        raise ValueError("invalid envelope")
    if event.op == "d":
        return table, key, None
    row = dict(event.after)
    if int(row[pk]) != key:
        raise ValueError("key mismatch")
    for field in ("employee_id", "department_id"):
        if field in row:
            row[field] = int(row[field])
            if row[field] <= 0:
                raise ValueError("invalid reference")
    for field in (
        "attendance_date",
        "hire_date",
        "work_date",
        "holiday_date",
        "start_date",
        "end_date",
    ):
        if field in row:
            row[field] = date(1970, 1, 1) + timedelta(days=int(row[field]))
    if table == "work_schedules":
        for field in ("start_time", "end_time"):
            millis = int(row[field])
            if not 0 <= millis < 86400000:
                raise ValueError("time range")
            row[field] = (datetime(1970, 1, 1) + timedelta(milliseconds=millis)).time()
        if row["start_time"] >= row["end_time"]:
            raise ValueError("shift range")
    if table == "attendance":
        for field in ("check_in", "check_out"):
            if row.get(field):
                row[field] = datetime.fromisoformat(row[field].replace("Z", "+00:00"))
        if row.get("check_out") and (not row.get("check_in") or row["check_out"] < row["check_in"]):
            raise ValueError("attendance range")
        if row["attendance_status"] not in ("present", "late", "absent") or (
            (row["attendance_status"] == "absent") != (row.get("check_in") is None)
        ):
            raise ValueError("attendance status")
        row["date_key"] = row["attendance_date"]
    if table == "leave_requests":
        row["leave_days"] = (row["end_date"] - row["start_date"]).days + 1
        if row["leave_days"] < 1 or row["approval_status"] not in (
            "pending",
            "approved",
            "rejected",
        ):
            raise ValueError("leave range or state")
        row.update(start_key=row["start_date"], end_key=row["end_date"])
    fields = TARGETS[table][1] if table in TARGETS else "holiday_date holiday_name"
    for col in fields.split():
        if col not in ("check_in", "check_out", "description") and row.get(col) in (None, ""):
            raise ValueError("missing field")
    return table, key, row


def reconcile(db):
    # A dimension can arrive in a later micro-batch. Revisit unresolved keys.
    for fact in ("fact_attendance", "fact_leave"):
        db.execute(f"""UPDATE {fact} f SET employee_key=e.employee_key,
            department_key=coalesce(d.department_key,0)
            FROM dim_employee e LEFT JOIN dim_department d USING(department_id)
            WHERE e.employee_id=f.employee_id AND (f.employee_key=0 OR f.department_key=0)""")
    db.execute("""UPDATE fact_attendance f SET schedule_key=s.schedule_key
        FROM dim_work_schedule s JOIN dim_date d ON d.calendar_date=s.work_date
        WHERE f.schedule_key=0 AND s.employee_id=f.employee_id AND d.date_key=f.date_key
        AND NOT s.deleted""")


def write(db, events, batch):
    db.execute("SELECT pg_advisory_xact_lock(71717)")
    previous = dict(db.execute("SELECT topic,next_offset FROM stream_offsets"))
    offsets = {}
    changes = defaultdict(dict)
    invalid = 0
    for event in sorted(events, key=lambda e: (e.topic, e.offset)):
        if event.topic not in TOPICS or event.partition != 0:
            raise RuntimeError("Expected one partition per approved topic")
        if event.offset < previous.get(event.topic, 0):
            continue
        offsets[event.topic] = event.offset + 1
        if event.tombstone:
            continue
        try:
            table, key, row = transform(event)
            changes[table][key] = row
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            reason = (
                str(exc)
                if type(exc) is ValueError
                and str(exc)
                in (
                    "key mismatch",
                    "attendance range",
                    "attendance status",
                    "missing field",
                    "shift range",
                    "leave range or state",
                    "invalid envelope",
                )
                else "invalid type or field"
            )
            db.execute(
                "INSERT INTO rejected_events VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
                (event.topic, event.offset, reason),
            )
            invalid += 1
    dates = set()
    for rows in changes.values():
        for row in rows.values():
            if row:
                dates.update(v for v in row.values() if type(v) is date)
    db.execute(
        "INSERT INTO dim_date(calendar_date) SELECT unnest(%s::date[]) ON CONFLICT DO NOTHING",
        (sorted(dates),),
    )
    keys = dict(db.execute("SELECT calendar_date,date_key FROM dim_date"))
    for key, row in changes["holidays"].items():
        db.execute(
            "UPDATE dim_date SET holiday_id=NULL,holiday_name=NULL,loaded_at=now() WHERE holiday_id=%s",
            (key,),
        )
        if row:
            db.execute(
                "UPDATE dim_date SET holiday_id=%s,holiday_name=%s,loaded_at=now() WHERE calendar_date=%s",
                (key, row["holiday_name"], row["holiday_date"]),
            )
    for table, (target, fields) in TARGETS.items():
        cols = fields.split()
        pk = cols[0]
        values = []
        for key, row in changes[table].items():
            if row is None:
                db.execute(
                    f"UPDATE {target} SET deleted=true,loaded_at=now() WHERE {pk}=%s", (key,)
                )
                continue
            for col in ("date_key", "start_key", "end_key"):
                if col in row:
                    row[col] = keys[row[col]]
            values.append(tuple(row.get(c) for c in cols))
        if values:
            assignments = ",".join(f"{c}=excluded.{c}" for c in cols[1:])
            if target.startswith("fact_"):
                assignments += ",employee_key=0,department_key=0"
                if target == "fact_attendance":
                    assignments += ",schedule_key=0"
            db.cursor().executemany(
                f"""INSERT INTO {target}({",".join(cols)})
                VALUES({",".join(["%s"] * len(cols))}) ON CONFLICT({pk})
                DO UPDATE SET {assignments},deleted=false,loaded_at=now()""",
                values,
            )
    if offsets:
        reconcile(db)
    for topic, offset in offsets.items():
        db.execute(
            """INSERT INTO stream_offsets VALUES(%s,%s,%s,now()) ON CONFLICT(topic)
            DO UPDATE SET next_offset=excluded.next_offset,batch_id=excluded.batch_id,loaded_at=now()""",
            (topic, offset, batch),
        )
    return invalid
