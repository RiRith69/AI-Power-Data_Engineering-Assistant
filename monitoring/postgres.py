import os

import psycopg

from debezium import TABLES
from monitoring import probe

WAREHOUSE = (
    "dim_employee",
    "dim_department",
    "dim_date",
    "dim_work_schedule",
    "fact_attendance",
    "fact_leave",
)
HOSTS = {"source": "postgres-source", "warehouse": "warehouse"}


def connection(database):
    return psycopg.connect(
        host=HOSTS[database],
        dbname=os.environ[database.upper() + "_DB"],
        user="monitor",
        password=os.environ["MONITOR_PASSWORD"],
        connect_timeout=3,
        options="-c default_transaction_read_only=on -c statement_timeout=5000",
    )


@probe
def database_health(database):
    with connection(database) as db:
        size, readonly = db.execute(
            "SELECT pg_database_size(current_database()),current_setting('transaction_read_only')"
        ).fetchone()
        result = {"database": database, "bytes": size, "read_only": readonly == "on"}
        if database == "source":
            slot = db.execute("""SELECT active,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint
                 FROM pg_replication_slots WHERE slot_name='hrm_slot'""").fetchone()
            result.update(
                cdc_active=bool(slot and slot[0]), retained_wal_bytes=slot[1] if slot else None
            )
        return result


@probe
def tables(database="warehouse", table=None):
    allowed = {"source": tuple(TABLES), "warehouse": WAREHOUSE}[database]
    if table is not None and table not in allowed:
        return {"status": "invalid", "error": "Unsupported table"}
    results = []
    with connection(database) as db:
        for name in (table,) if table else allowed:
            if database == "warehouse":
                timestamp = "loaded_at"
                where = {
                    "dim_date": "TRUE",
                    "dim_department": "department_key>0 AND NOT deleted",
                    "dim_work_schedule": "schedule_key>0 AND NOT deleted",
                    "dim_employee": "employee_key>0 AND NOT deleted",
                }.get(name, "NOT deleted")
            else:
                timestamp = "updated_at" if name != "holidays" else "NULL::timestamptz"
                where = "TRUE"
            count, last, age = (
                db.execute(f"""SELECT count(*) FILTER(WHERE {where}),max({timestamp}),
                    extract(epoch FROM now()-max({timestamp}))::int FROM {name}""").fetchone()
            )
            inserts = db.execute(
                "SELECT n_tup_ins FROM pg_stat_user_tables WHERE relname=%s", (name,)
            ).fetchone()
            results.append(
                {
                    "table": name,
                    "rows": count,
                    "last_change": last.isoformat() if last else None,
                    "age_seconds": age,
                    "inserts_since_stats_reset": inserts[0] if inserts else None,
                }
            )
    return {"database": database, "tables": results}


CHECKS = {
    "source": {
        "missing_employee_fields": "SELECT employee_id FROM employees WHERE nullif(trim(employee_name),'') IS NULL OR nullif(trim(email),'') IS NULL",
        "duplicate_email": "SELECT min(employee_id) FROM employees GROUP BY lower(email) HAVING count(*)>1",
        "orphan_employee": "SELECT employee_id FROM employees LEFT JOIN departments USING(department_id) WHERE department_name IS NULL",
        "invalid_attendance": """SELECT attendance_id FROM attendance a LEFT JOIN employees e USING(employee_id)
       WHERE e.employee_id IS NULL OR attendance_date<hire_date OR check_out<check_in
       OR (check_in IS NULL AND check_out IS NOT NULL)
       OR EXISTS (SELECT FROM holidays h WHERE h.holiday_date=a.attendance_date)
       OR EXISTS (SELECT FROM leave_requests l WHERE l.employee_id=a.employee_id
                   AND approval_status='approved' AND attendance_date BETWEEN start_date AND end_date)""",
        "duplicate_attendance": "SELECT min(attendance_id) FROM attendance GROUP BY employee_id,attendance_date HAVING count(*)>1",
        "invalid_leave": "SELECT leave_id FROM leave_requests LEFT JOIN employees USING(employee_id) WHERE employee_name IS NULL OR end_date<start_date",
        "invalid_schedule": "SELECT schedule_id FROM work_schedules LEFT JOIN employees USING(employee_id) WHERE employee_name IS NULL OR end_time<=start_time",
    },
    "warehouse": {
        "missing_employee_fields": "SELECT employee_id FROM dim_employee WHERE nullif(trim(employee_name),'') IS NULL",
        "unresolved_attendance": "SELECT attendance_id FROM fact_attendance WHERE NOT deleted AND (employee_key=0 OR department_key=0 OR schedule_key=0)",
        "unresolved_leave": "SELECT leave_id FROM fact_leave WHERE NOT deleted AND (employee_key=0 OR department_key=0)",
        "duplicate_attendance": "SELECT min(attendance_id) FROM fact_attendance WHERE NOT deleted GROUP BY employee_id,date_key HAVING count(*)>1",
        "invalid_attendance": "SELECT attendance_id FROM fact_attendance WHERE NOT deleted AND (check_out<check_in OR (check_in IS NULL)<>(attendance_status='absent'))",
        "rejected_last_day": "SELECT kafka_offset FROM rejected_events WHERE received_at>now()-interval '1 day'",
    },
}


@probe
def quality(database="warehouse"):
    issues = {}
    with connection(database) as db:
        for name, sql in CHECKS[database].items():
            count, ids = db.execute(
                f"SELECT count(*),(array_agg(id))[1:5] FROM ({sql}) AS problems(id)"
            ).fetchone()
            issues[name] = {"count": count, "sample_ids": ids or []}
    return {
        "database": database,
        "checks": issues,
        "status": "degraded" if any(i["count"] for i in issues.values()) else "healthy",
    }
