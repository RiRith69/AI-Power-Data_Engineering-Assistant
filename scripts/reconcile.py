"""Compare supported source and warehouse fields using the read-only login.

Pause the synthetic generator and wait for zero backlog first. This in-memory audit
targets the default portfolio-sized dataset and never prints employee details.
"""

from monitoring.postgres import connection

QUERIES = {
    "departments": (
        "SELECT department_id,department_name,description FROM departments",
        """SELECT department_id,department_name,description FROM dim_department
           WHERE department_key>0 AND NOT deleted""",
    ),
    "employees": (
        """SELECT employee_id,employee_name,department_id,position,hire_date,employment_status
           FROM employees""",
        """SELECT employee_id,employee_name,department_id,position,hire_date,employment_status
           FROM dim_employee WHERE employee_key>0 AND NOT deleted""",
    ),
    "holidays": (
        "SELECT holiday_id,holiday_date,holiday_name FROM holidays",
        "SELECT holiday_id,calendar_date,holiday_name FROM dim_date WHERE holiday_id IS NOT NULL",
    ),
    "work_schedules": (
        "SELECT schedule_id,employee_id,work_date,start_time,end_time FROM work_schedules",
        """SELECT schedule_id,employee_id,work_date,start_time,end_time FROM dim_work_schedule
           WHERE schedule_key>0 AND NOT deleted""",
    ),
    "leave_requests": (
        """SELECT leave_id,employee_id,start_date,end_date,leave_type,approval_status,
                  end_date-start_date+1 FROM leave_requests""",
        """SELECT leave_id,e.employee_id,a.calendar_date,b.calendar_date,leave_type,
                  approval_status,leave_days FROM fact_leave f JOIN dim_employee e USING(employee_key)
           JOIN dim_date a ON f.start_key=a.date_key JOIN dim_date b ON f.end_key=b.date_key
           WHERE NOT f.deleted""",
    ),
    "attendance": (
        """SELECT attendance_id,employee_id,attendance_date,check_in,check_out,attendance_status
           FROM attendance""",
        """SELECT attendance_id,e.employee_id,d.calendar_date,check_in,check_out,attendance_status
           FROM fact_attendance f JOIN dim_employee e USING(employee_key)
           JOIN dim_date d USING(date_key) JOIN dim_work_schedule s USING(schedule_key)
           WHERE NOT f.deleted AND s.employee_id=e.employee_id AND s.work_date=d.calendar_date""",
    ),
}


if __name__ == "__main__":
    differences = 0
    with connection("source") as source, connection("warehouse") as warehouse:
        for table, (left, right) in QUERIES.items():
            expected = set(source.execute(left))
            actual = set(warehouse.execute(right))
            delta = len(expected ^ actual)
            differences += delta
            print(f"{table}: source={len(expected)} warehouse={len(actual)} differing rows={delta}")
    if differences:
        raise SystemExit("Differences detected. Check outstanding lag and rejected events.")
