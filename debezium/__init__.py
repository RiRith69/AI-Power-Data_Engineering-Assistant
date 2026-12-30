TABLES = {
    "departments": "department_id",
    "employees": "employee_id",
    "attendance": "attendance_id",
    "leave_requests": "leave_id",
    "work_schedules": "schedule_id",
    "holidays": "holiday_id",
}
TOPICS = ["hrm.public." + t for t in TABLES]
