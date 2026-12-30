\getenv generator_pw GENERATOR_PASSWORD
\getenv reader_pw MONITOR_PASSWORD
\getenv cdc_pw CDC_PASSWORD
CREATE ROLE generator LOGIN PASSWORD :'generator_pw';
CREATE ROLE monitor LOGIN PASSWORD :'reader_pw';
CREATE ROLE cdc LOGIN REPLICATION PASSWORD :'cdc_pw';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
ALTER ROLE monitor SET default_transaction_read_only = on;
ALTER ROLE monitor SET statement_timeout = '5s';

CREATE TABLE departments (
 department_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 department_name text NOT NULL UNIQUE, description text,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE employees (
 employee_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 employee_name text NOT NULL CHECK (trim(employee_name) <> ''),
 gender text NOT NULL, email text NOT NULL UNIQUE,
 department_id int NOT NULL REFERENCES departments, position text NOT NULL,
 hire_date date NOT NULL,
 employment_status text NOT NULL CHECK (employment_status IN ('active','inactive')),
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE attendance (
 attendance_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 employee_id int NOT NULL REFERENCES employees, attendance_date date NOT NULL,
 check_in timestamptz, check_out timestamptz,
 attendance_status text NOT NULL CHECK (attendance_status IN ('present','late','absent')),
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(employee_id,attendance_date),
 CHECK ((attendance_status='absent') = (check_in IS NULL)),
 CHECK (check_out IS NULL OR (check_in IS NOT NULL AND check_out >= check_in))
);
CREATE TABLE leave_requests (
 leave_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 employee_id int NOT NULL REFERENCES employees, leave_type text NOT NULL,
 start_date date NOT NULL, end_date date NOT NULL CHECK (end_date >= start_date),
 reason text, approval_status text NOT NULL CHECK (approval_status IN ('pending','approved','rejected')),
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(employee_id,start_date)
);
CREATE TABLE work_schedules (
 schedule_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 employee_id int NOT NULL REFERENCES employees, work_date date NOT NULL,
 start_time time NOT NULL, end_time time NOT NULL CHECK (end_time>start_time),
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(employee_id,work_date)
);
CREATE TABLE holidays (
 holiday_id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 holiday_date date NOT NULL UNIQUE, holiday_name text NOT NULL, description text
);

CREATE FUNCTION touch_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 NEW.updated_at := clock_timestamp();
 RETURN NEW;
END $$;
DO $$
DECLARE t text;
BEGIN
 FOREACH t IN ARRAY ARRAY['departments','employees','attendance','leave_requests','work_schedules']
 LOOP
   EXECUTE format('CREATE TRIGGER touch BEFORE UPDATE ON %I FOR EACH ROW EXECUTE FUNCTION touch_row()',t);
 END LOOP;
END $$;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO generator;
GRANT DELETE ON leave_requests TO generator;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO generator;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc, monitor;
CREATE PUBLICATION hrm_cdc FOR TABLE departments,employees,attendance,leave_requests,work_schedules,holidays;
