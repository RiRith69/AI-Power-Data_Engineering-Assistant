\getenv writer_pw WRITER_PASSWORD
\getenv reader_pw MONITOR_PASSWORD
CREATE ROLE writer LOGIN PASSWORD :'writer_pw';
CREATE ROLE monitor LOGIN PASSWORD :'reader_pw';
ALTER ROLE monitor SET default_transaction_read_only = on;
ALTER ROLE monitor SET statement_timeout = '5s';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE TABLE dim_department(
 department_key serial PRIMARY KEY, department_id integer UNIQUE NOT NULL,
 department_name text NOT NULL, description text, deleted boolean NOT NULL DEFAULT false,
 loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE dim_employee(
 employee_key serial PRIMARY KEY, employee_id integer UNIQUE NOT NULL,
 employee_name text NOT NULL, department_id int NOT NULL, position text NOT NULL,
 hire_date date NOT NULL, employment_status text NOT NULL, deleted boolean NOT NULL DEFAULT false,
 loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE dim_date(
 date_key serial PRIMARY KEY, calendar_date date UNIQUE NOT NULL, holiday_id int UNIQUE,
 holiday_name text, is_weekend boolean GENERATED ALWAYS AS
 (extract(isodow from calendar_date)>5) STORED,
 loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE dim_work_schedule(
 schedule_key serial PRIMARY KEY, schedule_id int UNIQUE NOT NULL, employee_id int NOT NULL,
 work_date date NOT NULL, start_time time NOT NULL, end_time time NOT NULL,
 deleted boolean NOT NULL DEFAULT false, loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX schedule_lookup ON dim_work_schedule(employee_id,work_date) WHERE NOT deleted;
INSERT INTO dim_employee VALUES(0,0,'Unknown',0,'Unknown','1970-01-01','unknown');
INSERT INTO dim_department VALUES(0,0,'Unknown',NULL);
INSERT INTO dim_work_schedule VALUES(0,0,0,'1970-01-01','00:00','00:00');

CREATE TABLE fact_attendance(
 attendance_id int PRIMARY KEY, employee_id int NOT NULL,
 employee_key int NOT NULL DEFAULT 0 REFERENCES dim_employee,
 department_key int NOT NULL DEFAULT 0 REFERENCES dim_department,
 schedule_key int NOT NULL DEFAULT 0 REFERENCES dim_work_schedule,
 date_key int NOT NULL REFERENCES dim_date,
 check_in timestamptz, check_out timestamptz, attendance_status text NOT NULL,
 worked_minutes numeric GENERATED ALWAYS AS (extract(epoch FROM check_out-check_in)/60) STORED,
 deleted boolean NOT NULL DEFAULT false, loaded_at timestamptz NOT NULL DEFAULT now(),
 CHECK(check_out IS NULL OR check_out>=check_in)
);
CREATE TABLE fact_leave(
 leave_id int PRIMARY KEY, employee_id int NOT NULL,
 employee_key int NOT NULL DEFAULT 0 REFERENCES dim_employee,
 department_key int NOT NULL DEFAULT 0 REFERENCES dim_department,
 start_key int NOT NULL REFERENCES dim_date, end_key int NOT NULL REFERENCES dim_date,
 leave_type text NOT NULL, approval_status text NOT NULL, leave_days int NOT NULL CHECK(leave_days>0),
 deleted boolean NOT NULL DEFAULT false, loaded_at timestamptz NOT NULL DEFAULT now()
);
-- An offset is committed atomically with its rows. One partition per topic.
CREATE TABLE stream_offsets(
 topic text PRIMARY KEY, next_offset bigint NOT NULL, batch_id bigint NOT NULL,
 loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE rejected_events(
 topic text, kafka_offset bigint, reason text NOT NULL, received_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(topic,kafka_offset)
);
GRANT SELECT,INSERT,UPDATE ON ALL TABLES IN SCHEMA public TO writer;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO writer;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO monitor;
