# AI-Powered Data Engineering Assistant Using MCP

Follow a synthetic HR change from PostgreSQL to an analytical warehouse, then ask a read-only assistant where the pipeline is falling behind. The dashboard collects measurements directly. Chat uses the same Python checks through an MCP server.

## Start locally

Use a terminal in this repository. Install Git, Python 3.10+ for the configuration script and Docker Desktop with Linux containers and Compose v2 or later. On Windows start Docker Desktop with WSL 2. Allow about 6–8 GiB for Docker, 4 CPU cores and 20–30 GB of free disk for builds and growth. The first build downloads images, Python packages and Spark connector jars. No local Kafka, Java, PostgreSQL installation or GPU is needed.

```powershell
docker version
docker compose version
python scripts/configure.py
notepad .env
```

Run the configuration script once. It reads [the template](.env.example), generates random database passwords and refuses to overwrite an existing file. Edit your settings **before the first startup**. If you prefer to set every password manually, copy the template to .env instead and fill every password. Leave the model and key blank to use monitoring only.

```powershell
docker compose config --quiet
docker compose build
docker compose up -d
docker compose ps -a
docker compose run --rm --no-deps dashboard python -m scripts.wait_ready
```

Open [the dashboard](http://localhost:8501) and press **Refresh**. The seed and register containers should exit successfully. They are one-time jobs. After the initial snapshot the source and warehouse attendance counts should converge. The live generator continues writing so adjacent measurements may differ. Use **Assistant** to ask a question once the LLM settings are configured.

```powershell
docker compose logs --tail 20 seed register generator spark
docker compose stop
docker compose up -d
```

Use `docker compose down` to remove the containers while preserving data. Do not remove the volumes unless you intend to lose the source, warehouse, Kafka history and checkpoints. Store the corresponding .env securely for restarts.

## Settings you control

| Variable | Local default or action |
|---|---|
| SOURCE_DB / WAREHOUSE_DB | hrm / analytics. Use simple PostgreSQL database names |
| SOURCE_PORT / WAREHOUSE_PORT | 55432 / 55433 on localhost |
| KAFKA_PORT / CONNECT_PORT | 9092 / 8083 |
| SPARK_PORT / UI_PORT | 4040 / 8501 |
| SOURCE_ADMIN_PASSWORD / WAREHOUSE_ADMIN_PASSWORD | Separate PostgreSQL bootstrap passwords |
| GENERATOR_PASSWORD / CDC_PASSWORD / WRITER_PASSWORD | Passwords for generator, cdc and warehouse writer |
| MONITOR_PASSWORD | Password for read-only monitor accounts in both databases |
| EMPLOYEES / HISTORY_DAYS / RANDOM_SEED | 500 / 90 / 42. The seed controls random choices relative to the current Bangkok date |
| EVENT_SECONDS | 5 seconds between generated transactions |
| LLM_BASE_URL | HTTPS API root such as https://api.openai.com/v1 |
| LLM_MODEL / LLM_API_KEY | Enter your provider's tool-capable model ID and API key locally |

Host port changes leave internal service addresses unchanged. The provided Compose stack owns both database containers. It does not connect to an existing host database. PostgreSQL executes initialization SQL only on a new volume. Editing a password in .env after initialization requires a matching database role change. Keep .env and .env.test out of source control. Use `docker compose config --quiet` to avoid printing interpolated secrets.

### Enable chat

Use an OpenAI-compatible Chat Completions provider supporting function tools and required tool selection. After editing .env, run the following.

```powershell
docker compose up -d --force-recreate dashboard
```

Try “Why is attendance not updating?” or “Which warehouse tables have the oldest changes?” Expand **Tool results** to check the evidence behind each answer. Each question starts a new tool investigation. The chat display retains the last ten exchanges per session. The configured provider receives the question, tool schemas and selected measurements, which can include sample numeric record IDs. Avoid entering secrets or personal data. API calls may incur charges. Model explanations can be wrong, so verify operational decisions against measurements.

## Architecture

```mermaid
flowchart LR
  G[Python generator] --> S[(PostgreSQL source)]
  S -->|logical WAL| C[Debezium on Kafka Connect]
  C --> K[Kafka · six topics]
  K --> P[Spark Structured Streaming]
  P --> W[(PostgreSQL warehouse)]
  D[Streamlit dashboard] --> M[Read-only monitoring]
  A[Streamlit chat] --> H[Python agent]
  H <--> L[LLM API]
  H --> I[MCP client]
  I -->|stdio| R[MCP server]
  R --> M
  M -.-> S
  M -.-> C
  M -.-> K
  M -.-> P
  M -.-> W
```

1. Python and Faker seed departments, employees, schedules, attendance, leave and holidays. A generator commits changes independently. Run just the source and generator with `docker compose up -d --build generator`. Run `docker compose run --rm seed` to check repeat seeding.
2. PostgreSQL 17 uses logical WAL, a publication restricted to the HRM tables and a dedicated replication login. Debezium 3.3.1 reads a snapshot, then streams committed changes to Apache Kafka 3.9.1 in KRaft mode. Each hrm.public.TABLE topic has one partition. Keys identify rows. The original JSON envelopes include operation, source and log position. See [PostgreSQL logical replication](https://www.postgresql.org/docs/17/logical-replication-config.html) and [Debezium documentation](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html).
3. Spark 3.5.7 reads Kafka every five seconds, parses envelopes and collects a bounded micro-batch of around 10,000 events on the local driver. The sink converts epoch days, milliseconds and timestamps, validates records and keeps the last valid change for each key in the batch. Existing deleted rows are marked deleted. A delete of an absent row is a no-op. Kafka tombstones only advance progress. Invalid records retain a reason and Kafka location for investigation.
4. PostgreSQL commits data and next offsets together. Replaying the same offsets skips completed work. Spark also persists checkpoints. Keep the one-partition layout and these volumes together. This design assumes ordered records within a topic and provides replay protection for the same offsets. Cross-topic changes can appear in different batches. See [Spark streaming delivery semantics](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html).
5. Monitoring uses restricted database reads, Kafka metadata, the Connect status endpoint and Spark's atomic status file. The monitor flags Spark heartbeats older than 20 seconds and per-topic backlogs above 1,000 offsets. One second of zero Kafka activity can simply mean the generator is between transactions. Spark backlog uses broker end offsets minus positions committed in the warehouse. Its [Kafka source](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html) manages its own progress, so an empty conventional group list is possible.
6. The agent launches the [official Python MCP SDK](https://pypi.org/project/mcp/1.26.0/) server as a local subprocess. It discovers tools, sends schemas to the model, checks requested names, invokes validated tools and supplies the results for explanation. No arbitrary SQL, privileged commands, connector modifications or restarts are available through MCP.

## Warehouse relationships

| Relation | Grain and purpose |
|---|---|
| dim_employee | Surrogate employee key and source ID, current name, department ID, job and hiring details |
| dim_department | Surrogate department key and source department ID and description |
| dim_date | One calendar day referenced by attendance and leave, including weekends and holiday details |
| dim_work_schedule | One planned shift per employee and workday, keyed by schedule surrogate and source ID |
| fact_attendance | Source attendance ID with employee, department, date and schedule keys, timestamps and worked minutes |
| fact_leave | Source leave ID with employee, department and start and end date keys, status and inclusive calendar days |
| stream_offsets | Last committed next offset per topic for replay safety and lag measurements |
| rejected_events | Topic, offset, validation reason and rejection time for failed records |

Facts reference dimension keys. Missing employee, department or shift references temporarily use key 0. The next active batches retry resolution. Date rows are created on demand. Dimensions use current values. Department keys on facts are assigned when the fact is loaded or corrected. This is a portfolio warehouse without a complete historical department assignment ledger. Names and HR data stay inside the synthetic local stack.

## Repository guide

| Path | What to change |
|---|---|
| compose.yaml, Dockerfile, requirements*.txt | Container orchestration, Python 3.12 runtime and pinned direct dependencies |
| database/source, database/warehouse | First-start SQL, role grants, checks and indexes |
| data_generator | Historical seed and continuous transactions |
| debezium | Registration and connector settings |
| spark | Spark image, Kafka dependencies, query and transactional warehouse writer |
| monitoring | Database checks, quality rules, Kafka, CDC and Spark probes |
| mcp_server, ai_assistant | MCP tools, SDK client, provider HTTP adapter and tool-calling loop |
| frontend, .streamlit | Streamlit pages and theme |
| tests, scripts, .github/workflows | Automated verification, environment creation and CI |
| docs/phases.md | Commands and expected results for every phase |

Docker builds install all dependencies. For optional host-side Python development use a virtual environment. Service DNS names resolve inside Compose, so use the test container for live checks.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt -r requirements-ui.txt
.\.venv\Scripts\python.exe -m pytest -m "not live"
```

## Tests and failure drills

Use a dedicated test stack. Stop your development stack first on a small computer. The suite writes synthetic rows, temporarily changes a hire date and pauses and resumes the isolated connector. Do not point it at shared or production data. The test environment uses different ports, no LLM credentials and separate volumes. Generate .env.test once, skipping the first command if it already exists.

```powershell
python scripts/configure.py --test
docker compose --env-file .env.test -p hrmtest --profile test build
docker compose --env-file .env.test -p hrmtest up -d
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m scripts.wait_ready
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test
docker compose --env-file .env.test -p hrmtest down
```

See [phase-by-phase checks](docs/phases.md) for MCP discovery, connector registration, failure simulation and troubleshooting. Tests exercise real services and MCP calls. Only the external model is replaced with controlled responses during automated tool-calling tests. A live provider smoke test requires your settings.

## Deployment boundaries

Use this single-host configuration with synthetic data. The UI and local administrative ports bind to loopback. Kafka and Connect use a trusted local network without TLS or service authentication. One broker, one Spark process and local volumes are single points of failure. Before shared deployment, restrict the management network, add authentication and TLS, provision managed secrets and rotate credentials, back up data and test restoration, review dependency and image vulnerabilities, configure alerts and log retention, validate throughput and define recovery targets. Kafka retention is 48 hours with a per-partition size limit. A prolonged outage can exhaust retained history or invalidate the logical replication slot. Keep the assistant read-only.
