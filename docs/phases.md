# Verification by phase

Run from the repository root with Docker Desktop in Linux mode. The commands here use an isolated test project. Use a new set of volumes for a fresh installation. Database init scripts run only when the data directory is empty.

## 1. Source and generator

The schema in `database/source/01_init.sql` enforces unique daily attendance, dates, references and roles. The historical loader uses one transaction, an advisory lock and PostgreSQL COPY. The live generator commits one transfer, schedule change, timesheet correction or leave action at a time. Only pending requests are deleted. Bangkok is the business time zone.

```powershell
python scripts/configure.py --test
docker compose --env-file .env.test -p hrmtest build seed
docker compose --env-file .env.test -p hrmtest up -d generator
docker compose --env-file .env.test -p hrmtest logs --tail 5 seed generator
docker compose --env-file .env.test -p hrmtest run --rm test python -m pytest tests/test_source.py -q
```

Expect a healthy source, successful seed and committed events. Restart the source and repeat the tests to check persistence. A repeat seed should report that it skipped. A nonempty departments table is treated as an existing dataset.

## 2. Change data capture

`debezium/register_connector.py` uses the Connect REST API and the JSON template. Connect resolves its password from its own environment. The PostgreSQL role reads a publication of exactly six tables. A consistent initial snapshot precedes live changes. One partition per table preserves order within each topic.

```powershell
docker compose --env-file .env.test -p hrmtest up -d register
docker compose --env-file .env.test -p hrmtest logs -f register
docker compose --env-file .env.test -p hrmtest exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
docker compose --env-file .env.test -p hrmtest run --rm test python -m pytest tests/test_cdc.py -q
docker compose --env-file .env.test -p hrmtest exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic hrm.public.attendance --from-beginning --max-messages 1
```

Look for six hrm.public topics and an envelope containing source metadata, operation and row data. The integration test inserts, changes and removes one synthetic leave request and observes all three events. Use only the synthetic test stack.

## 3. Streaming warehouse

The second PostgreSQL instance initializes from `database/warehouse/01_init.sql`. Spark decodes JSON into typed columns in `spark/job.py`. The writer in `spark/sink.py` commits a bounded batch, including its Kafka positions, in one transaction. A retry ignores positions already written. Invalid events record topic, offset and reason. Kafka retains their original payload for a limited time.

```powershell
docker compose --env-file .env.test -p hrmtest up -d --build spark
docker compose --env-file .env.test -p hrmtest logs --tail 20 spark
docker compose --env-file .env.test -p hrmtest exec spark cat /state/status.json
docker compose --env-file .env.test -p hrmtest run --rm test python -m pytest tests/test_warehouse.py -q
docker compose --env-file .env.test -p hrmtest restart spark
```

Look for committed batches with zero rejections, a current heartbeat and increasing batch IDs after restarting. Give initial snapshot processing time to complete. Match attendance counts with the source. Key 0 means a dimension is still missing and is reconciled on subsequent batches.

## 4. Read-only monitoring

`monitoring/postgres.py` queries counts, timestamps, PostgreSQL insert counters, the logical slot and data quality. `monitoring/services.py` observes the Kafka end offsets, Connect status, Spark heartbeat, progress, errors and committed warehouse offsets. A missing timestamp on source holidays means unavailable freshness. The source schema has no timestamp for holidays. An insert counter can reset when PostgreSQL resets its statistics.

```powershell
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m scripts.wait_ready
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m monitoring.services
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m pytest tests/test_monitoring.py -q
```

Expect a current observation time on individual checks. Verify six topic names and warehouse tables. Problems remain visible if one service is unreachable.

## 5. MCP server

The official SDK server in `mcp_server/server.py` communicates over standard input and output. Run the first command only to start it manually for a stdio host. It waits for MCP protocol messages. Use Ctrl+C to leave it. The second command starts its own server, verifies all 12 tools and rejects invalid requests.

```powershell
docker compose --env-file .env.test -p hrmtest run --rm --no-deps -T dashboard python -m mcp_server.server
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m pytest tests/test_mcp.py -q
```

| Tools | Evidence |
|---|---|
| get_pipeline_overview, get_pipeline_errors | All probes, failed checks and recent rejections |
| get_kafka_topics, get_kafka_activity, get_kafka_consumer_lag | Topic availability, sample deltas, approved groups and Spark backlog |
| get_debezium_status | Connector and task states, replication slot and exception classes |
| get_spark_streaming_status, get_spark_progress | Heartbeat, query status, batch ID, input counts and processing rates |
| check_database_connection, get_table_record_count, get_table_freshness | Source or warehouse, with table names restricted by database |
| check_data_quality | Counts per validation rule and up to five sample identifiers |

## 6. AI and client

The Python client in `ai_assistant/mcp_client.py` starts the server and sends approved calls. `llm_service.py` handles HTTP requests. `agent.py` limits rounds, tool calls, question length and total time. A missing key, timeout or unverified response should give actionable feedback.

```powershell
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m pytest tests/test_agent.py -q
```

For a live provider check, use a separate development .env as explained in the README. Ask “How many employees are in the source table?” Compare the evidence and answer with the following command. A real request sends monitoring data to the configured provider and may cost money.

```powershell
docker compose exec dashboard python -c "from monitoring.postgres import tables; print(tables('source','employees'))"
```

## 7. Streamlit

`frontend/app.py` loads one snapshot per refresh and keeps the latest ten chat exchanges in session state. The dashboard works without the LLM. The chat launches the MCP subprocess when needed.

```powershell
docker compose --env-file .env.test -p hrmtest up -d dashboard
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m pytest tests/test_frontend.py -q
```

The generated test configuration uses http://localhost:9501 and the normal configuration uses http://localhost:8501. Verify the Refresh button, monitoring tabs, raw evidence, chat and missing-key guidance.

## 8. Failure and recovery checks

Only use the isolated test project. The failure tests check an absent topic against real Kafka metadata, a stale heartbeat, a temporary date inconsistency and an actual connector pause through MCP observation. The monitoring tests check PostgreSQL authentication failure. The warehouse tests cover CDC insert, update and delete as well as transaction rollback, rejection and replay.

```powershell
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m pytest tests/test_failures.py tests/test_monitoring.py -q
docker compose --env-file .env.test -p hrmtest stop spark
Start-Sleep -Seconds 22
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m monitoring.services
docker compose --env-file .env.test -p hrmtest start spark
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test python -m scripts.wait_ready
docker compose --env-file .env.test -p hrmtest run --rm --no-deps test
```

Look for Spark in the problem list after the stop, then watch the heartbeat and backlog recover. Do not interrupt a failure drill. If interrupted during a connector pause, use the Connect resume endpoint on your test port. If a data-quality drill is interrupted, inspect employee 1's hire date against the backup before proceeding.

## Troubleshooting

The following commands use the development .env. Include `--env-file .env.test -p hrmtest` after `docker compose` when working on tests.

| Symptom | Investigation |
|---|---|
| Missing Docker pipe | Start Docker Desktop in Linux container mode and wait for docker version to show both client and server |
| Port bind error | Check Windows listeners and reserved ports. Choose a free port in .env and run docker compose up -d again |
| Source authentication error | Ensure passwords match the initialized roles. Restarting with edited environment variables does not reinitialize a persistent database |
| Registration timed out | Inspect docker compose logs --tail 100 connect register and verify the PostgreSQL publication and login. Run docker compose run --rm register once the worker is ready |
| Connector task failed | Check the task trace locally and the retained WAL. Repair connectivity before restarting a failed task. A lost logical slot needs coordinated recovery from a new snapshot |
| Spark stopped or input stalled | Inspect docker compose logs --tail 100 spark, the checkpoint volume, warehouse connectivity and Kafka retention. Never silently skip lost offsets |
| Old dimension timestamp | Compare the corresponding source table and Kafka topic. Departments and holidays may legitimately change rarely |
| Chat failed | Confirm provider root, model ID, key and tool support. Recreate the dashboard container after changing settings. Keep secrets out of screenshots and logs |
| UI reports unavailable | Refresh after startup. Inspect docker compose ps -a and each unavailable check before assuming failure |

To inspect Connect with the default development port use the following.

```powershell
Invoke-RestMethod http://localhost:8083/connectors/hrm-source/status | ConvertTo-Json -Depth 6
docker compose logs --tail 30 register spark
docker compose run --rm --no-deps dashboard python -m monitoring.services
```

### Compare all six source tables after catch-up

Pause writes and wait until the dashboard reports zero backlog on all six topics. The audit in `scripts/reconcile.py` compares source keys and the fields projected into the warehouse, including timestamps, leave durations and attendance-to-schedule relationships. It keeps rows in memory and prints only counts. Run against the default small synthetic dataset. Rerun after catch-up if you checked during the initial snapshot.

```powershell
docker compose stop generator
docker compose exec dashboard python -c "from monitoring.services import lag; print(lag())"
docker compose exec dashboard python -m scripts.reconcile
docker compose start generator
```

Every comparison should report zero differing rows. This audit complements the data quality rules. It excludes fields intentionally left out of the warehouse, such as email and leave reasons.
