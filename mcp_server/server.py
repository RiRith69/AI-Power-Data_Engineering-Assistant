"""Read-only MCP surface. Standard output is reserved for JSON-RPC."""

from typing import Any, Literal

from mcp.server.fastmcp import FastMCP

from monitoring import services as m
from monitoring.postgres import database_health, quality, tables

server = FastMCP("HRM Pipeline Observer")
Database = Literal["source", "warehouse"]


@server.tool()
def get_pipeline_overview() -> dict[str, Any]:
    """Check live component health, quality, backlog, warehouse counts and errors."""
    return m.overview()


@server.tool()
def get_debezium_status() -> dict[str, Any]:
    """Check connector, task states, error classes and PostgreSQL replication slot."""
    info = m.debezium()
    info["source"] = database_health("source")
    return info


@server.tool()
def get_kafka_topics() -> dict[str, Any]:
    """List the six approved topic offsets and detect missing or misconfigured topics."""
    return m.kafka()


@server.tool()
def get_kafka_activity() -> dict[str, Any]:
    """Sample topic offset changes over one second. Zero can mean an idle source."""
    return m.kafka()


@server.tool()
def get_kafka_consumer_lag() -> dict[str, Any]:
    """List visible pipeline groups and compare Kafka offsets with committed Spark writes."""
    return m.lag()


@server.tool()
def get_spark_streaming_status() -> dict[str, Any]:
    """Check the Spark query state and heartbeat. Old heartbeats indicate a stalled or stopped job."""
    return m.spark()


@server.tool()
def get_spark_progress() -> dict[str, Any]:
    """Retrieve the last observed nonempty batch ID, timestamp, input rows, rates and duration."""
    return m.spark()


@server.tool()
def check_database_connection(database: Database) -> dict[str, Any]:
    """Test read-only PostgreSQL connectivity, size and replication information."""
    return database_health(database)


@server.tool()
def get_table_record_count(database: Database, table: str) -> dict[str, Any]:
    """Count active rows in one approved table, e.g. source attendance or warehouse fact_attendance."""
    return tables(database, table)


@server.tool()
def get_table_freshness(
    database: Database = "warehouse", table: str | None = None
) -> dict[str, Any]:
    """Report latest change, age, counts and inserts for a table or all approved tables."""
    return tables(database, table)


@server.tool()
def check_data_quality(database: Database = "warehouse") -> dict[str, Any]:
    """Detect missing fields, duplicate records, broken references and invalid attendance."""
    return quality(database)


@server.tool()
def get_pipeline_errors() -> dict[str, Any]:
    """Find current service failures and recent validation rejections without exposing raw logs."""
    return m.errors()


if __name__ == "__main__":
    server.run(transport="stdio")
