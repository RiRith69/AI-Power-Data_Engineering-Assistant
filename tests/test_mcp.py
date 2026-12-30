import asyncio
import os
import sys

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

CASES = {
    "get_pipeline_overview": {},
    "get_debezium_status": {},
    "get_kafka_topics": {},
    "get_kafka_activity": {},
    "get_kafka_consumer_lag": {},
    "get_spark_streaming_status": {},
    "get_spark_progress": {},
    "check_database_connection": {"database": "source"},
    "get_table_record_count": {"database": "warehouse", "table": "fact_attendance"},
    "get_table_freshness": {},
    "check_data_quality": {},
    "get_pipeline_errors": {},
}


async def exercise():
    env = {k: os.environ[k] for k in ("SOURCE_DB", "WAREHOUSE_DB", "MONITOR_PASSWORD")}
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "mcp_server.server"], env=env
    )
    async with stdio_client(params) as (read, write), ClientSession(read, write) as client:
        await client.initialize()
        tools = (await client.list_tools()).tools
        assert {t.name for t in tools} == CASES.keys()
        for name, args in CASES.items():
            reply = await client.call_tool(name, args)
            assert not reply.isError, (name, reply)
            assert reply.structuredContent["status"] == "healthy", (name, reply)
        bad = await client.call_tool("check_database_connection", {"database": "unknown"})
        assert bad.isError
        bad = await client.call_tool(
            "get_table_record_count", {"database": "source", "table": "pg_authid"}
        )
        assert bad.structuredContent["status"] == "invalid"
        assert (await client.call_tool("delete_data", {})).isError


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
def test_stdio():
    asyncio.run(asyncio.wait_for(exercise(), 60))
