"""Only database names and the reader credential are passed to the local MCP server."""

import os
import sys
from contextlib import asynccontextmanager

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


@asynccontextmanager
async def session():
    env = {k: os.environ[k] for k in ("SOURCE_DB", "WAREHOUSE_DB", "MONITOR_PASSWORD")}
    params = StdioServerParameters(
        command=sys.executable, args=["-m", "mcp_server.server"], env=env
    )
    async with stdio_client(params) as (read, write), ClientSession(read, write) as client:
        await client.initialize()
        yield client


async def discover(client):
    return [
        {
            "type": "function",
            "function": {"name": t.name, "description": t.description, "parameters": t.inputSchema},
        }
        for t in (await client.list_tools()).tools
    ]


async def execute(client, name, args):
    result = await client.call_tool(name, args)
    if result.isError or not result.structuredContent:
        return {"status": "unavailable", "error": "Tool rejected the arguments or returned no data"}
    return result.structuredContent
