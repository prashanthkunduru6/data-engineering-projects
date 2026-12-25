"""MCP server: lets an AI agent explore the warehouse without being able to harm it."""
import json
import os

from mcp.server.mcpserver import MCPServer

from server.warehouse import QueryRefused, Warehouse, seed

mcp = MCPServer("warehouse")
_wh: Warehouse | None = None


def warehouse() -> Warehouse:
    global _wh
    if _wh is None:
        path = os.environ.get("WAREHOUSE", "warehouse.duckdb")
        if not os.path.exists(path):
            seed(path)
        _wh = Warehouse(path)
    return _wh


@mcp.tool()
def describe_tables() -> str:
    """List the tables and columns you can query."""
    return json.dumps(warehouse().describe())


@mcp.tool()
def run_query(sql: str) -> str:
    """Run one read-only SELECT. Returns at most 200 rows, or the reason it was refused."""
    try:
        return json.dumps(warehouse().query(sql), default=str)
    except QueryRefused as e:
        return json.dumps({"refused": str(e)})


if __name__ == "__main__":
    mcp.run()
