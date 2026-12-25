# Warehouse MCP server

Lets an AI agent answer questions from a data warehouse without being able to change data, read files or see personal details. It uses the Model Context Protocol, so any MCP client can connect.

## Run it

    pip install -r requirements.txt
    python -m server.main                  # stdio server; creates a sample warehouse
    python -m pytest tests

## How it stays safe

- The agent queries an in-memory copy. Blocked columns are never copied, so no query can reach them.
- Only one `SELECT` per call, at most 200 rows.
- File and network access is switched off, and the setting is locked.
- Every query is kept in an audit list, including refused ones.

## Limits

The data is synthetic. Copying tables into memory suits small warehouses. For a large one I would use a read-only role and views in Snowflake or Redshift. There is no query timeout yet.
