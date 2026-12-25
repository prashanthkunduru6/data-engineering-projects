"""Read-only access to a star schema, with the limits an AI agent needs."""
import time

import duckdb

BLOCKED_COLUMNS = {("dim_customer", "email")}
MAX_ROWS = 200


class QueryRefused(Exception):
    pass


def seed(path: str) -> None:
    """Synthetic star schema: one fact table and two dimensions."""
    con = duckdb.connect(path)
    con.execute("""
      CREATE TABLE dim_customer AS SELECT i AS customer_id, ['West','South','East'][1+i%3] AS region,
             'user'||i||'@example.com' AS email FROM range(300) r(i);
      CREATE TABLE dim_product AS SELECT i AS product_id, ['Plan','Device','Add-on'][1+i%3] AS category FROM range(30) r(i);
      CREATE TABLE fact_orders AS SELECT i AS order_id, i%300 AS customer_id, (i*7)%30 AS product_id,
             DATE '2026-01-01' + (i%180)::INT AS order_date, (5+(i*13)%200)::DOUBLE AS amount FROM range(20000) r(i);
    """)
    con.close()


class Warehouse:
    def __init__(self, path: str):
        self.audit: list[dict] = []
        hidden: dict[str, list[str]] = {}
        for table, column in BLOCKED_COLUMNS:
            hidden.setdefault(table, []).append(column)
        # Agents only ever see an in-memory copy without the blocked columns. A query
        # cannot reach what is not there, so this does not depend on parsing SQL.
        self.safe = duckdb.connect(":memory:")
        quoted = path.replace("'", "''")
        self.safe.execute(f"ATTACH '{quoted}' AS src (READ_ONLY)")
        self.tables = [r[0] for r in self.safe.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'src' ORDER BY 1").fetchall()]
        for t in self.tables:
            drop = f" EXCLUDE ({', '.join(hidden[t])})" if t in hidden else ""
            self.safe.execute(f"CREATE TABLE {t} AS SELECT *{drop} FROM src.{t}")
        self.safe.execute("DETACH src")
        self.safe.execute("SET enable_external_access=false")
        self.safe.execute("SET lock_configuration=true")

    def describe(self) -> dict:
        return {t: {r[0]: r[1] for r in self.safe.execute(f"DESCRIBE {t}").fetchall()} for t in self.tables}

    def query(self, sql: str) -> dict:
        entry = {"sql": sql, "status": "refused", "rows": 0}
        self.audit.append(entry)
        try:
            parsed = duckdb.extract_statements(sql)
        except duckdb.Error as e:
            raise QueryRefused(f"Could not parse: {e}") from e
        if len(parsed) != 1 or parsed[0].type != duckdb.StatementType.SELECT:
            raise QueryRefused("Only a single SELECT statement is allowed.")
        start = time.perf_counter()
        try:
            cur = self.safe.execute(parsed[0].query)
            rows = cur.fetchmany(MAX_ROWS + 1)
        except duckdb.Error as e:
            entry["status"] = "error"
            raise QueryRefused(str(e)) from e
        entry.update(status="ok", rows=min(len(rows), MAX_ROWS), ms=round((time.perf_counter() - start) * 1000, 1))
        return {"columns": [c[0] for c in cur.description], "rows": [list(r) for r in rows[:MAX_ROWS]],
                "truncated": len(rows) > MAX_ROWS}
