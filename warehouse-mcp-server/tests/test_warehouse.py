import asyncio
import json

import pytest

from server import main
from server.warehouse import MAX_ROWS, QueryRefused, Warehouse, seed


@pytest.fixture()
def wh(tmp_path):
    p = str(tmp_path / "w.duckdb")
    seed(p)
    return Warehouse(p)


def test_answers_a_business_question(wh):
    r = wh.query("""SELECT c.region, count(*) AS orders FROM fact_orders f
                    JOIN dim_customer c USING (customer_id) GROUP BY 1 ORDER BY 1""")
    assert [row[0] for row in r["rows"]] == ["East", "South", "West"]
    assert sum(row[1] for row in r["rows"]) == 20000


@pytest.mark.parametrize("sql", [
    "DROP TABLE fact_orders",
    "DELETE FROM fact_orders",
    "UPDATE fact_orders SET amount = 0",
    "SELECT 1; DROP TABLE fact_orders",
    "WITH x AS (SELECT 1) DELETE FROM fact_orders",
    "ATTACH 'warehouse.duckdb' AS w",
    "COPY fact_orders TO 'out.csv'",
    "SET enable_external_access = true",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM '/etc/passwd'",
    "SELECT email FROM dim_customer",
    'SELECT c."EMAIL" FROM dim_customer c',
    "not sql at all",
])
def test_unsafe_queries_are_refused(wh, sql):
    with pytest.raises(QueryRefused):
        wh.query(sql)
    assert wh.query("SELECT count(*) FROM fact_orders")["rows"] == [[20000]]
    assert wh.audit[0]["sql"] == sql and wh.audit[0]["status"] != "ok"


def test_blocked_column_is_not_in_select_star_or_schema(wh):
    assert "email" not in wh.query("SELECT * FROM dim_customer")["columns"]
    assert "email" not in wh.describe()["dim_customer"]


def test_large_results_are_cut_and_flagged(wh):
    r = wh.query("SELECT * FROM fact_orders")
    assert len(r["rows"]) == MAX_ROWS and r["truncated"]


def test_tools_are_registered_and_refusals_are_readable(tmp_path, monkeypatch):
    monkeypatch.setenv("WAREHOUSE", str(tmp_path / "w.duckdb"))
    main._wh = None
    names = {t.name for t in asyncio.run(main.mcp.list_tools())}
    assert names == {"describe_tables", "run_query"}
    assert "refused" in json.loads(main.run_query("DROP TABLE fact_orders"))
