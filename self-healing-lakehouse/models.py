"""Models, column-level lineage, and rebuilding only what changed.

Every model output is stored under a fingerprint of its SQL and of the exact
columns it reads. Same fingerprint, same answer, so nothing is computed twice.
A model that never reads `amount` is not rebuilt when only `amount` is fixed.
"""
from dataclasses import dataclass
from datetime import date, timedelta
from functools import cached_property
import json

import duckdb
import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import traverse_scope

from lake import dumps, sha


@dataclass(frozen=True)
class Model:
    name: str
    sql: str
    columns: tuple
    days: int = 1  # how many days of input one day of output needs


class Project:
    def __init__(self, sources, models):
        self.sources, self.models = sources, {m.name: m for m in models}
        self.schema = {t: {c: "VARCHAR" for c in cols} for t, cols in sources.items()}
        self.schema.update({m.name: {c: "VARCHAR" for c in m.columns} for m in models})

    @cached_property
    def reads(self):
        """{model: {input table: columns it actually uses}}, taken from the SQL."""
        out = {}
        for m in self.models.values():
            tree = qualify(sqlglot.parse_one(m.sql, dialect="duckdb"),
                           schema=self.schema, dialect="duckdb")
            used = {}
            for scope in traverse_scope(tree):
                for name, src in scope.sources.items():
                    if isinstance(src, exp.Table):
                        used.setdefault(src.name, set())
                for col in scope.columns:
                    src = scope.sources.get(col.table)
                    if isinstance(src, exp.Table):
                        used[src.name].add(col.name)
            out[m.name] = used
        return out

    @cached_property
    def order(self):
        done, todo = [], dict(self.models)
        while todo:
            ready = [n for n in todo if all(t in done or t in self.sources for t in self.reads[n])]
            if not ready:
                raise ValueError(f"cycle between models: {sorted(todo)}")
            for n in ready:
                done.append(n)
                del todo[n]
        return done

    def impact(self, table, column):
        """Every downstream column that depends on table.column."""
        hit, grew = {(table, column)}, True
        while grew:
            grew = False
            for m in self.models.values():
                for c in m.columns:
                    if (m.name, c) in hit:
                        continue
                    root = lineage(c, m.sql, schema=self.schema, dialect="duckdb")
                    for node in root.walk():
                        if isinstance(node.expression, exp.Table):
                            if (node.expression.name, node.name.split(".")[-1].strip('"')) in hit:
                                hit.add((m.name, c))
                                grew = True
                                break
        return sorted(hit - {(table, column)})

    def build(self, lake, tables):
        """Bring every model up to date. Returns (tables, what was computed)."""
        tables = {t: dict(p) for t, p in tables.items()}
        computed = []
        for name in self.order:
            m, reads = self.models[name], self.reads[name]
            days = sorted({d for t in reads for d in tables.get(t, {})})
            out = {}
            for day in days:
                window = [str(date.fromisoformat(day) - timedelta(i)) for i in range(m.days)]
                inputs = {t: [e for d in sorted(window) for e in tables.get(t, {}).get(d, [])]
                          for t in reads}
                key = sha(dumps([m.sql, day, {
                    t: sorted([e["rows"], *(e["cols"][c] for c in sorted(reads[t]))] for e in es)
                    for t, es in inputs.items()}]))
                cached = lake.root / "cache" / key
                if cached.exists():
                    entry = json.loads(cached.read_text())
                else:
                    entry = lake.write(self._run(lake, m, inputs, day))
                    lake.store.put(f"cache/{key}", dumps(entry).encode())
                    computed.append((name, day))
                if entry["rows"]:
                    out[day] = [entry]
            tables[name] = out
        return tables, computed

    def _run(self, lake, m, inputs, day):
        con = duckdb.connect()
        for t, entries in inputs.items():
            files = lake.paths(entries)
            if files:
                con.execute(f'CREATE VIEW "{t}" AS SELECT * FROM read_parquet({files})')
            else:
                cols = self.sources.get(t) or self.models[t].columns
                con.execute(f'CREATE VIEW "{t}" AS SELECT '
                            + ", ".join(f'NULL AS "{c}"' for c in cols) + " WHERE false")
        con.execute(f"SET VARIABLE day = DATE '{day}'")
        return con.sql(m.sql).to_arrow_table()
