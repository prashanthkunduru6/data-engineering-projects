"""Exactly-once ingest, and the loop that repairs bad data by itself."""
from dataclasses import dataclass, field

import duckdb
import pyarrow as pa

from lake import Conflict, Lost, merge

QUARANTINE = "_quarantine"


@dataclass
class Report:
    healthy: bool
    steps: list = field(default_factory=list)      # one entry per bad batch
    recomputed: int = 0
    total: int = 0


class Pipeline:
    def __init__(self, lake, project, checks, day_of):
        self.lake, self.project, self.checks, self.day_of = lake, project, checks, day_of
        self.append_only = {*project.sources, QUARANTINE}

    # ---- ingest --------------------------------------------------------------
    def ingest(self, table, batch, rows, tries=50):
        """Add a batch exactly once, even after a crash or with many writers.

        The batch id is saved in the same commit as its rows. So "is the data
        in?" and "did we record it?" can never disagree.
        """
        rows = rows.append_column("_batch", pa.array([batch] * rows.num_rows, pa.string()))
        con = duckdb.connect()
        con.register("rows", rows)
        day = self.day_of[table]
        days = [r[0] for r in con.execute(
            f"SELECT DISTINCT CAST({day} AS DATE)::VARCHAR FROM rows ORDER BY 1").fetchall()]
        new = {d: self.lake.write(con.sql(
            f"SELECT * FROM rows WHERE CAST({day} AS DATE) = DATE '{d}' ORDER BY ALL"
        ).to_arrow_table()) for d in days}

        def change(tables):
            parts = dict(tables.get(table, {}))
            for d, entry in new.items():
                parts[d] = sorted([*parts.get(d, []), entry], key=lambda e: e["file"])
            return {**tables, table: parts}

        for _ in range(tries):
            head = self.lake.head()
            if any(c["meta"].get("batch") == batch for _, c in self.lake.log(head)):
                return None  # already in: a retry after a crash ends here
            try:
                return self.lake.advance("main", head, change(self.lake.commit(head)["tables"]),
                                         f"ingest {table} {batch}", {"batch": batch, "table": table})
            except Lost:
                continue
        raise Lost("too many writers")

    def refresh(self, branch="main", message="build models"):
        """Rebuild reports from whatever raw data the branch holds."""
        while True:
            head = self.lake.head(branch)
            before = self.lake.commit(head)["tables"]
            after, computed = self.project.build(self.lake, before)
            if after == before:
                return computed
            try:
                self.lake.advance(branch, head, after, message)
                return computed
            except Lost:
                continue

    # ---- detection -----------------------------------------------------------
    def failures(self, tables):
        """{check: rows that broke it}. Empty means healthy."""
        bad = {}
        for name, (table, sql) in self.checks.items():
            if tables.get(table):
                found = self.lake.query(sql, tables={table: tables[table]}).to_pylist()
                if found:
                    bad[name] = found
        return bad

    def without(self, tables, batches):
        """The same snapshot as if these batches had never arrived."""
        out = {t: dict(p) for t, p in tables.items()}
        gone = []
        if not batches:
            return out, gone
        ids = ", ".join("'" + b.replace("'", "''") + "'" for b in sorted(batches))
        for t in self.project.sources:
            for day, entries in list(out.get(t, {}).items()):
                kept = []
                for e in entries:
                    con = duckdb.connect()
                    f = f"read_parquet({self.lake.paths([e])})"
                    n = con.execute(f"SELECT count(*) FROM {f} WHERE _batch IN ({ids})").fetchall()[0][0]
                    if not n:
                        kept.append(e)
                        continue
                    gone.append((t, day, con.sql(
                        f"SELECT * FROM {f} WHERE _batch IN ({ids})").to_arrow_table()))
                    if n < e["rows"]:  # a compacted file: keep the innocent rows
                        kept.append(self.lake.write(con.sql(
                            f"SELECT * FROM {f} WHERE _batch NOT IN ({ids})").to_arrow_table()))
                if kept:
                    out[t][day] = sorted(kept, key=lambda e: e["file"])
                else:
                    del out[t][day]
        return out, gone

    def bisect(self, check, head, ignore=()):
        """Find the batch that first broke a check, like `git bisect`.

        Looks at old snapshots instead of guessing, and needs about log2(n)
        looks for n batches.
        """
        history = [(cid, c) for cid, c in self.lake.log(head) if c["meta"].get("batch")][::-1]
        lo, hi, looks = 0, len(history) - 1, 0
        while lo < hi:
            mid = (lo + hi) // 2
            looks += 1
            tables, _ = self.without(history[mid][1]["tables"], ignore)
            if check in self.failures(tables):
                hi = mid
            else:
                lo = mid + 1
        return history[lo][1]["meta"], looks, len(history)

    def by_removal(self, check, tables, batches):
        """Find the bad batch by taking groups away from today's data.

        History can mislead: if the very first batch is bad there is nothing
        normal to compare it with, so the alarm rings later, on an innocent
        batch. Taking half of the suspects away and looking again does not
        depend on the order in which they arrived.
        """
        size, looks = len(self.failures(tables).get(check, [])), 0
        while len(batches) > 1:
            half = batches[:len(batches) // 2]
            looks += 1
            left = self.failures(self.without(tables, half)[0]).get(check, [])
            batches = half if len(left) < size else batches[len(half):]
        return batches[0], looks

    # ---- repair --------------------------------------------------------------
    def heal(self, max_batches=10):
        """Find bad batches, take them out, rebuild, audit, publish."""
        head = self.lake.head()
        base = tables = self.lake.commit(head)["tables"]
        report, removed = Report(healthy=True), []
        while bad := self.failures(tables):
            if len(removed) == max_batches:
                return Report(False, report.steps)
            check = sorted(bad)[0]
            source = self.checks[check][0]
            helped = lambda t: len(self.failures(t).get(check, [])) < len(bad[check])

            meta, looks, n = self.bisect(check, head, removed)
            batch, how = meta["batch"], "history"
            trial, gone = self.without(base, [*removed, batch])
            if not helped(trial):
                suspects = [c["meta"]["batch"] for _, c in self.lake.log(head)
                            if c["meta"].get("table") == source and c["meta"]["batch"] not in removed]
                batch, more = self.by_removal(check, tables, suspects)
                looks, how = looks + more, "removal"
                trial, gone = self.without(base, [*removed, batch])
                if not helped(trial):
                    return Report(False, report.steps)  # we do not know: ask a human
            removed.append(batch)
            tables = trial
            report.steps.append({"check": check, "batch": batch, "found_by": how,
                                 "looks": looks, "batches": n,
                                 "rows": sum(r["_batch"].to_pylist().count(batch) for *_, r in gone)})
        if not removed:
            return report

        # keep the bad rows for later: nothing is ever deleted
        parts = dict(tables.get(QUARANTINE, {}))
        for t, day, rows in gone:
            text = duckdb.connect()
            text.register("r", rows)
            packed = text.sql(
                f"SELECT _batch, '{t}' AS source, to_json(r)::VARCHAR AS row FROM r ORDER BY ALL"
            ).to_arrow_table()
            parts[day] = sorted([*parts.get(day, []), self.lake.write(packed)], key=lambda e: e["file"])
        tables[QUARANTINE] = parts
        report.recomputed, report.total = self.publish(
            base, tables, "heal: quarantine " + ", ".join(removed), {"quarantined": removed})
        return report

    def publish(self, base, wanted, message, meta):
        """Rebuild, audit, publish. New data may keep arriving the whole time."""
        raw = lambda tables: {t: p for t, p in tables.items() if t in self.append_only}
        while True:
            head = self.lake.head()
            now = self.lake.commit(head)["tables"]
            built, computed = self.project.build(
                self.lake, merge(raw(base), raw(wanted), raw(now)))
            worse = set(self.failures(built)) - set(self.failures(now))
            if worse:
                raise Conflict(f"audit failed, nothing published: {sorted(worse)}")
            try:
                self.lake.advance("main", head, built, message, meta)
                return len(computed), sum(len(built.get(m, {})) for m in self.project.order)
            except Lost:
                continue

    def compact(self, table):
        """Join the small files of each day into one."""
        head = self.lake.head()
        tables = self.lake.commit(head)["tables"]
        parts = {}
        for day, entries in tables[table].items():
            parts[day] = entries if len(entries) == 1 else [self.lake.write(duckdb.connect().sql(
                f"SELECT * FROM read_parquet({self.lake.paths(entries)}) ORDER BY ALL").to_arrow_table())]
        return self.lake.advance("main", head, {**tables, table: parts}, f"compact {table}")

    def release(self, batch, fix):
        """Bring a quarantined batch back, repaired by a SQL expression list."""
        head = self.lake.head()
        base = self.lake.commit(head)["tables"]
        tables = {t: dict(p) for t, p in base.items()}
        for day, entries in base.get(QUARANTINE, {}).items():
            keep = []
            for e in entries:
                con = duckdb.connect()
                f = f"read_parquet({self.lake.paths([e])})"
                source, owner = con.execute(f"SELECT any_value(source), any_value(_batch) FROM {f}").fetchall()[0]
                if owner != batch:
                    keep.append(e)
                    continue
                like = next(x for p in base[source].values() for x in p)
                shape = con.sql(f"SELECT * FROM read_parquet({self.lake.paths([like])}) LIMIT 0")
                types = ", ".join(f'"{c}": "{t}"' for c, t in zip(shape.columns, shape.types))
                rows = con.sql(
                    f"SELECT * REPLACE ({fix}) FROM (SELECT unnest(from_json(row, '{{{types}}}')) FROM {f}) "
                    "ORDER BY ALL").to_arrow_table()
                parts = tables.setdefault(source, {})
                parts[day] = sorted([*parts.get(day, []), self.lake.write(rows)], key=lambda x: x["file"])
            if keep:
                tables[QUARANTINE][day] = keep
            else:
                del tables[QUARANTINE][day]
        if self.failures(tables):
            raise Conflict(f"{batch} is still bad after the fix, so it stays in quarantine")
        return self.publish(base, tables, f"release {batch}", {"released": batch})
