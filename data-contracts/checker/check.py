"""Check a data file against a YAML contract. Exit code 1 blocks the release in CI."""
import argparse
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta

import duckdb
import yaml


@dataclass
class Result:
    rule: str
    passed: bool
    detail: str = ""


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def check(path: str, contract: dict, now: datetime | None = None) -> list[Result]:
    now = now or datetime.now()
    con = duckdb.connect()
    con.read_parquet(path).create_view("t")
    actual = {r[0]: r[1] for r in con.execute("DESCRIBE t").fetchall()}
    one = lambda sql, p=(): con.execute(sql, list(p)).fetchone()[0]
    out: list[Result] = []

    def bad_rows(rule: str, where: str, params=()):
        n = one(f"SELECT count(*) FROM t WHERE {where}", params)
        out.append(Result(rule, n == 0, f"{n:,} bad rows" if n else ""))

    for col, spec in contract["columns"].items():
        if col not in actual:
            out.append(Result(f"{col}: exists", False, "column is missing"))
            continue
        if actual[col] != spec["type"]:
            out.append(Result(f"{col}: type", False, f"expected {spec['type']}, got {actual[col]}"))
            continue                      # value rules mean nothing on the wrong type
        out.append(Result(f"{col}: type", True))
        c = _q(col)
        if spec.get("required"):
            bad_rows(f"{col}: not null", f"{c} IS NULL")
        if spec.get("unique"):
            n = one(f"SELECT count({c}) - count(DISTINCT {c}) FROM t")
            out.append(Result(f"{col}: unique", n == 0, f"{n:,} duplicates" if n else ""))
        if "min" in spec:
            bad_rows(f"{col}: min {spec['min']}", f"{c} < ?", [spec["min"]])
        if "max" in spec:
            bad_rows(f"{col}: max {spec['max']}", f"{c} > ?", [spec["max"]])
        if "allowed" in spec:
            marks = ",".join("?" * len(spec["allowed"]))
            bad_rows(f"{col}: allowed values", f"{c} NOT IN ({marks})", spec["allowed"])
        if spec.get("pii") == "masked":
            bad_rows(f"{col}: masked", f"{c} IS NOT NULL AND NOT regexp_full_match({c}, '[0-9a-f]{{64}}')")

    for col in sorted(set(actual) - set(contract["columns"])):
        out.append(Result(f"{col}: declared", False, "column is not in the contract"))

    if f := contract.get("freshness"):
        if actual.get(f["column"]) == "TIMESTAMP":
            newest = one(f"SELECT max({_q(f['column'])}) FROM t")
            ok = newest is not None and now - newest <= timedelta(hours=f["max_age_hours"])
            out.append(Result(f"fresh within {f['max_age_hours']}h", ok, "" if ok else f"newest row is {newest}"))
    if v := contract.get("volume"):
        n = one("SELECT count(*) FROM t")
        out.append(Result(f"at least {v['min_rows']:,} rows", n >= v["min_rows"], f"{n:,} rows"))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("data")
    ap.add_argument("contract")
    a = ap.parse_args(argv)
    with open(a.contract) as fh:
        contract = yaml.safe_load(fh)
    results = check(a.data, contract)
    for r in results:
        print(f"{'PASS' if r.passed else 'FAIL'}  {r.rule}{'  (' + r.detail + ')' if r.detail else ''}")
    failed = sum(not r.passed for r in results)
    print(f"\n{contract['dataset']}: {len(results) - failed} passed, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
