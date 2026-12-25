"""Break a data platform on purpose and watch it repair itself."""
import tempfile

from shop import batches, fx, in_cents, pipeline, sent_again, table

DAYS = 12


def main():
    p = pipeline(tempfile.mkdtemp())
    p.ingest("fx", "fx", fx(DAYS))
    good = list(batches(DAYS))
    for name, rows in good:
        p.ingest("payments", name, table(in_cents(rows) if name == "b037" else rows))
        if name == "b051":
            p.ingest("payments", "b051-again", table(sent_again(rows)))
    p.refresh()
    total = "SELECT sum(revenue) FROM company_daily"
    sick = p.lake.head()
    print(f"revenue with bad data   {p.lake.query(total).column(0)[0].as_py():>14,}")
    print("reports that use amount:", ", ".join(f"{t}.{c}" for t, c in p.project.impact("payments", "amount")))

    r = p.heal()
    for s in r.steps:
        print(f"\n{s['check']} failed\n  caused by batch {s['batch']}, found after looking at "
              f"{s['looks']} of {s['batches']} snapshots\n  {s['rows']} rows moved to quarantine")
    print(f"\nrebuilt {r.recomputed} of {r.total} report partitions, then published in one step")
    print(f"revenue after healing   {p.lake.query(total).column(0)[0].as_py():>14,}")

    n, _ = p.release("b037", "CAST(amount / 100 AS DECIMAL(18, 2)) AS amount")
    print(f"\nbatch b037 fixed and brought back, {n} partitions rebuilt")
    print(f"revenue, final          {p.lake.query(total).column(0)[0].as_py():>14,}")
    print(f"revenue, before healing {p.lake.query(total, at=sick).column(0)[0].as_py():>14,}  (time travel)")


if __name__ == "__main__":
    main()
