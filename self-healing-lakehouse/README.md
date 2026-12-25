# Self-healing lakehouse

A bad batch lands on Friday. By Monday it has spread into every report. Someone now has to find which of hundreds of loads caused it, take only that data out, rebuild only what it touched, and do all this while new data keeps arriving and people keep reading the reports.

This project does that by itself. It is a small lakehouse table format, a model builder and a repair loop, written from scratch in about 700 lines of Python.

## See it work

    pip install -r requirements.txt
    python demo.py

The demo loads 73 batches of card payments and breaks two of them on purpose. One supplier sends cents instead of dollars. Another batch is delivered twice with new ids. Revenue jumps from 236,275.70 to 565,176.35.

    amount_spread failed
      caused by batch b037, found after looking at 7 of 74 snapshots
      80 rows moved to quarantine

    same_payment_new_id failed
      caused by batch b051-again, found after looking at 6 of 74 snapshots
      80 rows moved to quarantine

    rebuilt 23 of 60 report partitions, then published in one step

Then the cents batch is corrected and brought back, and revenue is exactly 236,275.70 again.

## How it works

```mermaid
flowchart LR
  A[New batch] -->|exactly once| B[Commit: a snapshot of every table]
  B --> C{Checks pass?}
  C -->|yes| R[Readers]
  C -->|no| D[Search old snapshots for the bad batch]
  D --> E[Move its rows to quarantine]
  E --> F[Rebuild only what it touched]
  F --> G{Checks pass now?}
  G -->|yes, publish in one step| R
  G -->|no| H[Change nothing, ask a person]
```

**One commit covers all tables** (`lake.py`). Data files are named by their content and never change. A commit lists the files of every table, and publishing is the creation of one small file, which either happens or does not. So a reader never sees new raw data next to old reports. The id of a batch is saved in the same commit as its rows, which is what makes a retry safe.

**Finding the cause** (`heal.py`). It searches old snapshots the way `git bisect` searches code, so 74 loads need about 7 looks. History can mislead: if the very first batch is bad, there is nothing normal to compare it with, and the alarm rings later on an innocent batch. When removing the suspect does not help, a second search takes groups of batches out of today's data instead, which does not depend on arrival order.

**Rebuilding only what changed** (`models.py`). Lineage is read from the SQL itself, column by column. Each output is saved under a fingerprint of its SQL and the exact columns it reads. The decline-rate report never reads `amount`, so fixing amounts does not rebuild it.

**Data that arrives during a repair.** The repair is merged with whatever landed in the meantime, like merging two branches in git. If both sides removed files from the same day, it stops instead of guessing.

**Nothing is deleted.** Bad rows wait in a quarantine table. `release` applies a fix, runs the checks again, and refuses if the rows are still bad.

## How I know it works

    python -m pytest tests                  # about 2 minutes
    CRASH_EVERY=1 python -m pytest tests    # every crash point, about 10 minutes

- The pipeline is killed before, during and after each of its writes, restarted, and the final reports are compared with a run that never crashed. GitHub tries every point on each push.
- Eight writers send overlapping batches at the same time. No row is lost or stored twice.
- After a repair, the reports equal those of a world where the bad batch never arrived. After the fix, they equal those of a world where it was never bad.
- New batches land in the middle of a repair and are kept.
- A wrong fix is refused, and readers never see it.

## Limits

The data is made up. It runs on one machine and a local disk. On S3 the publish step would use a conditional write in place of a hard link. The search finds the batch that sets off a check, so it is only as good as the checks, and a problem spread over many small batches would go to a person. Old files are never cleaned up.

Iceberg, Delta Lake, Nessie and dbt solve parts of this at real scale. I wrote it to understand, and to show, how the parts have to fit together.
