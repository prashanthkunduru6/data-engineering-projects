# Streaming lakehouse

A PySpark Structured Streaming pipeline that stores each event exactly once, even when the source sends duplicates, late events and broken rows.

    landing JSON -> bronze (everything) -> silver (each event once) -> gold (hourly KPIs)
                                       \-> quarantine (broken rows)

## Run it

    pip install -r requirements.txt        # needs Java 17
    python -m pipeline.generate
    python -m pipeline.stream
    python -m pytest tests

## What it shows

- **Retries are safe.** Each batch writes to its own folder and replaces it on a retry.
- **Losing the checkpoint is safe.** A test deletes the checkpoint, replays everything and expects the same silver table. An earlier version failed this test: it reused batch numbers and dropped rows. Folder names now include the checkpoint id.
- **Late events count in the right hour.** Gold is rebuilt from silver by event time.

## Limits

The data is synthetic. Tables are plain Parquet folders, so it runs on a laptop with no services. In production I would use Apache Iceberg with `MERGE INTO`, limit the duplicate lookup to recent partitions, and read from Kafka.
