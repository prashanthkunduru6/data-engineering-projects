"""Structured Streaming job: landing JSON -> bronze -> silver (exactly once) -> gold.

How a replay stays harmless:
  * every batch writes to a folder named <checkpoint id>-<batch id> and overwrites it,
    so a retried batch replaces its own output
  * a new checkpoint gets a new id, so its batch 0 can never overwrite an old batch 0
  * silver only takes event_ids that no other batch has written
Losing the checkpoint and reading everything again therefore gives the same silver
table. Bronze keeps the second read too, because it records every delivery.
"""
import argparse
import json
import os

from pyspark.sql import DataFrame, SparkSession, functions as F

SCHEMA = "event_id string, device_id string, event_type string, value double, event_time timestamp"


def spark_session() -> SparkSession:
    return (SparkSession.builder.master("local[2]").appName("streaming-lakehouse")
            .config("spark.sql.shuffle.partitions", 4)
            .config("spark.ui.enabled", False)
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def _exists(path: str) -> bool:
    return os.path.isdir(path) and any(d.startswith("batch=") for d in os.listdir(path))


def _batch_name(root: str, batch_id: int) -> str:
    with open(f"{root}/_checkpoint/metadata") as fh:
        return f"{json.load(fh)['id'][:8]}-{batch_id}"


def write_batch(df: DataFrame, batch_id: int, root: str) -> None:
    batch = _batch_name(root, batch_id)
    spark = df.sparkSession
    df = df.withColumn("ingested_at", F.current_timestamp()).persist()
    df.write.mode("overwrite").parquet(f"{root}/bronze/batch={batch}")

    valid = F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
    df.filter(~valid).write.mode("overwrite").parquet(f"{root}/quarantine/batch={batch}")

    fresh = df.filter(valid).dropDuplicates(["event_id"])
    silver = f"{root}/silver"
    if _exists(silver):
        # ids written by any other batch; this batch's own folder is replaced
        seen = spark.read.parquet(silver).filter(F.col("batch") != batch).select("event_id")
        fresh = fresh.join(seen, "event_id", "left_anti")
    fresh.withColumn("event_date", F.to_date("event_time")) \
         .localCheckpoint() \
         .write.mode("overwrite").parquet(f"{silver}/batch={batch}")
    df.unpersist()


def run_stream(spark: SparkSession, landing: str, root: str, files_per_batch: int = 2) -> None:
    (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", files_per_batch).json(landing)
     .writeStream.foreachBatch(lambda df, i: write_batch(df, i, root))
     .option("checkpointLocation", f"{root}/_checkpoint")
     .trigger(availableNow=True).start().awaitTermination())


def build_gold(spark: SparkSession, root: str) -> DataFrame:
    """Hourly KPIs. Rebuilt from silver, so late events land in the hour they happened."""
    gold = (spark.read.parquet(f"{root}/silver")
            .groupBy(F.date_trunc("hour", "event_time").alias("hour"), "event_type")
            .agg(F.count("*").alias("events"), F.countDistinct("device_id").alias("devices"),
                 F.round(F.avg("value"), 2).alias("avg_value")))
    gold.coalesce(1).write.mode("overwrite").parquet(f"{root}/gold/hourly_kpi")
    return spark.read.parquet(f"{root}/gold/hourly_kpi")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", default="data/landing")
    ap.add_argument("--root", default="data/lake")
    a = ap.parse_args()
    s = spark_session()
    run_stream(s, a.landing, a.root)
    build_gold(s, a.root).orderBy("hour", "event_type").show(6)
    for t in ("bronze", "silver", "quarantine"):
        print(f"{t:<11}{s.read.parquet(f'{a.root}/{t}').count():>8,}")
