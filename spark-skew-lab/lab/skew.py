"""Measure a skewed join before and after salting the hot key.

Adaptive execution is off on purpose, so the difference comes from the technique
and not from Spark's own skew handling.
"""
import json
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

PARTITIONS = 16
SALT = 16


def spark_session() -> SparkSession:
    return (SparkSession.builder.master("local[2]").appName("skew-lab")
            .config("spark.sql.shuffle.partitions", PARTITIONS)
            .config("spark.sql.adaptive.enabled", False)
            .config("spark.sql.autoBroadcastJoinThreshold", -1)
            .config("spark.driver.memory", "3g")
            .config("spark.ui.enabled", False).getOrCreate())


def tables(spark: SparkSession, rows: int, hot: float = 0.6) -> tuple[DataFrame, DataFrame]:
    """`hot` of all fact rows share customer 0, like one very large account."""
    fact = spark.range(rows).select(
        F.when(F.rand(1) < hot, F.lit(0)).otherwise((F.rand(2) * 5000).cast("int")).alias("customer_id"),
        (F.rand(3) * 100).alias("amount"))
    dim = spark.range(5000).select(F.col("id").cast("int").alias("customer_id"),
                                   F.concat(F.lit("segment_"), F.col("id") % 8).alias("segment"))
    return fact, dim


def plain_join(fact: DataFrame, dim: DataFrame) -> DataFrame:
    return fact.join(dim, "customer_id")


def salted_join(fact: DataFrame, dim: DataFrame, hot_keys: list[int]) -> DataFrame:
    """Salt only the hot keys. The small side is copied once per salt for those keys."""
    is_hot = F.col("customer_id").isin(hot_keys)
    f = fact.withColumn("salt", F.when(is_hot, (F.rand(4) * SALT).cast("int")).otherwise(F.lit(0)))
    d = dim.withColumn("salt", F.explode(F.when(is_hot, F.sequence(F.lit(0), F.lit(SALT - 1)))
                                         .otherwise(F.array(F.lit(0)))))
    return f.join(d, ["customer_id", "salt"]).drop("salt")


def find_hot_keys(fact: DataFrame, share: float = 0.05) -> list[int]:
    sample = fact.sample(0.01, seed=5).persist()
    n = sample.count()
    keys = [r[0] for r in sample.groupBy("customer_id").count().filter(F.col("count") > n * share).collect()]
    sample.unpersist()
    return keys


def partition_rows(df: DataFrame) -> list[int]:
    got = {r[0]: r[1] for r in df.groupBy(F.spark_partition_id().alias("p")).count().collect()}
    return [got.get(i, 0) for i in range(PARTITIONS)]


def totals(df: DataFrame) -> dict:
    return {r[0]: (r[1], round(r[2], 2)) for r in df.groupBy("segment").agg(F.count("*"), F.sum("amount")).collect()}


def run(rows: int = 4_000_000) -> dict:
    spark = spark_session()
    fact, dim = tables(spark, rows)
    fact = fact.persist()
    fact.count()
    hot = find_hot_keys(fact)
    out = {"rows": rows, "hot_keys": hot}
    for name, df in (("plain", plain_join(fact, dim)), ("salted", salted_join(fact, dim, hot))):
        t = time.perf_counter()
        parts = partition_rows(df)
        out[name] = {"rows_per_partition": parts, "largest": max(parts), "seconds": round(time.perf_counter() - t, 1)}
    spark.stop()
    return out


if __name__ == "__main__":
    result = run()
    with open("result.json", "w") as fh:
        json.dump(result, fh, indent=2)
    print(json.dumps(result))
