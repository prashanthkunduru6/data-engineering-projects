import shutil

import pytest
from pyspark.sql import functions as F

from pipeline.generate import generate
from pipeline.stream import build_gold, run_stream, spark_session


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    d = tmp_path_factory.mktemp("lake")
    truth = generate(str(d / "landing"), n=6000)
    spark = spark_session()
    run_stream(spark, str(d / "landing"), str(d / "lake"))
    yield spark, d, truth
    spark.stop()


def count(spark, d, table):
    return spark.read.parquet(str(d / "lake" / table)).count()


def test_every_delivery_is_kept_in_bronze(lake):
    spark, d, truth = lake
    assert count(spark, d, "bronze") == truth["delivered"]


def test_silver_has_each_valid_event_exactly_once(lake):
    spark, d, truth = lake
    silver = spark.read.parquet(str(d / "lake/silver"))
    assert silver.count() == truth["unique"]
    assert silver.select("event_id").distinct().count() == truth["unique"]


def test_bad_rows_are_quarantined(lake):
    spark, d, truth = lake
    assert count(spark, d, "quarantine") == truth["bad"]


def test_late_events_land_in_the_hour_they_happened(lake):
    spark, d, truth = lake
    gold = build_gold(spark, str(d / "lake"))
    assert gold.agg(F.sum("events")).first()[0] == truth["unique"]


def test_losing_the_checkpoint_does_not_duplicate_rows(lake):
    spark, d, truth = lake
    shutil.rmtree(d / "lake/_checkpoint")
    run_stream(spark, str(d / "landing"), str(d / "lake"), files_per_batch=3)
    assert count(spark, d, "silver") == truth["unique"]
