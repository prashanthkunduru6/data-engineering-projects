import pytest

from lab.skew import find_hot_keys, partition_rows, plain_join, salted_join, spark_session, tables, totals

ROWS = 200_000


@pytest.fixture(scope="module")
def data():
    spark = spark_session()
    fact, dim = tables(spark, ROWS)
    yield fact.persist(), dim
    spark.stop()


def test_finds_the_hot_key(data):
    assert find_hot_keys(data[0]) == [0]


def test_salting_gives_the_same_answer(data):
    plain, salted = totals(plain_join(*data)), totals(salted_join(*data, [0]))
    assert plain.keys() == salted.keys()
    for k in plain:
        assert plain[k][0] == salted[k][0]
        assert plain[k][1] == pytest.approx(salted[k][1], abs=0.05)


def test_salting_shrinks_the_largest_partition(data):
    before, after = partition_rows(plain_join(*data)), partition_rows(salted_join(*data, [0]))
    assert sum(before) == sum(after) == ROWS
    assert max(after) < max(before) / 2
