# Spark skew lab

Measures what salting does to a skewed join. 60% of the rows belong to one customer, so one Spark partition does most of the work.

## Run it

    pip install -r requirements.txt        # needs Java 17
    python -m lab.skew
    python -m pytest tests

## Result (4 million rows, 16 partitions)

| | Plain join | Salted join |
|---|---|---|
| Largest partition | 2,493,742 rows | 409,486 rows |
| Time on a 2-core machine | 2.6 s | 2.9 s |

The largest partition is 6 times smaller. It was not faster here: two cores stay busy either way, and salting adds some work. The gain comes on a cluster, where every other executor waits for the largest partition.

Adaptive execution is turned off so the result comes from the technique. In real jobs I would try Spark's own skew handling first.
