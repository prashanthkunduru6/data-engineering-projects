# Data contracts

Describe a dataset in YAML, check each new file against it, and block the release in CI when it breaks the rules.

## Run it

    pip install -r requirements.txt
    python -m checker.sample payments.parquet
    python -m checker.check payments.parquet contracts/payments.yml
    python -m pytest tests

## What it checks

Column types, missing and undeclared columns, nulls, duplicates, value ranges, allowed values, masked personal data, freshness and row count. The tests break a good file in 11 different ways and expect exactly the one matching rule to fail each time.

## Limits

The data is synthetic. The checker reads one Parquet file at a time.
