"""Make a synthetic payments file. Pass a column expression to break one thing on purpose."""
import sys

import duckdb

GOOD = {
    "payment_id": "'p' || i",
    "customer_id": "'c' || (i % 300)",
    "amount": "(1 + (i * 37) % 900)::DOUBLE",
    "currency": "['USD','EUR','GBP'][1 + i % 3]",
    "paid_at": "(now()::TIMESTAMP - to_minutes((i % 600)::INT))",
    "email_hash": "sha256('user' || i || '@example.com')",
}


def write(path: str, rows: int = 5000, **override) -> str:
    cols = {k: v for k, v in {**GOOD, **override}.items() if v}
    sel = ", ".join(f"{v} AS {k}" for k, v in cols.items())
    duckdb.connect().execute(f"COPY (SELECT {sel} FROM range({int(rows)}) r(i)) TO '{path}' (FORMAT parquet)")
    return path


if __name__ == "__main__":
    write(sys.argv[1] if len(sys.argv) > 1 else "payments.parquet")
