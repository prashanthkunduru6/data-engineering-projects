"""A made-up card payments company: data, models, checks, and two disasters."""
import random
from datetime import datetime, timedelta
from decimal import Decimal

import pyarrow as pa

from heal import Pipeline
from lake import Lake
from models import Model, Project

START = datetime(2026, 3, 1)
RATES = {"USD": "1", "EUR": "1.09", "GBP": "1.27"}

SOURCES = {
    "payments": ("event_id", "card", "merchant", "currency", "amount", "status", "paid_at", "_batch"),
    "fx": ("day", "currency", "rate", "_batch"),
}

MODELS = [
    Model("payments_usd", """
        SELECT p.event_id, p.card, p.merchant, p.status, p.paid_at,
               CAST(round(p.amount * f.rate, 2) AS DECIMAL(18, 2)) AS usd
        FROM (SELECT * FROM payments
              QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY paid_at, _batch) = 1) p
        JOIN fx f ON f.currency = p.currency AND f.day = CAST(p.paid_at AS DATE)
        ORDER BY ALL""", ("event_id", "card", "merchant", "status", "paid_at", "usd")),
    Model("merchant_daily", """
        SELECT merchant, CAST(sum(usd) AS DECIMAL(18, 2)) AS revenue, count(*) AS payments
        FROM payments_usd WHERE status = 'paid' GROUP BY merchant ORDER BY ALL""",
          ("merchant", "revenue", "payments")),
    Model("company_daily", """
        SELECT CAST(sum(revenue) AS DECIMAL(18, 2)) AS revenue, max(revenue) AS best_merchant
        FROM merchant_daily""", ("revenue", "best_merchant")),
    Model("decline_rate", """
        SELECT merchant, CAST(round(avg(CASE WHEN status = 'declined' THEN 1 ELSE 0 END), 4)
                              AS DECIMAL(6, 4)) AS declined
        FROM payments GROUP BY merchant ORDER BY ALL""", ("merchant", "declined")),
    Model("card_velocity", """
        SELECT card, count(*) AS uses, CAST(sum(usd) AS DECIMAL(18, 2)) AS spent
        FROM payments_usd WHERE CAST(paid_at AS DATE) > getvariable('day') - 7
        GROUP BY card HAVING count(*) > 3 ORDER BY ALL""", ("card", "uses", "spent"), days=7),
]

# Each check returns the rows that break it.
CHECKS = {
    "amount_spread": ("payments", """
        SELECT CAST(paid_at AS DATE) AS day FROM payments GROUP BY 1
        HAVING quantile_cont(amount, 0.98) > 30 * (SELECT median(amount) FROM payments)"""),
    "same_payment_new_id": ("payments", """
        SELECT card, merchant, amount, paid_at FROM payments
        GROUP BY ALL HAVING count(DISTINCT event_id) > 1"""),
}


def batches(days=12, per_day=6, size=80, seed=7):
    """(batch id, rows). Some events arrive a day late, as in real life."""
    rng, n = random.Random(seed), 0
    for b in range(days * per_day):
        base, rows = START + timedelta(hours=24 / per_day * b), []
        for _ in range(size):
            n += 1
            late = timedelta(days=1) if rng.random() < .04 and b >= per_day else timedelta(0)
            rows.append({
                "event_id": f"e{n:07d}", "card": f"c{rng.randrange(400):04d}",
                "merchant": f"m{rng.randrange(25):02d}", "currency": rng.choice(list(RATES)),
                "amount": Decimal(str(round(rng.lognormvariate(3.4, .7), 2))),
                "status": "declined" if rng.random() < .06 else "paid",
                "paid_at": base + timedelta(seconds=rng.randrange(int(86400 / per_day))) - late})
        yield f"b{b:03d}", rows


def table(rows):
    return pa.Table.from_pylist(rows, pa.schema([
        ("event_id", pa.string()), ("card", pa.string()), ("merchant", pa.string()),
        ("currency", pa.string()), ("amount", pa.decimal128(18, 2)), ("status", pa.string()),
        ("paid_at", pa.timestamp("us"))]))


def fx(days):
    rows = [{"day": (START + timedelta(d)).date(), "currency": c, "rate": Decimal(r)}
            for d in range(days) for c, r in RATES.items()]
    return pa.Table.from_pylist(rows, pa.schema([
        ("day", pa.date32()), ("currency", pa.string()), ("rate", pa.decimal128(10, 4))]))


def in_cents(rows):
    """Disaster 1: one supplier starts sending cents where we expect dollars."""
    return [{**r, "amount": r["amount"] * 100} for r in rows]


def sent_again(rows):
    """Disaster 2: a batch is delivered twice, the second time with new ids."""
    return [{**r, "event_id": "x" + r["event_id"]} for r in rows]


def pipeline(root, store=None):
    return Pipeline(Lake(root, store), Project(SOURCES, MODELS), CHECKS,
                    {"payments": "paid_at", "fx": "day"})
