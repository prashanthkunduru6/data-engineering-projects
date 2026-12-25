import pytest
import yaml

from checker.check import check, main
from checker.sample import write

CONTRACT = "contracts/payments.yml"


def failures(path):
    with open(CONTRACT) as fh:
        return {r.rule for r in check(path, yaml.safe_load(fh)) if not r.passed}


def test_good_file_passes(tmp_path):
    p = write(str(tmp_path / "p.parquet"))
    assert failures(p) == set()
    assert main([p, CONTRACT]) == 0


@pytest.mark.parametrize("change, rule", [
    ({"payment_id": "'p' || (i % 4999)"}, "payment_id: unique"),
    ({"customer_id": "CASE WHEN i = 9 THEN NULL ELSE 'c' END"}, "customer_id: not null"),
    ({"amount": "(1 + i % 900)::VARCHAR"}, "amount: type"),
    ({"amount": "-5.0::DOUBLE"}, "amount: min 0.01"),
    ({"amount": "60000.0::DOUBLE"}, "amount: max 50000"),
    ({"currency": "'INR'"}, "currency: allowed values"),
    ({"email_hash": "'user' || i || '@example.com'"}, "email_hash: masked"),
    ({"paid_at": "now()::TIMESTAMP - to_hours(30)"}, "fresh within 24h"),
    ({"customer_id": None}, "customer_id: exists"),
    ({"ssn": "'000'"}, "ssn: declared"),
])
def test_each_break_is_caught_and_blocks_ci(tmp_path, change, rule):
    p = write(str(tmp_path / "p.parquet"), **change)
    assert failures(p) == {rule}
    assert main([p, CONTRACT]) == 1


def test_small_file_is_caught(tmp_path):
    assert failures(write(str(tmp_path / "p.parquet"), rows=10)) == {"at least 1,000 rows"}
