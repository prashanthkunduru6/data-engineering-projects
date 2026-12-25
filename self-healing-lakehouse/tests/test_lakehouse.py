import os
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))
from heal import QUARANTINE
from lake import Conflict, Store, merge
from shop import batches, fx, in_cents, pipeline, sent_again, table

DAYS, PER_DAY = 5, 4
FIX = "CAST(amount / 100 AS DECIMAL(18, 2)) AS amount"
GOOD = list(batches(DAYS, PER_DAY, 60))


def load(p, broken=(), twice=(), skip=(), upto=None):
    p.ingest("fx", "fx", fx(DAYS))
    for name, rows in GOOD[:upto]:
        if name in skip:
            continue
        p.ingest("payments", name, table(in_cents(rows) if name in broken else rows))
        if name in twice:
            p.ingest("payments", f"{name}-again", table(sent_again(rows)))
    p.refresh()
    return p


def reports(p):
    """What a reader sees, without file names or commit ids."""
    tables = p.lake.commit(p.lake.head())["tables"]
    return {m: {d: p.lake.query(f'SELECT * FROM "{m}" ORDER BY ALL', tables={m: {d: e}}).to_pylist()
                for d, e in tables.get(m, {}).items()} for m in p.project.order}


@pytest.fixture(scope="module")
def clean(tmp_path_factory):
    return reports(load(pipeline(tmp_path_factory.mktemp("clean"))))


# ---- healing ----------------------------------------------------------------
def test_healed_reports_equal_a_world_where_the_bad_batch_never_came(tmp_path):
    p = load(pipeline(tmp_path / "a"), broken=["b009"])
    r = p.heal()
    assert r.healthy and [s["batch"] for s in r.steps] == ["b009"]
    assert reports(p) == reports(load(pipeline(tmp_path / "b"), skip=["b009"]))


def test_two_different_disasters_are_both_found(tmp_path, clean):
    p = load(pipeline(tmp_path), broken=["b006"], twice=["b013"])
    r = p.heal()
    assert r.healthy and {s["batch"] for s in r.steps} == {"b006", "b013-again"}
    p.release("b006", FIX)
    assert reports(p) == clean


@pytest.mark.parametrize("bad", ["b000", "b010", "b019"])
def test_fixed_batch_comes_back_and_reports_are_perfect(tmp_path, clean, bad):
    p = load(pipeline(tmp_path), broken=[bad])
    assert p.heal().healthy
    p.release(bad, FIX)
    assert reports(p) == clean
    assert not p.lake.commit(p.lake.head())["tables"].get(QUARANTINE)


def test_bisect_needs_few_looks(tmp_path):
    p = load(pipeline(tmp_path), broken=["b011"])
    meta, looks, n = p.bisect("amount_spread", p.lake.head())
    assert meta["batch"] == "b011" and n == 21 and looks <= 5


def test_no_row_is_ever_lost(tmp_path):
    p = load(pipeline(tmp_path), broken=["b009"])
    p.heal()
    kept = p.lake.query("SELECT count(*) FROM payments").column(0)[0].as_py()
    held = p.lake.query(f"SELECT count(*) FROM {QUARANTINE}").column(0)[0].as_py()
    assert (kept, held) == (19 * 60, 60)


def test_wrong_fix_is_refused_and_readers_never_see_it(tmp_path):
    p = load(pipeline(tmp_path), broken=["b009"])
    p.heal()
    before = p.lake.head()
    with pytest.raises(Conflict):
        p.release("b009", "amount AS amount")
    assert p.lake.head() == before


def test_it_asks_for_a_human_when_removing_the_batch_does_not_help(tmp_path):
    p = load(pipeline(tmp_path))
    p.checks = {"impossible": ("payments", "SELECT 1 AS always_fails")}
    before = p.lake.head()
    assert not p.heal().healthy
    assert p.lake.head() == before


def test_healing_works_after_small_files_were_joined(tmp_path):
    p = load(pipeline(tmp_path / "a"), broken=["b009"])
    p.compact("payments")
    assert p.heal().healthy
    assert reports(p) == reports(load(pipeline(tmp_path / "b"), skip=["b009"]))


def test_data_that_arrives_during_healing_is_kept(tmp_path, clean):
    p = load(pipeline(tmp_path), broken=["b009"], upto=18)
    real, late = p.project.build, iter(GOOD[18:])

    def build(lake, tables):  # new batches land while the repair is running
        done = real(lake, tables)
        for name, rows in [next(late, (None, None))]:
            if name:
                p.ingest("payments", name, table(rows))
        return done

    p.project.build = build
    assert p.heal().healthy
    p.project.build = real
    p.release("b009", FIX)
    p.refresh()
    assert reports(p) == clean


# ---- crashes and many writers -----------------------------------------------
class Crash(Exception):
    pass


class CrashingStore(Store):
    """Dies at the n-th step, like a machine losing power."""
    n = None

    def step(self, name):
        if self.n is not None:
            self.n -= 1
            if self.n < 0:
                raise Crash(name)


def test_crash_anywhere_and_the_reports_are_still_perfect(tmp_path):
    """Kill the pipeline before, during and after its writes, then restart it.

    Tries every 10th step. CRASH_EVERY=1 tries all of them, as GitHub does.
    """
    small = GOOD[:6]

    def everything(p):
        p.ingest("fx", "fx", fx(DAYS))
        for name, rows in small:
            p.ingest("payments", name, table(in_cents(rows) if name == "b002" else rows))
        p.refresh()
        assert p.heal().healthy
        head = p.lake.commit(p.lake.head())
        if head["tables"].get(QUARANTINE):
            p.release("b002", FIX)

    truth = pipeline(tmp_path / "truth")
    counter = CrashingStore(tmp_path / "count")
    counter.n = 10 ** 9
    everything(pipeline(tmp_path / "count", counter))
    steps = 10 ** 9 - counter.n
    everything(truth)
    expect = reports(truth)
    assert steps > 150

    for n in range(0, steps, int(os.environ.get("CRASH_EVERY", 10))):
        root = tmp_path / f"crash{n}"
        store = CrashingStore(root)
        store.n = n
        try:
            everything(pipeline(root, store))
        except Crash:
            pass
        p = pipeline(root)  # restart after the crash, with a normal disk
        p.lake.query("SELECT 1", at=p.lake.head())  # readers still have a valid snapshot
        everything(p)
        assert reports(p) == expect, f"wrong after a crash at step {n}"


def test_eight_writers_at_once_lose_nothing_and_repeat_nothing(tmp_path, clean):
    pipeline(tmp_path).ingest("fx", "fx", fx(DAYS))
    errors = []

    def writer(k):
        try:
            p = pipeline(tmp_path)
            for name, rows in GOOD:  # most batches are sent by many writers
                if (k * 7 + int(name[1:])) % 3 or k == 0:
                    p.ingest("payments", name, table(rows), tries=500)
        except Exception as e:
            errors.append(e)

    ts = [threading.Thread(target=writer, args=(k,)) for k in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    p = pipeline(tmp_path)
    p.refresh()
    assert not errors
    assert p.lake.query("SELECT count(*) FROM payments").column(0)[0].as_py() == 20 * 60
    assert reports(p) == clean


# ---- doing only the work that is needed --------------------------------------
def test_nothing_is_rebuilt_when_nothing_changed(tmp_path):
    assert load(pipeline(tmp_path)).refresh() == []


def test_reports_that_never_read_amount_are_not_rebuilt(tmp_path):
    """Only `amount` was wrong, so decline_rate was right all along."""
    p = load(pipeline(tmp_path), broken=["b009"])
    sick = p.lake.commit(p.lake.head())["tables"]["decline_rate"]
    p.heal()
    real, rebuilt = p.project.build, set()

    def build(lake, tables):
        out = real(lake, tables)
        rebuilt.update(m for m, _ in out[1])
        return out

    p.project.build = build
    p.release("b009", FIX)
    assert "merchant_daily" in rebuilt and "decline_rate" not in rebuilt
    assert p.lake.commit(p.lake.head())["tables"]["decline_rate"] == sick


def test_lineage_is_read_from_the_sql(tmp_path):
    hit = pipeline(tmp_path).project.impact("payments", "amount")
    assert ("company_daily", "revenue") in hit and ("card_velocity", "spent") in hit
    assert ("merchant_daily", "payments") not in hit
    assert not [t for t, _ in hit if t == "decline_rate"]


# ---- snapshots ---------------------------------------------------------------
def test_time_travel_shows_the_old_numbers(tmp_path):
    p = load(pipeline(tmp_path), broken=["b009"])
    sick = p.lake.head()
    old = p.lake.query("SELECT sum(revenue) FROM company_daily").to_pylist()
    p.heal()
    assert p.lake.query("SELECT sum(revenue) FROM company_daily", at=sick).to_pylist() == old
    assert p.lake.query("SELECT sum(revenue) FROM company_daily").to_pylist() != old


def test_merge_rules():
    f = lambda *names: {"t": {"d": [{"file": n} for n in names]}}
    assert merge(f("a"), f("a", "b"), f("a", "c")) == f("a", "b", "c")
    assert merge(f("a", "b"), f("a"), f("a", "b", "c")) == f("a", "c")
    with pytest.raises(Conflict):
        merge(f("a"), f("b"), f("c"))
