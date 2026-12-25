"""Write synthetic device events as JSON files, the way a topic would deliver them.

The stream is deliberately messy: some events are delivered twice, some arrive
hours late, and some are malformed. The generator returns the ground truth so
tests can check the pipeline against it.
"""
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

START = datetime(2026, 1, 1)


def generate(out: str, n: int = 20_000, files: int = 10, dup: float = 0.05,
             late: float = 0.03, bad: float = 0.01, seed: int = 7) -> dict:
    rng = random.Random(seed)
    rows, truth = [], {"unique": 0, "duplicates": 0, "late": 0, "bad": 0}
    for i in range(n):
        ts = START + timedelta(seconds=i * 4)
        ev = {"event_id": f"e{i:07d}", "device_id": f"d{rng.randrange(500):04d}",
              "event_type": rng.choice(["connect", "drop", "throughput"]),
              "value": round(rng.uniform(1, 900), 2), "event_time": ts.isoformat()}
        pos = i
        if rng.random() < bad:
            ev["event_id" if rng.random() < .5 else "event_time"] = None
            truth["bad"] += 1
        else:
            truth["unique"] += 1
            if rng.random() < late:           # delivered well after it happened
                pos = min(n - 1, i + rng.randrange(n // 10, n // 3))
                truth["late"] += 1
            if rng.random() < dup:            # delivered twice, possibly in another file
                rows.append((min(n - 1, pos + rng.randrange(1, n // 4)), ev))
                truth["duplicates"] += 1
        rows.append((pos, ev))
    rows.sort(key=lambda r: r[0])
    path = Path(out)
    path.mkdir(parents=True, exist_ok=True)
    size = len(rows) // files + 1
    for f in range(files):
        chunk = rows[f * size:(f + 1) * size]
        (path / f"part-{f:03d}.json").write_text("\n".join(json.dumps(e) for _, e in chunk))
    truth["delivered"] = len(rows)
    return truth


if __name__ == "__main__":
    print(generate("data/landing"))
