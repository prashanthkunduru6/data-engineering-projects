"""A small lakehouse table format with git-style commits.

Layout on disk
    objects/<sha>.parquet   immutable data files, named by their content
    commits/<sha>.json      immutable snapshot of EVERY table, plus a parent
    refs/<branch>/<n>       the n-th commit of a branch, created exactly once
    cache/<fingerprint>     finished model outputs that can be reused

A commit covers all tables at once, so a reader can never see raw data from one
moment and reports from another. The only operation that changes what readers
see is creating the next file in refs/, which either happens or does not.
"""
import hashlib, io, json, os, uuid
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

EMPTY = {"parent": None, "message": "root", "meta": {}, "tables": {}}


class Conflict(Exception):
    """Two writers changed the same partition in ways that cannot be combined."""


class Lost(Exception):
    """Another writer moved the branch first."""


def sha(data):
    return hashlib.sha256(data if isinstance(data, bytes) else data.encode()).hexdigest()[:24]


def dumps(obj):
    return json.dumps(obj, sort_keys=True, default=str)


class Store:
    """The only code that touches the disk. Tests replace `step` to crash it."""

    def __init__(self, root):
        self.root = Path(root)
        for d in ("objects", "commits", "refs", "cache"):
            (self.root / d).mkdir(parents=True, exist_ok=True)

    def step(self, name):
        """Called before and after every write. A test can raise here."""

    def put(self, path, data):
        """Write once. Readers see the whole file or no file."""
        target = self.root / path
        if target.exists():
            return
        self.step(f"before {path}")
        tmp = target.with_name(f".{uuid.uuid4().hex}.tmp")
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        self.step(f"half {path}")
        os.replace(tmp, target)
        self.step(f"after {path}")

    def claim(self, path, data):
        """Create `path` only if nobody else has. This is the commit point."""
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        self.step(f"before {path}")
        tmp = target.with_name(f".{uuid.uuid4().hex}.tmp")
        tmp.write_bytes(data)
        try:
            os.link(tmp, target)  # atomic, and fails if the target exists
        except FileExistsError:
            raise Lost(path) from None
        finally:
            tmp.unlink()
        self.step(f"after {path}")

    def read(self, path):
        return (self.root / path).read_bytes()


class Lake:
    def __init__(self, root, store=None):
        self.store = store or Store(root)
        self.root = self.store.root
        if not self._versions("main"):
            try:
                self.store.claim("refs/main/00000000", self._save(EMPTY).encode())
            except Lost:
                pass

    # ---- commits and branches ------------------------------------------------
    def _versions(self, branch):
        d = self.root / "refs" / branch
        return sorted(p.name for p in d.glob("[0-9]*")) if d.exists() else []

    def _save(self, commit):
        body = dumps(commit)
        cid = sha(body)
        self.store.put(f"commits/{cid}.json", body.encode())
        return cid

    def head(self, branch="main"):
        return self.store.read(f"refs/{branch}/{self._versions(branch)[-1]}").decode()

    def commit(self, cid):
        return json.loads(self.store.read(f"commits/{cid}.json"))

    def advance(self, branch, expected, tables, message, meta=None):
        """Move a branch from `expected` to a new commit, or raise Lost."""
        versions = self._versions(branch)
        if self.store.read(f"refs/{branch}/{versions[-1]}").decode() != expected:
            raise Lost(branch)
        cid = self._save({"parent": expected, "message": message,
                          "meta": meta or {}, "tables": tables})
        self.store.claim(f"refs/{branch}/{int(versions[-1]) + 1:08d}", cid.encode())
        return cid

    def log(self, cid):
        """Newest first."""
        while cid:
            c = self.commit(cid)
            yield cid, c
            cid = c["parent"]

    # ---- data files ----------------------------------------------------------
    def write(self, table):
        """Store an Arrow table. Returns its entry, with one hash per column."""
        table = table.combine_chunks()
        buf = io.BytesIO()
        pq.write_table(table, buf)
        data = buf.getvalue()
        name = sha(data)
        self.store.put(f"objects/{name}.parquet", data)
        cols = {}
        for col in table.column_names:
            sink = io.BytesIO()
            one = table.select([col])
            with pa.ipc.new_stream(sink, one.schema) as w:
                w.write_table(one)
            cols[col] = sha(sink.getvalue())
        return {"file": name, "rows": table.num_rows, "cols": cols}

    def paths(self, entries):
        return [str(self.root / "objects" / f"{e['file']}.parquet") for e in entries]

    def query(self, sql, at=None, tables=None):
        """Run SQL against any commit. This is time travel."""
        tables = tables if tables is not None else self.commit(at or self.head())["tables"]
        con = duckdb.connect()
        for name, parts in tables.items():
            files = self.paths(e for p in sorted(parts) for e in parts[p])
            if files:
                con.execute(f'CREATE VIEW "{name}" AS SELECT * FROM read_parquet({files})')
        return con.sql(sql).to_arrow_table()


def merge(base, ours, theirs):
    """Three-way merge of two snapshots, one day of one table at a time.

    One side changed: take that side. Both added files: keep all of them. One
    side removed files while the other added some: do both. If both sides
    removed files from the same day, we cannot know what they meant, so stop.
    """
    out = {}
    for t in sorted({*base, *ours, *theirs}):
        out[t] = {}
        for day in sorted({*base.get(t, {}), *ours.get(t, {}), *theirs.get(t, {})}):
            b, o, h = ({e["file"]: e for e in x.get(t, {}).get(day, [])} for x in (base, ours, theirs))
            if o == h or h == b:
                pick = o
            elif o == b:
                pick = h
            elif b.keys() - o.keys() and b.keys() - h.keys():
                raise Conflict(f"{t}/{day}")
            else:
                gone = (b.keys() - o.keys()) | (b.keys() - h.keys())
                pick = {f: e for f, e in {**o, **h}.items() if f not in gone}
            if pick:
                out[t][day] = [pick[f] for f in sorted(pick)]
    return out
