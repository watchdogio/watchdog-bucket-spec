from datetime import date
import hashlib
from importlib.util import find_spec
import json
from pathlib import Path
import tempfile
import unittest

from viewer import COUNTERS, pages, snapshots

DAY = date(2024, 1, 1)
EPOCH = (DAY - date(1970, 1, 1)).days


def segment(site, batch, second, views, parquet=False):
    folder = site / f"date={DAY}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{batch}.json"
    counts = dict.fromkeys(COUNTERS, 0)
    counts.update(views=views, visits=1, visitors=1, breakdown={"page": {"/shop": views}})
    meta = dict(day=EPOCH, daily=True, end=EPOCH * 86400 + second,
                key=f"watchdog/v1/{site.name}/date={DAY}/{batch}.parquet")
    if parquet:
        import duckdb
        with duckdb.connect(":memory:") as db:
            db.execute("""
                COPY (SELECT * FROM (VALUES
                  ('/shop', 'pageview', 0), ('/shop', '', 20), ('/cart', 'Buy', 0)
                ) AS rows(page, event, visible_seconds))
                TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
            """, [str(path.with_suffix(".parquet"))])
        raw = path.with_suffix(".parquet").read_bytes()
        meta.update(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    path.write_text(json.dumps(dict(schema=2, scope="segment", file=meta, daily=counts)))
    return path


def add_import(site):
    folder = site / "imports" / f"date={DAY}"
    folder.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(dict(file=dict(day=EPOCH), daily=dict.fromkeys(COUNTERS, 0))).encode()
    path = folder / (hashlib.sha256(raw).hexdigest() + ".json")
    path.write_bytes(raw)
    return path


class ViewerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.site = Path(temp.name) / "wd_demo"

    def test_cumulative(self):
        segment(self.site, "z", 1, 5)
        segment(self.site, "a", 2, 8)
        self.assertEqual(snapshots(self.site)[DAY][1]["views"], 8)

    def test_tie(self):
        segment(self.site, "a", 1, 5)
        segment(self.site, "b", 1, 8)
        with self.assertRaises(ValueError):
            snapshots(self.site)

    def test_import(self):
        path = add_import(self.site)
        self.assertEqual(snapshots(self.site)[DAY][0], "import")
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaises(ValueError):
            snapshots(self.site)

    def test_overlap(self):
        add_import(self.site)
        segment(self.site, "a", 1, 5)
        with self.assertRaises(ValueError):
            snapshots(self.site)

    @unittest.skipUnless(find_spec("duckdb"), "optional DuckDB")
    def test_pageviews(self):
        path = segment(self.site, "a", 1, 1, parquet=True)
        segment(self.site, "b", 2, 2, parquet=True)
        pairs = snapshots(self.site)[DAY][2]
        self.assertEqual(pages(pairs), [("/shop", 2)])
        path.with_suffix(".parquet").write_bytes(b"broken")
        with self.assertRaises(ValueError):
            pages(pairs)
