"""Read archived daily counters from a local copy of one Watchdog site."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import re

COUNTERS = ("views", "visitors", "visits", "bounces", "duration", "events")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def partition_day(folder):
    label = folder.name.removeprefix("date=")
    day = date.fromisoformat(label)
    require(day.isoformat() == label, "Invalid date partition")
    return day


def read_sidecar(path, site, day, imported):
    require(path.is_file() and not path.is_symlink(), "Invalid sidecar")
    raw = path.read_bytes()
    doc = json.loads(raw)
    meta = doc["file"]
    epoch_day = (day - date(1970, 1, 1)).days
    require(meta["day"] == epoch_day, "Partition day mismatch")
    if imported:
        require(hashlib.sha256(raw).hexdigest() == path.stem, "Import digest mismatch")
    else:
        require(doc["schema"] == 2 and doc["scope"] == "segment", "Unsupported schema")
        require(meta["daily"] is True, "Missing daily snapshot")
        key = f"watchdog/v1/{site}/date={day}/{path.stem}.parquet"
        require(meta["key"] == key, "Site or object key mismatch")
        require(type(meta["end"]) is int and meta["end"] // 86400 == epoch_day,
                "Invalid segment end")
    daily = doc["daily"]
    for key in COUNTERS:
        require(type(daily[key]) is int and daily[key] >= 0, "Invalid counter")
    return meta, daily


def snapshots(site_dir):
    require(site_dir.is_dir() and not site_dir.is_symlink(), "Choose one site directory")
    result = {}
    for imported in (False, True):
        parent = site_dir / "imports" if imported else site_dir
        require(not parent.is_symlink(), "Refusing linked import directory")
        for folder in sorted(parent.glob("date=*")):
            require(folder.is_dir() and not folder.is_symlink(), "Invalid partition")
            day = partition_day(folder)
            require(day not in result, "Overlapping native and imported day")
            pairs = []
            for path in sorted(folder.glob("*.json")):
                meta, daily = read_sidecar(path, site_dir.name, day, imported)
                pairs.append((path, meta, daily))
            require(pairs, "Partition lacks JSON snapshots")
            if imported:
                require(len(pairs) == 1, "Multiple imports require a manifest selection")
            else:
                pairs.sort(key=lambda pair: pair[1]["end"])
                if len(pairs) > 1:
                    require(pairs[-1][1]["end"] != pairs[-2][1]["end"],
                            "Tied latest snapshots require a manifest selection")
            result[day] = ("import" if imported else "native", pairs[-1][2], pairs)
    require(result, "No daily snapshots found")
    return result


def pages(pairs):
    """Query only adjacent files. No paths or SQL come from sidecar content."""
    import duckdb

    paths = []
    for sidecar, meta, _ in pairs:
        path = sidecar.with_suffix(".parquet")
        require(path.is_file() and not path.is_symlink(), "Missing or linked Parquet")
        require(not re.search(r"[*?\[\]]", str(path)), "Wildcard in local path")
        require(path.stat().st_size == meta["bytes"], "Wrong Parquet size")
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        require(digest == meta["sha256"], "Parquet digest mismatch")
        paths.append(str(path.resolve()))
    with duckdb.connect(":memory:") as db:
        return db.execute("""
            SELECT page, count(*) AS views
            FROM read_parquet(?, union_by_name=true, hive_partitioning=false)
            WHERE event = 'pageview'
            GROUP BY page ORDER BY views DESC, page LIMIT 10
        """, [paths]).fetchall()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("site", type=Path)
    parser.add_argument("--pages", action="store_true", help="verify and query native Parquet")
    args = parser.parse_args()
    data = snapshots(args.site)
    print("UTC date    source      views  visitors    visits   bounces  duration    events    bounce")
    for day, (kind, counters, pairs) in sorted(data.items()):
        values = " ".join(f"{counters[k]:9d}" for k in COUNTERS)
        rate = counters["bounces"] / counters["visits"] if counters["visits"] else None
        ratio = f"{rate:.1%}" if rate is not None else "unknown"
        print(f"{day}  {kind:6} {values} {ratio:>9}")
        if args.pages:
            if kind == "import":
                print("  Page detail excluded for imports")
            else:
                for page, views in pages(pairs):
                    print(f"  {views:8d}  {json.dumps(page, ensure_ascii=True)}")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, OSError, ValueError, ImportError) as exc:
        message = str(exc) if type(exc) is ValueError else "Check local files, schema and dependencies"
        raise SystemExit(message) from None
