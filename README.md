# Watchdog bucket format and local metric viewer

Build a report from an offline copy of a single [Watchdog](https://watchdog.io) site's archive. The included Python viewer reads daily counters, computes bounce rates and optionally ranks pages. It neither needs account credentials nor contacts Watchdog.

## Try it with synthetic data

Use Python 3.11 or newer. These commands generate two partial test snapshots and display the later total of **8** views. The first five are already included.

```sh
python3 -m unittest -v
python3 -c 'from test_viewer import Path, segment; site = Path("sample/wd_demo"); segment(site, "a", 1, 5); segment(site, "b", 2, 8)'
python3 viewer.py sample/wd_demo
```

The sample contains only the fields used by the viewer. See [the specification](SPEC.md) for the complete native file layout.

## Read your own archive

1. Use your storage provider's tools with read-only access. Copy a site's date partitions to a private directory outside this checkout. Keep the site ID as the directory name and preserve relative paths. Include JSON sidecars for all desired days. Include matching Parquet files for page reports.
2. Run `python3 viewer.py /path/to/watchdog/v1/wd_YOUR_SITE_ID`. Each row covers one archived UTC day. Duration is total seconds. An empty denominator displays as unknown. Missing dates have no row.
3. For the ten busiest paths per native day, install DuckDB in a virtual environment and add `--pages`. This verifies object length and SHA-256 before querying. Page labels can be sensitive. Keep output private.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install duckdb
.venv/bin/python -m unittest -v
.venv/bin/python viewer.py /path/to/watchdog/v1/wd_YOUR_SITE_ID --pages
```

The optional test builds synthetic Zstandard Parquet files locally. Without DuckDB, only the page test is skipped.

## What this example can tell you

The viewer assumes a trusted, complete copy of published objects. It uses the greatest segment end time as a local approximation of publication order and rejects ties for the latest snapshot. For authoritative selection use the [reporting manifest](https://watchdog.io/docs/api). If multiple imports exist for a day, copy only the registered one. Imports contribute daily totals but have no native rows to rank.

The viewer excludes live pending events and cannot detect a missing final batch. It includes detected bots. A partially copied day can undercount page rankings even when the selected daily summary is complete. Older unsupported sidecars fail validation. Never expose a raw bucket, credentials, signed links, event properties or visitor identifiers in a client-side dashboard.
