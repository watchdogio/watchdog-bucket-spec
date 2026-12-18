# Reading Watchdog v1 archives

This guide describes the [public storage format](https://watchdog.io/docs/storage) and an implementation strategy for an independent reader. Prefix version v1 and JSON schema 2 evolve separately.

## Discover a day

Keys are relative to the bucket root. Each site has separate UTC partitions. Treat batch names as opaque and preserve their case.

```text
watchdog/v1/SITE_ID/
  date=YYYY-MM-DD/
    BATCH.json
    BATCH.parquet
  imports/date=YYYY-MM-DD/
    SHA256.json
    filters-SHA256.json.gz
```

Pair files by basename within one partition. Keep data from different accounts and sites separate. Ignore unrelated objects. Batches may seal on a size threshold, UTC rollover or earlier flush. A quiet day may be missing while events are still pending.

## Read a native sidecar

The JSON root has `schema = 2` and `scope = "segment"`. Ignore unknown additive fields. Reject unsupported schemas until a compatible decoder is available.

| Field | Interpretation |
| --- | --- |
| `file.id`, `file.key` | Batch identity and full relative Parquet key. Verify the expected site and partition before reading a sibling file. |
| `file.day` | Integer UTC days since 1970-01-01. |
| `file.start`, `file.end` | First and last row timestamps in Unix seconds. |
| `file.last_hit` | Optional last non-timing timestamp when timing rows trail hits. Zero can mark a timing-only batch. |
| `file.rows`, `file.bytes`, `file.sha256` | Row count, object length and lowercase hexadecimal SHA-256 of the Parquet bytes. |
| `file.daily` | Boolean flag indicating daily snapshot availability. |
| `file.index` | Map of dimension names to complete sets of values for selected dimensions. Missing keys mean unknown. Prune only when a present index excludes all matching values, including any aliases. |
| `summary` | Statistics computed for this segment alone. |
| `daily` | Cumulative statistics through this segment for the current UTC day. |

Both statistics objects contain nonnegative integer counters and a `breakdown` map. `views` counts pageviews and `events` counts custom actions. `visitors` counts distinct daily visitors. `visits` counts sessions. `bounces` counts single-pageview visits without another hit. `duration` accumulates visit seconds. A second hit can reduce the cumulative bounce count. Never pick snapshots by taking the maximum of each field.

A breakdown maps a dimension to label/count pairs. For example, `daily.breakdown.page["/catalog"]` counts views of a path. The event breakdown counts custom actions. Some values may be grouped or unavailable. Escape all labels as untrusted text.

## Read native rows

Read Zstandard-compressed Parquet by column name. Handle columns added over time independently. The site comes from the object key.

| Column | Type | Use |
| --- | --- | --- |
| `timestamp_utc_seconds` | Int64 | Collector receipt time |
| `daily_visitor` | UInt64 | Site and day scoped visitor ID. Preserve integer precision with BigInt or decimal strings. |
| `event`, `page` | UTF8 | Action or pageview name and path |
| `source`, `medium`, `campaign`, `country`, `device`, `browser`, `os` | UTF8 | Acquisition, geography and client labels |
| `properties_json` | UTF8 | Serialized event properties. Treat as sensitive. |
| `traffic`, `bot`, `bot_operator`, `bot_type`, `bot_reason` | UTF8 | Classification and optional evidence |
| `search_query`, `utm_term` | UTF8 | Optional opted-in search and campaign terms |
| `view_id`, `visible_seconds` | UInt32 | Navigation ID and cumulative visible time |

A positive `visible_seconds` marks a timing update with an empty event name. Missing timing columns mean zero. Count `event = 'pageview'` for views. Count other nonempty names for actions. Timing updates do not create hits, visitors or visits. Checkpoints of 15 and 22 seconds for one view contribute 22 measured seconds. Do not sum the two values. Use published duration counters for exact unfiltered totals.

For a page report across all native segments of one day, the viewer binds a list of verified local filenames as a DuckDB parameter. A minimal query is

```sql
SELECT page, count(*) AS views, count(DISTINCT daily_visitor) AS viewers
FROM read_parquet(?, union_by_name=true, hive_partitioning=false)
WHERE event = 'pageview'
GROUP BY page
ORDER BY views DESC, page;
```

A visitor can view several pages. Compute the overall distinct count separately. For filtered reports apply predicates before aggregating hits. Rebuild visits across segment boundaries in receipt order per visitor. Start a new visit at midnight UTC or after at least 1,800 seconds without a hit. Preserve original row order for equal timestamps. Defer exact timing reconciliation to published metrics if ordering or matching view IDs are unavailable.

Only `traffic = 'Bot'` indicates a detected bot. Retain unclassified rows when excluding known bots. An absent column or blank label leaves classification unknown. Missing bot details are possible on older files.

## Select totals and handle imports

1. For each unfiltered date, select one latest published daily snapshot. A reporting manifest resolves publication order. Raw object listings can contain stale uploads. Neither lexical batch order nor local modification time reliably selects a snapshot.
2. For a range, sum each selected day's counters once. Label a sum of daily visitor counts as visitor-days. Cross-day unique people cannot be reconstructed. Compute bounce rate as total bounces divided by total visits, and mean duration as total duration divided by total visits. Report unknown when visits are zero.
3. Imported summaries contain `file.day` and `daily`. Their filenames use the SHA-256 of the JSON bytes. The optional gzip filter index serves dimension lookups separately. Imports lack native event rows and Watchdog bot labels. Exclude unsupported imports from filtered reports and report those exclusions explicitly. Keep unavailable values unknown.
4. For live parity, pair [manifest and updates](https://watchdog.io/docs/api) with matching dates, filters and archive version. Add the pending delta once to daily totals or append tail rows for filtered native queries. Replace prior adjustments on changes. Refresh the manifest on version changes. Never store expiring signed URLs in reports or logs.

## Build a safe viewer

Use read-only access to the selected prefix. Keep local copies private. Validate object paths against a trusted root, refuse path traversal, cap resource usage for large objects, and bind filter parameters. A matching digest detects corruption but does not authenticate a modified sidecar. Render strings as text and avoid printing raw events. Test duplicate snapshots, tied timestamps, visitor IDs above 2^53, missing optional columns, imports and timing-only updates.
