# Strata architecture

The full design (data model, join algorithm, storage engine, crates,
runtime, roadmap) lives in the design doc. This file is the short version
for people reading the code.

## The one rule

A training row at time `t` may only see a record whose effective knowledge
time `known_at = max(event_time, knowledge_time)` is `<= t`.

## Read modes

| Mode | Eligible records | Training-safe |
| --- | --- | --- |
| `PointInTime` | `known_at <= t` | Always |
| `AsOfKnowledge(K)` | `event_time <= t` and `known_at <= K` | Only for rows with `t >= K` |
| `Latest` | `event_time <= t` | Never |

Winner among eligible records: highest `(event_time, knowledge_time)`, then
the later write. Tombstone winners and values older than the TTL return null.

## Join algorithm

* **Sweep A** (`PointInTime`): records sorted by `(entity, known_at)`, spine
  by `(entity, t)`; two pointers, running best. Correct because every passed
  record has `event_time <= known_at <= t`.
* **Sweep B** (other modes): filter by cutoff, sort by
  `(entity, event_time, knowledge_time)`, last record with `event_time <= t`.
* **Parallel**: partition by `EntityKey::bucket`, sweep buckets on rayon.
* **Oracle**: O(n x m) brute force in `strata_query::oracle`. Property tests
  require all three to agree on thousands of random inputs.

## Storage (`strata-storage`)

```
<root>/_catalog/00000000000000000001.json             commit 1 (create-if-absent)
<root>/_catalog/00000000000000000050.checkpoint.json  full snapshot at 50
<root>/_catalog/_last_checkpoint                      hint: {"version": 50}
<root>/groups/<group>/schema_v<n>/bucket=<b>/seg-<ulid>.parquet
```

`<root>` is a local folder, `memory://`, or `s3://`, `gs://`, `az://` with
the `s3`, `gcs` or `azure` cargo feature (credentials from the environment).

* **Segments** are immutable Parquet files per (group, schema version,
  bucket), sorted by `(entity key, known_at)`. They keep the original
  entity id next to its hash.
* **Commits** are written with create-if-absent (`PutMode::Create`: staged
  file + hard link locally, `If-None-Match` on S3), so a commit appears
  whole or not at all. Each is validated against the snapshot it builds on:
  a segment is added once and removed once, only to an existing group, with
  a schema version the group has. Losers of a race refresh and retry.
* **Checkpoints** every 50 commits: a read loads one checkpoint plus the
  commits after it, and finds the latest version by listing only past the
  checkpoint.
* **Write order** decides between two records with equal
  `(entity, event_time, knowledge_time)`. It is the catalog version that
  committed the row: the segment's version for fresh segments, a per-row
  `__write_version` column after compaction. Scans return rows in write
  order, so the engine's "later index wins" picks the later write.
* **Idempotency**: a write may carry a `write_id`; a write whose id is
  already committed does nothing, even after compaction merged its files.
* **Schema evolution** is additive: a new version may append nullable
  features. Old segments read back with nulls for features they predate.
* **Compaction** merges small segments per (group, schema version, bucket),
  keeping every row, tombstone and write version, and commits the merged
  file and the removals in one commit.
* **Vacuum** deletes files no snapshot in the last `retain_versions` can
  read (compacted inputs, orphans of crashed writes), but never files
  younger than the grace period, which may belong to an in-flight write.

`Strata::get_historical` reads a snapshot, prunes segments by bucket and
by `known_at`/`event_time` ranges, maps entity ids to dense codes (so hash
collisions cannot merge two entities), checks the leakage guard
(`JoinOptions::validate`) and runs the parallel join. The result carries
the catalog version it read in its schema metadata
(`strata.snapshot_version`), so a training set can be rebuilt exactly.

```rust
let store = Strata::open("/data/features")?;
store.create_group(GroupMeta::new("fundamentals", "ticker", 64,
    vec![("revenue".into(), DataType::Float64)])?).await?;
store.write("fundamentals", &batch, &WriteOptions::default()).await?;
let train = store.get_historical("fundamentals", &spine, &HistoricalOptions::default()).await?;
```

Run `make store-demo` for a worked example.

## Input handling

Times are compared as UTC instants. Zoned timestamps convert by instant,
naive ones and dates are taken as UTC, and the Python join refuses to mix
zoned with naive. Sub-microsecond times round in the safe direction: event
and knowledge times up, spine times down. Null times and null entity ids
are errors (a null entity would otherwise match every other null).

## Crate dependencies

```
strata-py, strata-server -> strata -> strata-query, strata-storage, strata-online -> strata-core
```

`strata-query` never depends on `strata-storage`.

## Decision records

* [0001 Bitemporal model](adr/0001-bitemporal-model.md)
* [0002 Entity-hash bucketing](adr/0002-entity-hash-bucketing.md)
* [0003 Catalog commits, checkpoints and write order](adr/0003-catalog-and-write-order.md)
