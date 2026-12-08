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

## Storage

Immutable Parquet segments per (group, schema version, bucket), sorted by
`(entity, known_at)`. An append-only JSON commit log; writers commit with
create-new semantics and retry on conflict; readers pin a version.
Compaction merges small segments and never drops a version.

## Crate dependencies

```
strata-py, strata-server -> strata -> strata-query, strata-storage, strata-online -> strata-core
```

`strata-query` never depends on `strata-storage`.

## Decision records

* [0001 Bitemporal model](adr/0001-bitemporal-model.md)
* [0002 Entity-hash bucketing](adr/0002-entity-hash-bucketing.md)
