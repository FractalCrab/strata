# 0002: Partition storage by entity-hash bucket

**Status:** accepted

## Context

As-of joins match rows of the same entity only. Partitioning by date would
force every join to read many partitions per entity; partitioning by entity
id directly would create millions of tiny directories.

## Decision

`bucket = mix(FNV-1a(entity_id)) % B`, B = 64 by default, fixed per feature
group. Each segment holds one bucket. Time pruning comes from Parquet
statistics on `known_at` and `event_time`, not from directories.

## Consequences

* Buckets join independently, so they map straight onto worker threads.
* The hash must be stable forever: changing it re-buckets all data. A unit
  test pins a known FNV-1a value.
* Changing B for an existing group requires a rewrite; choose it per group
  at creation.
