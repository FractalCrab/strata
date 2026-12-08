# 0001: Bitemporal, append-only records

**Status:** accepted

## Context

Feature values are often learned after the moment they describe (published
earnings, late events, delayed uploads) and are sometimes corrected later.
A store that keeps one timestamp, or overwrites corrections, cannot answer
"what was known at time t?", which is the question every training set asks.

## Decision

Every record carries `event_time` (when true) and `knowledge_time` (when
learned). Records are never updated: corrections and deletions (tombstones)
are new records. Strata derives `known_at = max(event_time, knowledge_time)`
at write time.

## Consequences

* Point-in-time reads reduce to one comparison, `known_at <= t`, which allows
  a single-pass sweep.
* Storage grows with corrections; compaction merges files but keeps versions.
* "Latest truth" is still available (`ReadMode::Latest`) but is flagged unsafe.
