# 0003: Catalog commits, checkpoints and write order

**Status:** accepted

## Context

The catalog must stay consistent with many writers on object storage, where
there are no locks and a crash can happen between any two requests. Reads
must stay fast as the commit log grows. And the join's tie-break, "the later
write wins" among records with identical times, needs a definition of
"later" that survives compaction and does not depend on clocks.

## Decision

* Commit N is created with create-if-absent. The object store makes it
  atomic: it exists whole or not at all, and exactly one writer wins.
* A commit is validated against the snapshot it builds on before it is
  written; invalid commits (double removal, unknown group, wrong version
  stamp) are refused, and replay treats them as corruption.
* A full snapshot is checkpointed every 50 commits, plus a `_last_checkpoint`
  hint. Both are best effort: a missing one only makes reads replay more.
* A row's write order is the catalog version that first committed it. Fresh
  segments carry it in their metadata; compaction materialises it as a
  `__write_version` column. ULIDs (file names) and wall clocks are not used
  for ordering.

## Consequences

* A crashed writer leaves orphan segment files but never a broken catalog.
  Vacuum removes orphans after a grace period.
* Reads cost one checkpoint plus at most 49 commit reads (fetched
  concurrently) and one listing past the checkpoint.
* Results do not change when compaction runs, which the property tests
  check against the brute-force oracle.
* Commit files are never deleted, so history is auditable; they are small.
