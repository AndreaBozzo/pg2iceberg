# polynya-dev/pg2iceberg#156: why a `begin_unit` check cannot tell a catalog restore apart

## Status: Stopped before implementation

Code inspection for question 1 found three legitimate cases where a table's recorded `pg2iceberg.log-ends` for the active group is strictly lower than `start` in `Materializer::begin_unit`, making them indistinguishable from a restored catalog under a `begin_unit`-only check (`end < start`). One of them (`Backfill::Applied` skipping interleaved snapshot rows) is explicitly in the question 1 list, and another (`TRUNCATE` on an empty table) is explicitly documented in `dst.rs` invariant 23 and exercised by the DST proptest.

In addition, two related findings affect where and how the check should work: `CachingCatalog` (60s TTL) can hide an out-of-band catalog restore from `begin_unit`, and restoring back to the initial snapshot leaves `log_ends` absent (`None`) while `start > 0`.

No code was changed: the fix needs a design choice first (see Design Options). Analysis against `main` at `f6b4bf1`.

---

## Answers to Questions 1 to 3

### 1. Cases where recorded `pg2iceberg.log-ends` can legitimately be lower than `start`

#### Indistinguishable from a catalog restore (all share one root cause)

In `Materializer::commit` (`crates/pg2iceberg-logical/src/materializer.rs:3165-3235`), when `unit.steps.is_empty()` and `unit.end_offset` is `Some(end_offset)`, the materializer skips `catalog.commit_snapshots(...)` (lines `3165-3166`) and still advances `mat_cursor` via `self.coord.set_cursor(&group, ident, end_offset as i64)` (lines `3226-3235`). Because `pg2iceberg.log-ends` is written only when `commit_snapshots` commits at least one file (`crates/pg2iceberg-iceberg/src/prod/catalog.rs:262,291-294`; `crates/pg2iceberg-sim/src/catalog.rs:483-495`), any empty-commit unit after at least one prior real commit leaves `table.log_ends[group] < mat_cursor`. On the next unit, `begin_unit` (`crates/pg2iceberg-logical/src/materializer.rs:2944-2954`) receives `start == mat_cursor > applied[group]`, which is identical to a catalog restored to an earlier commit.

Log truncation (`#150`, `crates/pg2iceberg-logical/src/materializer.rs:3546-3604`) deletes log entries and staged blobs behind `min(cursors) - 1`, so `log_index` cannot be inspected retroactively to distinguish empty units from a restore.

Three legitimate paths hit `unit.steps.is_empty()` with `unit.end_offset.is_some()` after a prior commit:

1. **`TRUNCATE` on an empty table** (`crates/pg2iceberg-logical/src/materializer.rs:2982-3006,3165-3166,3226-3235,3621-3655`):
   - After prior commits leave `log_ends[group] = E2` and `mat_cursor = E2` with zero live rows, a `TRUNCATE` entry `[E2, E3)` calls `table_keys()` (empty), `expand_truncates` drops the `Op::Truncate` sentinel and emits zero deletes (`materializer.rs:3621-3655`), `fold_events` returns empty, and `prepare_step` returns `Ok(())` at `materializer.rs:3004-3006` without adding a step.
   - `commit` skips `commit_snapshots` (`log_ends[group]` stays `E2`) and advances `mat_cursor` to `E3`. The next write begins at `start = E3 > E2`.
   - `crates/pg2iceberg-tests/tests/dst.rs:2939-2942` (invariant 23) documents this directly: `entries with nothing to commit (a TRUNCATE of an empty table) move the cursor alone`.
   - `Step::Truncate` is in the DST proptest strategy (`crates/pg2iceberg-tests/tests/dst.rs:564`), with regression seeds at `crates/pg2iceberg-tests/tests/dst.proptest-regressions:19-22` and a unit test at `crates/pg2iceberg-tests/tests/dst.rs:4948-4957`.

2. **Mid-stream backfill (`Backfill::Applied { since }`) skipping interleaved snapshot chunks or pre-`since` changes** (`crates/pg2iceberg-logical/src/materializer.rs:1229-1240,1639-1647,3165-3166,3226-3235`):
   - During a mid-stream backfill (`register_table_pending`), snapshot chunks (`is_snapshot_xid(evt.xid)`) and live CDC chunks are staged concurrently and interleave in `log_index`.
   - After `apply_snapshot_rows` commits under `{group}#snapshot` and marks it `SNAPSHOT_APPLIED`, `apply_changes` walks `log_index` under `self.group`. In `buffer_entry` (`materializer.rs:1639-1647`), every `is_snapshot_xid(evt.xid)` event and every non-`Relation` event with `evt.lsn < since` is skipped.
   - If one unit commits post-`since` CDC rows (`log_ends[group] = E1`, `mat_cursor = E1`, ending at `cycle_rows`, `STEPS_PER_COMMIT`, an `Op::Relation` boundary, or the current log tail), and a subsequent unit `[E1, E2)` holds only interleaved snapshot rows or pre-`since` changes, `unit.steps.is_empty()` is true, `log_ends[group]` stays `E1`, and `mat_cursor` moves to `E2`. The next unit begins at `start = E2 > E1`.

3. **Schema-only (`Op::Relation`) unit with no rows and no default to fill** (`crates/pg2iceberg-logical/src/materializer.rs:1279-1306,1323,1648-1662,2882-2888,3165-3166,3226-3235`; `crates/pg2iceberg-iceberg/src/prod/catalog.rs:431-478`; `crates/pg2iceberg-sim/src/catalog.rs:579-600`):
   - `apply_changes` commits any prior buffered unit before an entry starting with `Op::Relation` (`materializer.rs:2882-2888`). `buffer_entry` calls `apply_columns` -> `catalog.evolve_schema(ident, changes, marks)` (`materializer.rs:1297`), which updates schema and `pg2iceberg.fill.*` properties but does not update `pg2iceberg.log-ends`.
   - When the entry has no DML rows (for instance, `stage_relation` outside an open transaction at `crates/pg2iceberg-logical/src/pipeline.rs:580-583` -> `crates/pg2iceberg-logical/src/sink.rs:141`, or paired only with an empty-table `TRUNCATE` or skipped backfill events) and no stored column default to fill (or the table holds no rows, `materializer.rs:1323`), `unit.steps.is_empty()` is true, `log_ends[group]` stays at `E1`, and `mat_cursor` advances to `E2`. The next unit begins at `start = E2 > E1`.

#### Cases from question 1 that do NOT produce `Some(end)` with `end < start`

- **Table with no `log-ends` entry yet (first commit after direct initial snapshot)**: `apply_snapshot_chunk` / `commit_snapshot` (`crates/pg2iceberg-logical/src/materializer.rs:1673-1746`) sets `unit.direct = true`, `unit.end_offset = None`, `log_range = None` (`materializer.rs:3123-3126,3155-3159`), and does not call `begin_unit`. `applied.get(&group)` is `None`.
- **Group that never committed**: `TableMetadata::log_ends` (`crates/pg2iceberg-iceberg/src/lib.rs:74`) is keyed by group name; `applied.get(&group)` is `None`.
- **Direct initial snapshot and backfill's own snapshot pass**: Direct initial snapshots call `begin_snapshot` -> `sync_file_index` (`materializer.rs:1718-1727`), not `begin_unit`. Backfill's `fold_snapshot_rows` (`materializer.rs:1598-1626`) runs under `{group}#snapshot` (`materializer.rs:1503-1509`), calls `begin_unit` once from `from = -1` (`start = 0`, where `u64 < 0` is impossible), commits one unit, and sets the cursor to `SNAPSHOT_APPLIED = i64::MAX` (`materializer.rs:449,1590`).
- **Log truncation (`#150`)**: `truncate_log` (`crates/pg2iceberg-logical/src/materializer.rs:3546-3604`) drops only entries ending before `keep_from` (`before = (keep_from - 1) as u64`, line `3569`) and does not alter `mat_cursor` or `log_ends`.
- **Multiple consumer groups (`#152`)**: One coordinator schema serves one group (`CoordError::GroupMismatch`, `crates/pg2iceberg-coord/src/lib.rs:53-58`). `TableMetadata::log_ends` stores an independent offset per group (`merge_log_ends`, `crates/pg2iceberg-iceberg/src/lib.rs:125-133`), and `begin_unit` looks up only `self.unit_group(unit)` (`materializer.rs:2948`).
- **v3 multi-step commit (`#151`)**: `ChainedAppendAction` (`crates/pg2iceberg-iceberg/src/prod/catalog.rs:282-294,744-848`) commits all steps in one atomic transaction, writes `LogRange` onto the final snapshot (`prod/catalog.rs:795-797,837-839`), and runs `RecordLogEnds` in the same transaction (`prod/catalog.rs:291-294,876-893`). `mat_cursor` only advances after commit success (or after the lost-response check confirms `applied >= end_offset` at `materializer.rs:3209-3217`).
- **First unit after `cleanup`**: `run_cleanup` (`crates/pg2iceberg/src/run.rs:977-1030`) drops the coordinator schema `CASCADE`, resetting `log_seq` to `0` and `mat_cursor` to unset (`-1`). The first staged entry starts at `start = 0`, so `end < start` (`u64 < 0`) cannot hold. If the Iceberg table was dropped and recreated, `applied.get(&group)` is `None`; if it was left in place with old `log_ends > 0`, `end > start` hits the existing `AlreadyApplied` path (`materializer.rs:2949-2951`).

#### Additional gaps noticed while analyzing #156

1. **`CachingCatalog` 60s TTL can mask a live catalog restore from `begin_unit`**:
   - `Materializer` wraps its catalog in `CachingCatalog` (`crates/pg2iceberg-logical/src/materializer.rs:879`), and both `run` (`crates/pg2iceberg-validate/src/runtime.rs:673-676`) and `materializer-only` (`crates/pg2iceberg/src/run.rs:427-430`) set `CachingCatalog::DEFAULT_TTL` (60 seconds, `crates/pg2iceberg-logical/src/catalog_cache.rs:106`).
   - `self.catalog.sync().await` (`materializer.rs:1897`, `catalog_cache.rs:160-198`) only drops cached metadata when `coord.table_epoch` changed or the TTL expired. An out-of-band REST catalog `pg_dump` restore does not bump `table_epoch`.
   - If a cycle runs within 60s of the last commit (default `materializer_interval` is 30s) and no catalog write failed during the restore window (which would evict via `wrote(ident, None)` at `catalog_cache.rs:202-239`), `sync_file_index` -> `self.catalog.load_table(ident)` (`materializer.rs:3332`, `catalog_cache.rs:257-273`) returns the cached pre-restore `TableMetadata` with the old `log_ends`. A `begin_unit` check sees `end == start` and passes; then `commit_snapshots` goes straight to `self.inner.commit_snapshots` (`catalog_cache.rs:287-303`), reloads the restored table from REST (`prod/catalog.rs:244`), and commits `[29, 31)` on top of the restored snapshot, still creating the silent gap.
   - Checking inside `commit_snapshots` against the freshly loaded table (or reading `self.catalog.uncached().load_table(ident)`, at the cost of an extra REST call per unit) avoids this.

2. **Restoring all the way back to the initial snapshot leaves `log_ends` as `None` while `start > 0`**:
   - Because direct initial snapshots commit with `log_range = None` (`materializer.rs:3155`), restoring to a dump taken right after the initial snapshot leaves `meta.log_ends` empty.
   - A check scoped to `if let Some(&end) = applied.get(&group)` will not detect a restore back to the initial snapshot. Conversely, failing on `None` when `start > 0` would false-positive on any table whose leading CDC entries `[0, E)` were empty-commit units (common under `Backfill::Applied` when leading log entries are snapshot rows or pre-`since` changes) or tables upgraded from a version before `pg2iceberg.log-ends` existed.

---

### 2. Fatal error handling in `run` vs `materializer-only`

- **`run` (`crates/pg2iceberg-validate/src/runtime.rs:1482-1531,1567-1575`)**:
  - `Ticks::finish` calls `is_fatal_cycle_error(&e)` at `runtime.rs:1513`. Fatal errors return `Err(e.into())`, stopping the lifecycle; non-fatal errors clear `self.again`, log `WARN` (`"materializer cycle failed; will retry next interval"`), and return `Ok(())` (`runtime.rs:1517-1524`).
  - `is_fatal_cycle_error` (`runtime.rs:1567-1575`) currently treats `MaterializerError::LogGap { .. }`, `CoordError::SystemIdMismatch { .. }`, and `CoordError::GroupMismatch { .. }` as fatal. Adding the new catalog-behind-cursor variant there matches `LogGap` directly.
- **`materializer-only` (`crates/pg2iceberg/src/run.rs:412-496`)**:
  - The retry loop at `run.rs:468-488` does not inspect `MaterializerError` variants; every `Err(e)` is retried after `cycle_interval` (including `LogGap`, `SystemIdMismatch`, and `GroupMismatch`).
  - What an operator sees in `materializer-only` on the new error:
    - One `WARN` log line per `cycle_interval` (`"materializer cycle failed; will retry next interval"`) carrying the error message with table, group, recorded end, start offset, and recovery instructions (`run.rs:485`).
    - `pg2iceberg_materializer_cycle_failures_total` increments once per interval (`crates/pg2iceberg-logical/src/materializer.rs:1887-1890`).
    - `pg2iceberg_last_success_timestamp_seconds{stage="materialize"}` stops advancing (`run.rs:470-476`).
    - The affected table is never committed. With `table_concurrency > 1`, `idents.len() >= 2`, and `splits()` (no meta tables or markers), `cycle_tables_together` (`materializer.rs:2004-2032`) continues materializing healthy assigned tables and returns the first error; otherwise (`materializer.rs:1987-1993`) the loop stops at the failing table for that tick.
  - This behavior is acceptable and consistent with how `materializer-only` already handles `LogGap` and fencing errors; `run_materializer_only` should not be changed unless `materializer-only` is intentionally given fatal error exits across the board.

---

### 3. Does anything else rely on `begin_unit` passing when the recorded end is lower?

- **Callers of `begin_unit`**: Only `fold_snapshot_rows` (`crates/pg2iceberg-logical/src/materializer.rs:1615`) and `apply_changes` (`crates/pg2iceberg-logical/src/materializer.rs:2911`).
- **Compaction** (`compact_table`, `compact_cycle`, `commit_compaction_pass` in `materializer.rs`): Does not call `begin_unit`. `commit_compaction` carries `log_ends` forward (`prod/catalog.rs:372`, `sim/catalog.rs:540`).
- **Verify** (`run_verify` at `crates/pg2iceberg/src/run.rs:849-965`, `pg2iceberg_validate::verify::verify_table`): Does not instantiate `Materializer` or call `begin_unit`.
- **Maintain** (`expire_cycle`, `cleanup_orphans_cycle`): Does not call `begin_unit`. `expire_snapshots` never drops the current snapshot (`prod/catalog.rs:410`, `sim/catalog.rs:570`) and preserves table properties including `pg2iceberg.log-ends`.
- **Tests**: `crates/pg2iceberg-tests/tests/dst.rs` exercises empty-table `TRUNCATE` and `Backfill::Applied` (see Question 1 above: `dst.rs:564,2939-2942,4948-4957`, `dst.proptest-regressions:19-22`). No other test intentionally constructs `log_ends < start`.

---

## Design Options for the Maintainer

Before implementing #156, a design decision is needed on how to distinguish empty-commit units from a restored catalog (and whether to also close the `CachingCatalog` 60s TTL window):

1. **Option A: Update `pg2iceberg.log-ends` on empty-commit units too**
   - When `unit.steps.is_empty()` and `log_end.is_some()` in `Materializer::commit`, commit a metadata-only table-property update (`SetProperties` for `pg2iceberg.log-ends`, no new snapshot) before `coord.set_cursor`.
   - Pros: Keeps the invariant `table.log_ends[group] == mat_cursor` for all processed units; `begin_unit` (or `commit_snapshots`) only needs to compare `log_ends[group]` against `start`. If done unconditionally when `log_end.is_some()`, also ensures `log_ends` is populated after leading empty units.
   - Cons: Requires extending `Catalog` (or `commit_snapshots` / `RecordLogEnds` + `MemoryCatalog` + wrappers) so a 0-step metadata-only update is supported; adds a catalog metadata commit on every empty-table `TRUNCATE`, schema-only `Op::Relation` unit, and skipped backfill unit; existing deployments whose last unit before upgrade was an empty unit already have `log_ends < mat_cursor` on disk and would false-positive once on upgrade.

2. **Option B: Track `last_committed_offset` in the coordinator (`_pg2iceberg.mat_cursor`)**
   - Record a separate `last_committed_offset` column (updated only when `commit_snapshots` actually commits a snapshot, defaulting to `-1`) alongside `last_offset` in `_pg2iceberg.mat_cursor`. Compare `applied[group]` against `last_committed_offset` instead of `start`.
   - Pros: Zero extra catalog round-trips on empty units; cleanly distinguishes empty units (`applied[group] == last_committed_offset < start`) from a restore (`applied[group] < last_committed_offset`); also detects a restore back to the initial snapshot (`last_committed_offset >= 0` while `applied.get(&group)` is `None`) without false-positiving on leading empty units or legacy tables (whose `last_committed_offset` starts at `-1`).
   - Cons: Requires a coordinator schema migration (`ALTER TABLE mat_cursor ADD COLUMN IF NOT EXISTS ...`) and `Coordinator` trait changes across `pg2iceberg-coord`, `pg2iceberg-sim`, `pg2iceberg-validate`, and `pg2iceberg-logical`.

3. **Separately, for the `CachingCatalog` 60s TTL window**:
   - Either enforce the check inside `commit_snapshots` against the table freshly loaded from the catalog (`prod/catalog.rs:244`, `sim/catalog.rs:458`) with zero extra REST round-trips (failing before committing; uploaded files are cleaned up by orphan cleanup), or bypass the cache in `begin_unit` (`self.catalog.uncached().load_table(ident)`, one extra REST call per unit), or accept and document the 60s TTL window.

---

## Files Changed, Tests, Revert Table, Gates

- **Files changed**: none; this note only.
- **Tests / Revert table / Gates**: Not run because no implementation was written pending the design decision above.
