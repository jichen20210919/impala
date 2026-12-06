# Paimon MOR semantics notes (Phase M0)

Source of truth for Impala native MOR: Paimon Java merge path
(`org.apache.paimon.mergetree`, `MergeFunction`, `KeyComparator`, `SortMergeReader`)
and the design doc Part II. These notes capture the contracts the BE unit tests
and later `PaimonMorScanNode` must obey.

## Comparator order

For records that participate in one merge unit (`DataSplit`):

1. Primary-key ascending (Paimon field binary order / Impala type order must match).
2. Sequence number ascending (older → newer) so merge functions fold chronologically.
3. When key and sequence are equal, use Paimon's deterministic tie-break
   (row-kind / level / insert-order as defined by the Java reader). Path name and
   Impala scanner completion order must never be semantic tie-breakers.

L0 overlapping files stay separate ordered runs; the heap merges them. Compacted
higher levels are still runs but typically non-overlapping by key range.

## Row kinds

Logical versions carry Paimon value kinds (INSERT / UPDATE_BEFORE / UPDATE_AFTER /
DELETE). Deduplication treats a final DELETE as “no row” for that key. Physical
deletion vectors are orthogonal: they remove file positions before versions enter
the merge.

## Dedup merge function

```text
for each key in comparator order:
  fold versions older → newer
  if final state is DELETE: emit nothing
  else: emit the latest surviving value row
```

Partial-update and aggregation engines are out of M1 scope; unsupported engines
must stay on JNI with an explicit EXPLAIN reason.

## DV-before-merge

```text
for each ordered run:
  Parquet/ORC decode → filter positions via Paimon DV bitmap → KeyValue cursor
k-way merge of surviving KeyValues → DedupMergeFunction → logical rows
```

Reuse `PaimonDeletionVector` / physical FILE__POSITION; do not build a second DV
stack.

## Native-required assertions

- `PAIMON_SCAN_TYPE=NATIVE_HDFS` already fails closed on non-raw MOR splits.
- Differential tests must assert EXPLAIN contains `SCAN HDFS` / `SCAN PAIMON` /
  `PAIMON DELETE` as intended so JNI cannot silently satisfy a native case.
- Future `NATIVE_MOR` force mode should fail with a precise ineligibility reason
  rather than falling back.

## Differential harness

JNI is the oracle. For each fixture query, run under `jni` and under the target
native mode, compare result sets, and assert the plan node names for the native
invocation.
