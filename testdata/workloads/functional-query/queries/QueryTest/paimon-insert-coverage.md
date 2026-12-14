<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Paimon INSERT coverage (Impala JNI + native routing)

Baseline: `PAIMON_WRITE_TYPE` AUTO/NATIVE routes eligible tables to paimon-cpp
`FileStoreWrite` (WM1 append + WM2 PK fixed-bucket, including DV/lookup with
`write-only=false`); otherwise JNI `BatchTableWrite`. Catalog commit stays on
catalogd Java (`TableCommitImpl`) with out-of-band `commit_message_version`
(Impala-WR2 adaptation of Operation Routing v2.1 WR2). Golden native-write →
Java 2.1.0 read checks belong with SDK tests before flipping further AUTO cells.

## Support / assumptions matrix

| Capability | Class | Impala evidence | Paimon 2.1.0 note | Expected semantics |
|---|---|---|---|---|
| Append-only INSERT/OVERWRITE | SUPPORTED | `PaimonWriteUtil`, `paimon-insert.test` | `BatchTableWrite` / native WM1 | Append preserves rows; unpartitioned OVERWRITE replaces/truncates |
| Native writer / AUTO routing | SUPPORTED* | `PaimonWriteRouter`, `PAIMON_WRITE_TYPE` | WM1/WM2/WM8/WM9 AUTO→native; WM5/6/21→JNI | *Impala-WR2: native writers + Java catalogd commit |
| PK table (default merge / deduplicate) | SUPPORTED | QueryTest PK cases; jar coverage in `PaimonRuntimeJarCoverageTest` | PK commit merges by key | Final rows are merged, not raw insert counts |
| Static / dynamic / mixed partitions | SUPPORTED | Analyzer + `Frontend.getPaimonStaticOverwritePartition` + QueryTest | Partition paths in FileStore | Mixed ⇒ dynamic overwrite path |
| OVERWRITE empty unpartitioned / static partition | SUPPORTED | `PaimonCatalogOpExecutor.commitInsert` + QueryTest | `withOverwrite` | Clears target scope even with 0 commit messages |
| OVERWRITE empty fully dynamic | SUPPORTED | Same + QueryTest | Dynamic overwrite only touched partitions | Existing data kept (no-op) |
| VALUES / SELECT / self-INSERT | SUPPORTED | QueryTest + AnalyzerTest | N/A | Deterministic ordered SELECT verification |
| HASH_FIXED / UNAWARE / HASH_DYNAMIC | SUPPORTED | Gates + JNI `HashBucketAssigner` | 2.1.0 bucket modes | DYNAMIC forces single writer |
| merge-engine=aggregation | SUPPORTED | Probed CREATE+INSERT; `PI-MERGE-AGG` | Aggregation merge engine | Rows written; engine option preserved |
| Deletion-vector writers | SUPPORTED | Probed CREATE+INSERT; `PI-DV-WRITE` / `PIP-DV-SINGLE-WRITER` | DV-enabled FileStore | Single-writer plan; rows readable |
| Column lists / WITH / joins / agg sources | SUPPORTED | `PI-COL-*`, `PI-SRC-*` | N/A | Shared `InsertStmt` path |
| changelog-producer=lookup | SUPPORTED | `PI-CHANGELOG-LOOKUP*`, `PIP-CHANGELOG-LOOKUP-SINGLE-WRITER`, `PISDK-CHANGELOG-LOOKUP` | Compact commits emit changelog | Incremental shows `+I`/`-U`/`+U`; single writer |
| changelog-producer=none | SUPPORTED | `PI-CHANGELOG-NONE*` | Default-ish PK producer | Upsert merges; no `changelog_record_count` |
| changelog-producer=full-compaction | SUPPORTED | `PI-CHANGELOG-FULL-COMPACTION*`, `PIN-NATIVE-FULL-COMPACTION-REJECT`, `test_paimon_insert_full_compaction_changelog` | JNI pre-commit `compact(..., true)` when `full-compaction.delta-commits` > 0 | Without delta option, external compaction still required |
| KEY_DYNAMIC cross-partition PK INSERT | SUPPORTED* | `PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE`; `PI-KEY-DYNAMIC-*`; JNI `PaimonKeyDynamicWriter` | Spark `GlobalIndexAssigner` topology (single gather v1) | *Deduplicate merge-engine only; gathered single writer |
| KEY_DYNAMIC cross-partition PK INSERT (distributed) | SUPPORTED* | `PAIMON_CROSS_PARTITION_INSERT_MODE=DISTRIBUTED`; `PIP-KEY-DYNAMIC-DISTRIBUTED`; `PI-KEY-DYNAMIC-DISTRIBUTED-*` | Spark double-shuffle + parallel writers | *Deduplicate only; JNI bootstrap + assign + parallel sinks; cluster e2e recommended |
| POSTPONE / changelog=INPUT | UNSUPPORTED | Explicit analysis gates; `PIN-*` | Modes exist in SDK | Stable `AnalysisException` |
| Complex types (ARRAY/MAP/STRUCT) | UNSUPPORTED | Converter allowlist only scalars; `PIN-COMPLEX-*` | SDK can store complex | Expected-error at CREATE |
| Concurrent writers / commit conflicts | SUPPORTED* | `test_paimon_insert_concurrent` (PIC-*) | Commit/snapshot races without Impala-side retry | *Append/PK retry conflict+FNFE; same-target OW allows conflict losers |
| Partial-update merge engine | SUPPORTED | `PINAT-MERGE-PARTIAL` under NATIVE | Null fields do not clobber existing values | Updated row merges non-null columns |
| File-index bloom / bitmap write | SUPPORTED | `PINAT-FILE-INDEX-*`, `PIP-FILE-INDEX`, `PISDK-NATIVE-FILE-INDEX` | WM11 options → `.parquet.index` / `file_indexes` | Native writer emits index sidecars |
| File-index bloom / bitmap overwrite | SUPPORTED | `PINAT-OW-FILE-INDEX-*` (`test_paimon_insert_file_index_overwrite`) | Stale index must not hide replacement rows | NATIVE-only; SDK + selective predicates |
| NATIVE parquet/ORC overwrite | SUPPORTED | `PINAT-OW-FORMAT-*` (`test_paimon_insert_format_overwrite`) | SDK final rows after whole/static OW | Avro negative/routing remains plan 22 follow-up |
| first-row merge engine | UNKNOWN (gap) | CREATE needs `deletion-vectors.enabled=false`; INSERT succeeds but rows not visible | Exists in 2.1.0 | Follow-up once first-row visibility is understood |
| Permission / ACL failures | UNKNOWN (gap) | Env may lack ACLs | N/A | Future env-specific coverage |

## Requirements → tests traceability

### Positive QueryTest (`paimon-insert.test` → `test_paimon_insert`)

| ID | Requirement |
|---|---|
| PI-SETUP-APPEND / PI-AO-* | Append-only VALUES, self-INSERT, duplicate full rows |
| PI-SEQ-EMPTY-INSERT-INTO | Empty INSERT INTO is a no-op |
| PI-OW-UNPART-* | Unpartitioned overwrite replace + empty truncate |
| PI-COL-* | Explicit column list (all / reorder / subset → NULL) |
| PI-SRC-* | WITH, JOIN+AGG, DISTINCT sources |
| PI-SETUP-PART / PI-PART-* | Static / dynamic / mixed partitions; create-on-write; static literals |
| PIN-STATIC-PART-EXTRA-COLS | Impala rejects source partition cols when PARTITION is fully static |
| PI-OW-STATIC-* / PI-OW-DYNAMIC-* / PI-OW-MIXED-* / PI-OW-SEQUENCE | Scoped overwrite; untouched partitions; INTO→OW→INTO |
| PI-SETUP-PK / PI-PK-* / PI-OW-PK-WHOLE | PK upsert across statements / VALUES / SELECT; whole-table OW |
| PI-KEY-DYNAMIC-* | Cross-partition PK (`KEY_DYNAMIC`) with `PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE`; partition move deduplicate |
| PISDK-KEY-DYNAMIC | Impala INSERT + Paimon 2.1.0 SDK read after partition move (`test_paimon_insert_sdk`) |
| PI-PK-PART-CREATE / PI-PK-PART-INSERT-SMOKE / PI-PK-PART-OW-STATIC | Impala-created partitioned PK: CREATE, INSERT, static OW |
| PIP-HASH-FIXED (preloaded `paimon_pk_mor`) | Plan coverage for HASH_FIXED partitioned PK writes |
| PIP-OW-PK-PART-STATIC | Planner INSERT OVERWRITE=true on partitioned PK MOR |
| PI-OW-PK-PART-* / PINAT-OW-PK-PART-* | Partitioned PK static/dynamic/empty OW on cloned `paimon_pk_mor` (`test_paimon_insert_pk_mor_overwrite.py`) |
| PIP-KEY-DYNAMIC-SINGLE-WRITER (preloaded `paimon_key_dynamic_cp`) | JNI KEY_DYNAMIC + UNPARTITIONED gather when `PAIMON_CROSS_PARTITION_INSERT_MODE=SINGLE` |
| PIP-KEY-DYNAMIC-DISTRIBUTED | `UNION` + `PAIMON INDEX BOOTSTRAP`, `HASH(id)` → assign → `HASH(dt,__paimon_assigned_bucket)` |
| PI-KEY-DYNAMIC-DISTRIBUTED-* | DISTRIBUTED insert smoke + partition move (`PI-KEY-DYNAMIC-DISTRIBUTED-PART-MOVE`) |
| PI-TYPE-* | alltypes + decimal boundary / CHAR pad / DATE partition |
| PI-HASH-DYNAMIC / PI-MOD-BUCKET | Dynamic and mod bucket modes |
| PI-MERGE-AGG / PI-DV-WRITE | Aggregation merge engine + DV writes |
| PI-CHANGELOG-LOOKUP* | lookup producer: merge + incremental changelog + snap counts |
| PI-CHANGELOG-NONE* | none producer: merge; zero changelog_record_count |
| PI-CHANGELOG-FULL-COMPACTION* / PIN-NATIVE-FULL-COMPACTION-REJECT | FC producer + delta: incremental changelog + snap counts; NATIVE rejects |
| PI-OW-PRESERVE-SCHEMA / PI-SELF-OVERWRITE | Schema/properties preserved; self-overwrite |

### Negative QueryTest (`paimon-insert-negative.test` → `test_paimon_insert_negative`)

| ID | Requirement |
|---|---|
| PIN-COMPLEX-* | Complex-type CREATE rejected |
| PIN-PART-ON-UNPART / PIN-MISSING-PARTITION-CLAUSE | Partition clause validation; follow-up SELECT proves unchanged |
| PIN-NO-SUCH-* / PIN-COL-COUNT-MISMATCH / PIN-UNKNOWN-COLUMN | Analysis failures; unchanged data after column fails |
| PIN-CHANGELOG-INPUT / PIN-POSTPONE-BUCKET / PIN-KEY-DYNAMIC | Unsupported write modes |
| PI-OW-CROSS-PART-WHOLE | Cross-partition PK whole-table INSERT OVERWRITE (SINGLE gather) |
| PIN-OW-CROSS-PART-STATIC | Scoped cross-partition PK INSERT OVERWRITE rejected until plan 20 |
| PIN-NATIVE-DYNAMIC | `PAIMON_WRITE_TYPE=NATIVE` rejects WM5 dynamic-bucket |
| PIN-DELETE-UNSUPPORTED / PIN-MERGE-UNSUPPORTED | DML not yet supported |

### Native-forced QueryTest (`paimon-insert-native.test` → `test_paimon_insert_native`)

| ID | Requirement |
|---|---|
| PINAT-AO-EMPTY-FIRST-WRITE / PINAT-AO-SELECT / PINAT-OW-UNPART | NATIVE append + empty-table snapshot mkdir + overwrite |
| PINAT-HASH-FIXED-APPEND / PINAT-MOD-BUCKET | Fixed-bucket / mod-bucket append under NATIVE |
| PINAT-PART-* / PINAT-OW-STATIC / PINAT-OW-DYNAMIC | Partitioned INSERT / OVERWRITE under NATIVE |
| PINAT-PK-UPSERT / PINAT-OW-PK-WHOLE | PK upsert + whole-table OW under NATIVE (`PaimonWriteTime`) |
| PINAT-MERGE-AGG / PINAT-MERGE-PARTIAL | Aggregation + partial-update merge engines |
| PINAT-DV-WRITE* / PINAT-DV-OW | DV upsert; empty-table OVERWRITE under NATIVE |
| PINAT-CHANGELOG-LOOKUP* / PINAT-CHANGELOG-NONE* / PINAT-CHANGELOG-FULL-COMPACTION* | Changelog producers under NATIVE |
| PINAT-FILE-INDEX-BLOOM* / PINAT-FILE-INDEX-BITMAP* | Bloom + bitmap file-index write + `file_indexes` meta |
| PINAT-FORMAT-ORC / PINAT-TYPE-SCALARS | ORC format + scalar type subset under NATIVE |
| PINAT-RESET-AUTO | Restore `PAIMON_WRITE_TYPE=AUTO` after suite |

### Native-forced negatives (`paimon-insert-native-negative.test` → `test_paimon_insert_native_negative`)

| ID | Requirement |
|---|---|
| PINATNEG-DYNAMIC | NATIVE → `bucket:dynamic` |
| PINATNEG-POSTPONE | NATIVE → `bucket:postpone` |
| PINATNEG-CHANGELOG-INPUT | NATIVE → `changelog:input` |
| PINATNEG-CROSS-PARTITION | NATIVE → `cross-partition` |
| PINATNEG-METASTORE-PART | NATIVE → `metastore-partitioned` |
| PINATNEG-RESET-AUTO | Restore AUTO after rejects |

Notes: TIME / unsupported `file.format` cannot be CREATEd via Impala DDL (parse /
`Unsupported fileformat`); covered by `PaimonWriteRouterTest` unit gates instead.

### PlannerTest (`PlannerTest/paimon-insert.test` → `PlannerTest#testPaimonInsert`, plan 06)

| ID | OVERWRITE planner proof |
|---|---|
| PIP-OW-APPEND-STATIC / PIP-OW-APPEND-DYNAMIC / PIP-OW-APPEND-UNPART | Append partitioned/unpartitioned overwrite flags and topology |
| PIP-OW-PK-PART-STATIC / PIP-OW-PK-PART-DYNAMIC | HASH_FIXED PK MOR static (`PARTITION-KEYS=(0)`) vs dynamic (`PARTITION-KEYS=(part)`) |
| PIP-OW-PK-WHOLE | DV PK whole-table overwrite (`PAIMON DELETE` + HDFS scan, `OVERWRITE=true`) |
| PIP-OW-CHANGELOG-LOOKUP | lookup changelog PK whole-table overwrite (single-writer exchange) |

Cross-check functional/SDK: `PI-OW-PK-PART-*`, `PISDK-OW-*`, `PINAT-OW-*`.

### PlannerTest (`PlannerTest/paimon-insert.test` → `PlannerTest#testPaimonInsert`) detail

| ID | Requirement |
|---|---|
| (unpartitioned UNAWARE baseline) | No exchange before writer |
| PIP-HASH-FIXED | HASH exchange on partition + bucket keys |
| PIP-DV-SINGLE-WRITER | UNPARTITIONED exchange (single writer / merge fragment) |
| PIP-CHANGELOG-LOOKUP-SINGLE-WRITER | lookup producer → UNPARTITIONED single writer |
| PIP-COLUMN-LIST | Explicit column-list insert plan |
| PIP-WRITE-TYPE-JNI | `PAIMON_WRITE_TYPE=JNI` forces jni write-type |
| PIP-WRITE-TYPE-NATIVE | `PAIMON_WRITE_TYPE=NATIVE` keeps write-type=native |
| PIP-FILE-INDEX | NATIVE plan for `qm_15_file_index` |
| PIP-DV-NATIVE | DV single-writer plan under explicit NATIVE |

### SDK 2.1.0 verification (`test_paimon_insert_sdk.py`)

| ID | Requirement |
|---|---|
| PISDK-APPEND | Impala append → SDK read matches logical rows |
| PISDK-PK | Impala PK upsert → SDK read shows merged keys |
| PISDK-CHANGELOG-LOOKUP | lookup producer upsert → SDK merged rows |
| PISDK-OW-STATIC | Static partition overwrite; untouched partition still present |
| PISDK-OW-UNPART | Whole-table replace + empty-input truncate (SDK oracle) |
| PISDK-OW-PK-WHOLE | PK whole-table overwrite drops keys not in replacement set |
| PISDK-OW-DYNAMIC | Dynamic overwrite subset; empty dynamic input is no-op |
| PISDK-OW-DV | DV PK overwrite after existing rows (SDK oracle) |
| PISDK-NATIVE-DV | NATIVE DV upsert → SDK merged rows |
| PISDK-NATIVE-FILE-INDEX | NATIVE bloom-index append → SDK rows |

Helper: `fe/src/test/java/org/apache/impala/util/paimon/PaimonSdkTableReaderMain.java`
(bundled Impala `IMPALA_PAIMON_VERSION=2.1.0` jars only).

### Bucket-mode overwrite (plan 04, `test_paimon_insert_bucket_overwrite.py`)

| testId | tableType | bucketMode | bucketOption | partitioned | writer route (expected) |
|---|---|---|---|---|---|
| PI-OW-HASH-DYNAMIC-WHOLE | pk | HASH_DYNAMIC | `bucket=-1` | no | JNI (`PAIMON_WRITE_TYPE=JNI`) |
| PI-OW-HASH-DYNAMIC-STATIC | pk | HASH_DYNAMIC | `bucket=-1` | yes | JNI |
| PI-OW-HASH-DYNAMIC-DYNAMIC | pk | HASH_DYNAMIC | `bucket=-1` | yes | JNI; empty dynamic OW no-op |
| PI-OW-HASH-FIXED-PARTITIONED | pk | HASH_FIXED | `bucket=2` | yes | AUTO (NATIVE or JNI) |
| PI-OW-UNAWARE-WHOLE | append | UNAWARE | default | no | AUTO |
| PI-OW-UNAWARE-STATIC | append | UNAWARE | default | yes | AUTO |
| PI-OW-MOD-BUCKET | append | HASH_FIXED | mod fn, `bucket=4` | no | AUTO |

QueryTest routing negatives: `PIN-NATIVE-DYNAMIC` (NATIVE → `bucket:dynamic`), `PIN-POSTPONE-BUCKET`,
`PIN-KEY-DYNAMIC` (INSERT without `PAIMON_CROSS_PARTITION_INSERT_MODE`). Cross-partition OW:
`PIN-OW-CROSS-PART-*` (analysis-gated until plan 20). INSERT-only bucket probes: `PI-HASH-DYNAMIC`,
`PI-MOD-BUCKET`.

| ID | Requirement |
|---|---|
| PI-OW-HASH-DYNAMIC-* | WM5 dynamic-bucket PK overwrite scopes + SDK row oracle |
| PI-OW-HASH-FIXED-PARTITIONED | Fixed-bucket PK static + dynamic partition OW |
| PI-OW-UNAWARE-* | Bucket-unaware append overwrite scopes |
| PI-OW-MOD-BUCKET | Mod bucket-function replacement rows |

### Merge-engine and changelog overwrite (plan 03, `test_paimon_insert_merge_overwrite.py`)

Overwrite replaces in-scope files; merge engines apply only to ordered replacement input.
Paimon 2.1.x overwrite commits do not carry changelog increments — tests use SDK final rows.

| ID | mergeEngine | changelogProducer | Scope |
|---|---|---|---|
| PI-OW-MERGE-AGG-WHOLE | aggregation | none | whole |
| PI-OW-MERGE-AGG-STATIC | aggregation | none | static partition |
| PI-OW-MERGE-PARTIAL-WHOLE | partial-update | none | whole |
| PI-OW-MERGE-PARTIAL-STATIC | partial-update | none | static partition |
| PI-OW-MERGE-FIRST-ROW-WHOLE | first-row | none | whole |
| PI-OW-MERGE-FIRST-ROW-STATIC | first-row | none | static partition |
| PI-OW-CHANGELOG-LOOKUP | deduplicate | lookup | whole |
| PI-OW-CHANGELOG-NONE | deduplicate | none | whole |
| PI-OW-CHANGELOG-FULL-COMPACTION | deduplicate | full-compaction | whole |
| PINAT-OW-MERGE-AGG | aggregation | none | whole (NATIVE) |

Planner cross-check: `PIP-OW-CHANGELOG-LOOKUP` (lookup PK whole-table overwrite plan).

### CHAR/BINARY read after INSERT (plan 09, `test_paimon_insert_char_binary.py`)

Cap Paimon planner row-size estimates for max-length BINARY so SELECT and mem/CPC costs
stay valid. QueryTest covers INSERT→SELECT length checks.

| ID | Requirement |
|---|---|
| PI-TYPE-BINARY | INSERT + `length(b)` SELECT |
| PI-TYPE-CHAR-BINARY | CHAR padding + BINARY NULL in one projection |
| test_paimon_insert_char_binary | E2E SELECT smoke + SDK row count |

### TIMESTAMP_LTZ INSERT (plan 10, `test_paimon_insert_timestamp_ltz.py`)

Impala session `TIMEZONE` defines how `TIMESTAMP` literals are interpreted for Paimon
`TIMESTAMP_LTZ` columns: the JNI/native converter calls `LocalToUtc(session zone)` before
writing UTC instants. Tables are bootstrapped with `PaimonSdkCreateLtzTableMain` because
`CREATE TABLE` cannot declare Paimon `TIMESTAMP_LTZ` today. SDK rows use
`ts=utc_micros:<epoch>` from `PaimonSdkTableReaderMain`.

| ID | Requirement |
|---|---|
| PI-TYPE-TIMESTAMP-LTZ | UTC + Asia/Shanghai constant INSERT; SDK micros oracle |
| PI-OW-TYPE-TIMESTAMP-LTZ | INSERT OVERWRITE replaces one key's instant |
| PISDK-TIMESTAMP-LTZ | Reader `utc_micros` format (JUnit LTZ01) |
| PINAT-NATIVE-TIMESTAMP-LTZ | Forced NATIVE INSERT on LTZ table; SDK `utc_micros` oracle |

### Native format overwrite (plan 22, `test_paimon_insert_format_overwrite.py`)

NATIVE Parquet (default) and ORC `file.format` tables keep correct final rows after
whole-table and static-partition INSERT OVERWRITE (SDK oracle).

| ID | Requirement |
|---|---|
| PINAT-OW-FORMAT-PARQUET-WHOLE | Default parquet append whole-table OW |
| PINAT-OW-FORMAT-ORC-WHOLE | ORC property whole-table OW |
| PINAT-OW-FORMAT-ORC-STATIC | ORC static partition OW |

### File-index overwrite (plan 21, `test_paimon_insert_file_index_overwrite.py`)

Bloom/bitmap indexes must not return stale rows after NATIVE overwrite; selective predicates
and `file_indexes` metadata are checked alongside SDK full-table rows.

| ID | Requirement |
|---|---|
| PINAT-OW-FILE-INDEX-BLOOM-WHOLE | Whole-table overwrite; id=42 gone, id=99 found |
| PINAT-OW-FILE-INDEX-BLOOM-STATIC | Static partition OW; other partitions untouched |
| PINAT-OW-FILE-INDEX-BITMAP-WHOLE | Bitmap whole-table overwrite + predicate checks |
| PINAT-OW-FILE-INDEX-BITMAP-DYNAMIC | Dynamic partition overwrite |

### Full-compaction changelog on INSERT (plan 08, `test_paimon_insert_full_compaction_changelog.py`)

Positive `full-compaction.delta-commits` routes AUTO to JNI (`changelog:full-compaction`);
`PaimonJniWriter` tracks `writeAndReturn` buckets and runs `compact(..., true)` before
`prepareCommit()`. OVERWRITE does not use this path.

| ID | Requirement |
|---|---|
| PI-CHANGELOG-FULL-COMPACTION* | QueryTest upsert + incremental + snap counts |
| PI-CHANGELOG-FULL-COMPACTION-AUTO | SDK rows + changelog snap count |
| PI-CHANGELOG-FULL-COMPACTION-NO-DELTA-OPTION | No positive delta → zero changelog snaps |
| PI-CHANGELOG-FULL-COMPACTION-EMPTY | Empty INSERT invents no compact snapshots |
| PIN-NATIVE-FULL-COMPACTION-REJECT | `PAIMON_WRITE_TYPE=NATIVE` analysis error |

### Concurrent writers (`test_paimon_insert_concurrent.py`, `execute_serially`)

| ID | Requirement |
|---|---|
| PIC-APPEND | Concurrent INSERT INTO from each impalad; final rows = union |
| PIC-PK | Concurrent disjoint-key PK upserts; all keys present |
| PIC-OW-PART | Concurrent static OVERWRITE of different partitions |
| PIC-OW-CONFLICT | Concurrent OVERWRITE same table; ≥1 winner; conflict OK |

Uses `threading.Barrier` + one client per impalad (`create_client_for_nth_impalad`).
Final-state-only asserts after all writers finish.

## Gap audit

| Gap | Why not covered here | Suggested follow-up |
|---|---|---|
| Impala automatic commit-conflict retry | SUPPORTED (partial) | Catalogd bounded IO retry in `PaimonCatalogOpExecutor`; Paimon core handles manifest CAS | PIC-* still tolerates some harness races |
| full-compaction changelog emission on INSERT | **Closed (plan 08):** JNI `writeAndReturn` + pre-commit `compact(..., true)` when delta-commits > 0 | `test_paimon_insert_full_compaction_changelog` |
| Stale docs claim “Impala doesn't write changelog files” | Disproved for `changelog-producer=lookup` by `PI-CHANGELOG-LOOKUP*` | Update `docs/topics/impala_paimon.xml` incremental section |
| first-row merge engine visibility | INSERT paths covered in `test_paimon.py`; OW in `PI-OW-MERGE-FIRST-ROW-*` | Extend PINAT first-row OW if NATIVE gap found |
| NATIVE DV OVERWRITE after existing rows | SUPPORTED | `PINAT-DV-OW-AFTER-ROWS-WHOLE` + writer ignore-previous-files / overwrite builder | Single overwrite snapshot; no writer compact/deletion overlap |
| TIME / exotic format NATIVE rejects via DDL | Impala CREATE rejects TIME and non-parquet/orc formats before router | Keep `PaimonWriteRouterTest` unit coverage |
| Experimental WM13/WM14 AUTO cells | Explicitly gated out of AUTO (WR7) | Keep REJECT/JNI until experimental policy flips |
| Full WR2 native catalogd committer | Impala keeps Java `TableCommitImpl` + versioned CommitMessage wire | Optional future if Java deserialize proves brittle |
| ACL / permission-denied writes | Minicluster often lacks restrictive ACLs | Env-gated custom_cluster or Ranger cases |
| Manifest / file-count / snapshot-id assertions | Brittle across writer versions | Prefer logical SELECT + SDK row checks |
| TIMESTAMP_LTZ write path | **Closed (plan 10):** JNI + forced NATIVE INSERT e2e via shared converter | `test_paimon_insert_timestamp_ltz`; scans still `type:timestamp-ltz` |
| Native COUNT(*) empty-projection scan crash | `PaimonScannerBase::CollectProjection` SIGSEGV with empty projection; INSERT tests use `count(id)` instead | Fix CollectProjection / count-star path separately |
| Impala-managed HASH_FIXED partitioned PK CREATE | **Closed (plan 11):** `PRIMARY KEY(..., part)` resolves `PARTITIONED BY` cols | `PI-PK-PART-CREATE` / `PI-PK-PART-INSERT-SMOKE`; cross-partition upsert remains separate gates |
| Cross-partition PK INSERT OVERWRITE | Whole-table: `PI-OW-CROSS-PART-WHOLE`; scoped static/dynamic still gated | Plan 20 CPO03–CPO06 for `PIN-OW-CROSS-PART-STATIC` / dynamic |
| CHAR + BINARY projection mem estimate | **Closed (plan 09):** planner caps max-length BINARY in `PaimonScanNode` | `PI-TYPE-CHAR-BINARY` |
| BINARY SELECT processing cost | **Closed (plan 09):** same caps fix negative mem/CPC cost | `PI-TYPE-BINARY` + `test_paimon_insert_char_binary` |
| Cross-engine INSERT regression | Intentionally untouched | Existing non-Paimon INSERT suites remain the guard |

## How to run

```bash
export IMPALA_HOME=$(git rev-parse --show-toplevel) && cd "${IMPALA_HOME}" \
  && source "${IMPALA_HOME}/bin/impala-config.sh" && source "${IMPALA_HOME}/bin/set-classpath.sh"

# Requires running Impala minicluster + loaded functional_parquet.

N=${NUM_CONCURRENT_TESTS:-$(( $(nproc) / 2 ))}
${IMPALA_HOME}/bin/impala-py.test tests/query_test/test_paimon.py \
  -k "test_paimon_insert or test_paimon_insert_negative or insert_native" \
  -m "not execute_serially" -n $N
${IMPALA_HOME}/bin/impala-py.test tests/query_test/test_paimon_insert_sdk.py \
  -k "test_paimon_insert_sdk" \
  -m "not execute_serially" -n $N
${IMPALA_HOME}/bin/impala-py.test tests/query_test/test_paimon_insert_concurrent.py \
  -m "execute_serially"

cd "${IMPALA_HOME}/fe"
mvn test -Dtest="PaimonWriteRouterTest,PlannerTest#testPaimonInsert"
cd "${IMPALA_HOME}"
```
