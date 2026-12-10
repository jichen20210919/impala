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

# Paimon INSERT coverage (Impala JNI writer + SDK 2.1.0)

Branch baseline: JNI BatchTableWrite path only (no `PAIMON_WRITE_TYPE` / native
writer routing on this suite).

## Support / assumptions matrix

| Capability | Class | Impala evidence | Paimon 2.1.0 note | Expected semantics |
|---|---|---|---|---|
| Append-only INSERT/OVERWRITE | SUPPORTED | `PaimonWriteUtil`, `paimon-insert.test` | `BatchTableWrite` | Append preserves rows; unpartitioned OVERWRITE replaces/truncates |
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
| changelog-producer=full-compaction | SUPPORTED* | `PI-CHANGELOG-FULL-COMPACTION*` | Writable; compact changelog not observed on Impala INSERT | *Merged rows + options ok; changelog gen gap |
| KEY_DYNAMIC / POSTPONE / changelog=INPUT | UNSUPPORTED | Explicit analysis gates; `PIN-*` | Modes exist in SDK | Stable `AnalysisException` |
| Complex types (ARRAY/MAP/STRUCT) | UNSUPPORTED | Converter allowlist only scalars; `PIN-COMPLEX-*` | SDK can store complex | Expected-error at CREATE |
| Native writer / AUTO routing | UNSUPPORTED on this branch | JNI-only commit | N/A | Out of suite until native/AUTO commit |
| Concurrent writers / commit conflicts | SUPPORTED* | `test_paimon_insert_concurrent` (PIC-*) | Commit/snapshot races without Impala-side retry | *Append/PK retry conflict+FNFE; same-target OW allows conflict losers |
| Partial-update merge engine | UNKNOWN (gap) | Not probed as a dedicated WRITE mode in this suite | Exists in 2.1.0 | Future experiment; do not invent expectations |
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
| PIN-PK-PART-CREATE | Impala CREATE cannot include partition cols in PRIMARY KEY |
| PIP-HASH-FIXED (preloaded `paimon_pk_mor`) | Plan coverage for HASH_FIXED partitioned PK writes |
| PI-TYPE-* | alltypes + decimal boundary / CHAR pad / DATE partition |
| PI-HASH-DYNAMIC / PI-MOD-BUCKET | Dynamic and mod bucket modes |
| PI-MERGE-AGG / PI-DV-WRITE | Aggregation merge engine + DV writes |
| PI-CHANGELOG-LOOKUP* | lookup producer: merge + incremental changelog + snap counts |
| PI-CHANGELOG-NONE* | none producer: merge; zero changelog_record_count |
| PI-CHANGELOG-FULL-COMPACTION* | FC producer writable; options kept; no changelog snaps yet |
| PI-OW-PRESERVE-SCHEMA / PI-SELF-OVERWRITE | Schema/properties preserved; self-overwrite |

### Negative QueryTest (`paimon-insert-negative.test` → `test_paimon_insert_negative`)

| ID | Requirement |
|---|---|
| PIN-COMPLEX-* | Complex-type CREATE rejected |
| PIN-PART-ON-UNPART / PIN-MISSING-PARTITION-CLAUSE | Partition clause validation; follow-up SELECT proves unchanged |
| PIN-NO-SUCH-* / PIN-COL-COUNT-MISMATCH / PIN-UNKNOWN-COLUMN | Analysis failures; unchanged data after column fails |
| PIN-CHANGELOG-INPUT / PIN-POSTPONE-BUCKET / PIN-KEY-DYNAMIC | Unsupported write modes |
| PIN-DELETE-UNSUPPORTED / PIN-MERGE-UNSUPPORTED | DML not yet supported |

### PlannerTest (`PlannerTest/paimon-insert.test` → `PlannerTest#testPaimonInsert`)

| ID | Requirement |
|---|---|
| (unpartitioned UNAWARE baseline) | No exchange before writer |
| PIP-HASH-FIXED | HASH exchange on partition + bucket keys |
| PIP-DV-SINGLE-WRITER | UNPARTITIONED exchange (single writer / merge fragment) |
| PIP-CHANGELOG-LOOKUP-SINGLE-WRITER | lookup producer → UNPARTITIONED single writer |
| PIP-COLUMN-LIST | Explicit column-list insert plan |

### SDK 2.1.0 verification (`test_paimon_insert_sdk.py`)

| ID | Requirement |
|---|---|
| PISDK-APPEND | Impala append → SDK read matches logical rows |
| PISDK-PK | Impala PK upsert → SDK read shows merged keys |
| PISDK-CHANGELOG-LOOKUP | lookup producer upsert → SDK merged rows |
| PISDK-OW-STATIC | Static partition overwrite; untouched partition still present |

Helper: `fe/src/test/java/org/apache/impala/util/paimon/PaimonSdkTableReaderMain.java`
(bundled Impala `IMPALA_PAIMON_VERSION=2.1.0` jars only).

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
| Impala automatic commit-conflict retry | PIC harness retries commit/FNFE races; production path has no retry loop | Optional catalogd/commit retry policy |
| full-compaction changelog emission on INSERT | Writable with `write-only=false`, but Impala commits stay APPEND without changelog manifests | Dedicated compact/procedure path or writer compact trigger |
| Stale docs claim “Impala doesn't write changelog files” | Disproved for `changelog-producer=lookup` by `PI-CHANGELOG-LOOKUP*` | Update `docs/topics/impala_paimon.xml` incremental section |
| Partial-update / first-row merge engines beyond aggregation | Not classified as SUPPORTED after a dedicated probe in this change | One-shot CREATE+INSERT experiment; then SUPPORTED test or UNSUPPORTED CATCH |
| Native writer / `PAIMON_WRITE_TYPE=AUTO` | Out of scope on JNI-only branch | Land with native/AUTO commit + separate planner/routing tests |
| ACL / permission-denied writes | Minicluster often lacks restrictive ACLs | Env-gated custom_cluster or Ranger cases |
| Manifest / file-count / snapshot-id assertions | Brittle across writer versions | Prefer logical SELECT + SDK row checks |
| TIMESTAMP_LTZ write path | Writable status depends on converter allowlist; not asserted as positive here | Add PI/PIN once creatable/writable behavior is frozen |
| Native COUNT(*) empty-projection scan crash | `PaimonScannerBase::CollectProjection` SIGSEGV with empty projection; INSERT tests use `count(id)` instead | Fix CollectProjection / count-star path separately |
| Impala-managed HASH_FIXED partitioned PK CREATE + across-partition upsert | CREATE rejects `PRIMARY KEY(..., part)` when `part` is only in `PARTITIONED BY` | External/preloaded fixtures or CREATE EXTERNAL after SDK schema write |
| CHAR + BINARY projection mem estimate | Combined projection hits `Mem estimate must be set` | Fix slot size / mem estimate for CHAR+BINARY Paimon scans |
| BINARY SELECT processing cost | `PI-TYPE-BINARY` verifies INSERT only; SELECT hits invalid negative cost | Fix Paimon BINARY slot/avg-size cost model |
| Cross-engine INSERT regression | Intentionally untouched | Existing non-Paimon INSERT suites remain the guard |

## How to run

```bash
export IMPALA_HOME=$(git rev-parse --show-toplevel) && cd "${IMPALA_HOME}" \
  && source "${IMPALA_HOME}/bin/impala-config.sh" && source "${IMPALA_HOME}/bin/set-classpath.sh"

# Requires running Impala minicluster + loaded functional_parquet.

N=${NUM_CONCURRENT_TESTS:-$(( $(nproc) / 2 ))}
${IMPALA_HOME}/bin/impala-py.test tests/query_test/test_paimon.py \
  -k "test_paimon_insert or test_paimon_insert_negative" \
  -m "not execute_serially" -n $N
${IMPALA_HOME}/bin/impala-py.test tests/query_test/test_paimon_insert_sdk.py \
  -k "test_paimon_insert_sdk" \
  -m "not execute_serially" -n $N
${IMPALA_HOME}/bin/impala-py.test tests/query_test/test_paimon_insert_concurrent.py \
  -m "execute_serially"

cd "${IMPALA_HOME}/fe"
mvn test -Dtest="PlannerTest#testPaimonInsert"
cd "${IMPALA_HOME}"
```
