// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

namespace py impala_thrift_gen.PaimonObjects
namespace cpp impala
namespace java org.apache.impala.thrift

include "Types.thrift"
include "Data.thrift"

// Scan type for paimon scan node.
enum TPaimonScanType {
  // Jni based scan
  PAIMON_SCAN_JNI = 0
  // Native based scan
  PAIMON_SCAN_NATIVE = 1
}

// Node kind in a flat pre-order TPaimonPredicate tree.
enum TPaimonPredicateKind {
  LEAF = 0
  AND = 1
  OR = 2
  NOT = 3
}

// Leaf comparison / null / string ops, aligned with paimon-cpp PredicateBuilder.
enum TPaimonPredicateOp {
  EQ = 0
  NE = 1
  LT = 2
  LE = 3
  GT = 4
  GE = 5
  IS_NULL = 6
  IS_NOT_NULL = 7
  IN = 8
  NOT_IN = 9
  STARTS_WITH = 10
  ENDS_WITH = 11
  CONTAINS = 12
  LIKE = 13
}

// Primitive field types aligned with paimon::FieldType in defs.h.
enum TPaimonFieldType {
  BOOLEAN = 1
  TINYINT = 2
  SMALLINT = 3
  INT = 4
  BIGINT = 5
  FLOAT = 6
  DOUBLE = 7
  STRING = 8
  BINARY = 9
  TIMESTAMP = 10
  DECIMAL = 11
  DATE = 12
}

// Typed literal for a leaf predicate.
struct TPaimonLiteral {
  1: required TPaimonFieldType type
  2: optional bool is_null
  3: optional bool bool_val
  // Used for TINYINT, SMALLINT, INT and BIGINT.
  4: optional i64 i64_val
  // Used for FLOAT and DOUBLE.
  5: optional double double_val
  6: optional string string_val
  7: optional binary binary_val
  8: optional binary decimal_unscaled
  9: optional i32 decimal_precision
  10: optional i32 decimal_scale
  // Days since Unix epoch.
  11: optional i32 date_days
  12: optional i64 ts_millis
  // Nanos within the millisecond, range 0..999999.
  13: optional i32 ts_nanos_of_millis
}

struct TPaimonLeafPredicate {
  1: required TPaimonPredicateOp op
  // 0-based index into the table row type.
  2: required i32 field_index
  3: required string field_name
  4: required TPaimonFieldType field_type
  5: optional list<TPaimonLiteral> literals
}

// One node in a flat pre-order predicate tree.
struct TPaimonPredicateNode {
  1: required TPaimonPredicateKind kind
  // 0 for LEAF, N for AND/OR, 1 for NOT.
  2: required i32 num_children
  // Set when kind is LEAF.
  3: optional TPaimonLeafPredicate leaf
}

// Flat pre-order tree of predicate nodes.
struct TPaimonPredicate {
  1: required list<TPaimonPredicateNode> nodes
}

// Jni scan setting for paimon scan node.
struct TPaimonJNIScanSetting {
  // Serialized paimon api table java object.
  1: required binary paimon_table_obj
  // Serialized PaimonJniReadFilter (partition + data), once per scan fragment.
  2: optional binary paimon_read_filters
}
// Native scan setting for paimon scan node.
struct TPaimonNativeScanSetting {
  // table location for native scan.
  1: required string table_location
  // snapshot id for native scan.
  2: optional i64 snapshot_id
  // JSON of the Paimon TableSchema, used by paimon-cpp SetTableSchema.
  3: optional string table_schema_json
  // Table options forwarded to paimon-cpp ReadContextBuilder.SetOptions.
  4: optional map<string, string> table_options
  // Paimon predicate tree for native scan (paimon-cpp PredicateBuilder).
  5: optional TPaimonPredicate predicate
}

// TopN pushdown parameters for ReadBuilder.withTopN.
struct TPaimonTopN {
  // Ordinal index of the sort field in the table row type.
  1: required i32 field_index
  2: required string field_name
  3: required bool ascending
  4: required bool nulls_first
  5: required i32 limit
}

// Paimon scan node thrift object.
struct TPaimonScanNode {
  // Tuple id for paimon scan node.
  1: required Types.TTupleId tuple_id
  // Scan type for paimon scan node.
  2: required TPaimonScanType paimon_scan_type
  // Impala table name.
  3: required string table_name;
  // Jni scan setting for paimon scan node.
  // should be set if paimon_scan_type is PAIMON_SCAN_JNI.
  4: optional TPaimonJNIScanSetting jni_scan_setting
  // Native scan setting for paimon scan node.
  // should be set if paimon_scan_type is PAIMON_SCAN_NATIVE.
  5: optional TPaimonNativeScanSetting native_scan_setting
  // Byte offset of the BIGINT slot holding the row count when count(*)
  // optimization is enabled for a native scan. Unset for JNI scans.
  6: optional i32 count_star_slot_offset
  // When true with count_star_slot_offset, each assigned TPaimonSplit carries
  // merged_row_count and the backend sums those values instead of CreateCountReader.
  7: optional bool count_star_metadata
  // LIMIT pushed into Paimon split planning (and the JNI/native readers). Unset when
  // residual conjuncts or runtime filters prevent pushdown.
  8: optional i32 pushed_limit
  // Parallel lists for MIN/MAX metadata optimization. Each entry is one optimized
  // MIN/MAX slot: offset into the scan tuple and the FE-computed global value.
  // Unset fields on a TColumnValue mean NULL.
  9: optional list<i32> minmax_slot_offsets
  10: optional list<Data.TColumnValue> minmax_values
  // True when ORDER BY ... LIMIT was pushed via ReadBuilder.withTopN (split prune;
  // JNI also applies reader-side TopN). Native uses this to disable prefetch.
  11: optional bool topn_pushed
  // TopN parameters for the JNI reader when topn_pushed is set.
  12: optional TPaimonTopN topn
  // Fixed-bucket count when CoreOptions.bucket() > 0. Unset otherwise.
  13: optional i32 fixed_bucket_count
  // Field indexes (in the table row type) of the bucket-key columns, in order.
  // Set together with fixed_bucket_count.
  14: optional list<i32> bucket_key_field_indexes
  // Java-serialized Paimon Table, set with fixed_bucket_count so the backend can
  // map IN_LIST values to bucket ids (native path has no table object otherwise).
  15: optional binary paimon_table_obj_for_bucket_rf
}

// Wrapper so the backend can pass IN_LIST values to the Java bucket pruner.
struct TPaimonColumnValueList {
  1: required list<Data.TColumnValue> values
}

// Jni scan open param thrift object.
// It will be passed to frontend
// PaimonJniScanner to open scan.
struct TPaimonJniScanParam {
  // Serialized paimon api table object.
  1: required binary paimon_table_obj
  // Thrift serialized splits for the Jni Scanner.
  2: required list<binary> splits
  // Field id list for projection.
  3: required list<i32> projection
  // Serialized PaimonJniReadFilter (partition + data), once per scan fragment.
  4: optional binary paimon_read_filters;
  // mem limit from backend.
  // not set means no limit.
  5: optional i64 mem_limit_bytes
  // arrow batch size
  6: optional i32 batch_size
  // fragment id, for logging.
  7: optional Types.TUniqueId fragment_id;
  // If true, the batches start with a '_VALUE_KIND' TINYINT column holding the row
  // kind of each record, like the batches of paimon-cpp readers.
  8: optional bool read_row_kind
  // Row limit for ReadBuilder.withLimit when the FE pushed LIMIT. Unset means no
  // reader-side limit.
  9: optional i32 limit
  // TopN for ReadBuilder.withTopN when the FE pushed ORDER BY ... LIMIT.
  10: optional TPaimonTopN topn
  // When true, projection may include the sentinel search-score field id and the
  // JNI scanner materializes __paimon_search_score from ScoreRecordIterator.
  11: optional bool emit_search_score
}

// Kind of a serialized Paimon split, one entry per data_split element.
enum TPaimonSplitKind {
  // paimon DataSplit, readable by paimon-cpp and the JNI scanner.
  DATA_SPLIT = 0
  // paimon IndexedSplit (global index row ranges), readable by paimon-cpp and the
  // JNI scanner.
  INDEXED_SPLIT = 1
  // Java-serialized split, readable only by the JNI scanner.
  JAVA_SERIALIZED = 2
}

struct TPaimonSplit {
  // whether the split is a data split.
  1: required bool is_data_split;
  // serialized form of split lists.
  2: required list<binary> data_split
  // kind of each entry in data_split. Unset means every entry is a data split
  // or Java-serialized, as indicated by is_data_split.
  3: optional list<TPaimonSplitKind> split_kind
  // Exact merged row count for this scan range when count_star_metadata is set.
  // Sum of DataSplit.mergedRowCount() for every split in this range.
  4: optional i64 merged_row_count
  // Clustering-column values in table clustering order. Unset for non-DataSplit
  // or unpartitioned tables. Used for runtime partition pruning.
  5: optional list<Data.TColumnValue> partition_values
  // DataSplit.bucket(); unset when unknown / non-DataSplit.
  6: optional i32 bucket_id
  // Absolute path of the first data file in the first DataSplit, for INPUT__FILE__NAME
  // when the range has a single file. Unset for multi-file or non-DataSplit ranges.
  7: optional string input_file_name
}

// Which backend writer implementation the planner selected for INSERT.
enum TPaimonWriteType {
  PAIMON_WRITE_JNI = 0
  PAIMON_WRITE_NATIVE = 1
}

// Parameters of the Paimon table sink used by INSERT.
struct TPaimonTableSink {
  // Root location of the Paimon table.
  1: required string table_location
  // Options passed to the writer (Java table.copy() / paimon-cpp WriteContext).
  2: required map<string, string> write_options
  // Names of the Paimon fields, in Paimon schema order.
  3: required list<string> field_names
  // For each Paimon field (in schema order), the index of the sink output expr
  // producing its value.
  4: required list<i32> field_to_output_expr
  // Names of the partition keys, in Paimon partition key order. The output exprs of
  // the partition keys are always placed after the non-partition fields.
  5: required list<string> partition_keys
  // Paimon 'bucket' option. -1 means unaware bucket.
  6: required i32 num_buckets
  // Positions (in Paimon schema order) of the bucket key fields. Set only when
  // num_buckets > 0. Used by the native writer only.
  7: optional list<i32> bucket_key_field_pos
  // Whether the table has a primary key.
  8: required bool is_pk_table
  // Value of the 'partition.default-name' option, used for NULL partition values.
  9: required string partition_default_name
  // For each Paimon field (in schema order), the precision of a TIMESTAMP or
  // TIMESTAMP_LTZ field, or -1 for other types.
  10: required list<i32> field_timestamp_precision
  // For each Paimon field (in schema order), whether it is a TIMESTAMP_LTZ field.
  11: required list<bool> field_is_timestamp_ltz
  // Selected writer implementation (from PAIMON_WRITE_TYPE + PaimonWriteRouter).
  12: required TPaimonWriteType write_type = TPaimonWriteType.PAIMON_WRITE_JNI
  // Java-serialized Paimon Table. Required when write_type is PAIMON_WRITE_JNI.
  13: optional binary jni_tbl_obj
  // Commit user shared with catalogd finalize params (PrintId(query_id)).
  14: optional string commit_user
  // EXPLAIN / profile reason when AUTO selected JNI (unset for NATIVE / forced JNI).
  15: optional string write_fallback_reason
  // Cross-partition KEY_DYNAMIC insert mode from PAIMON_CROSS_PARTITION_INSERT_MODE.
  16: optional Types.TPaimonCrossPartitionInsertMode cross_partition_insert_mode
  // Output expr index of __paimon_assigned_bucket for DISTRIBUTED cross-partition writes.
  17: optional i32 assigned_bucket_output_expr_idx
  // Output expr for __paimon_value_kind (Arrow _VALUE_KIND) on DISTRIBUTED writes.
  18: optional i32 value_kind_output_expr_idx
  // INSERT OVERWRITE writer initialization (aligned with catalogd finalize scope).
  19: optional bool is_overwrite
  20: optional bool dynamic_partition_overwrite
  21: optional map<string, string> writer_static_overwrite_partition
  // OPTIMIZE TABLE of a primary-key table. Each row names one (partition, bucket) task
  // through 'partition' output exprs and 'assigned_bucket_output_expr_idx'. The JNI
  // writer runs a full compaction of that bucket and returns its commit messages
  // instead of writing rows. Set only together with 'assigned_bucket_output_expr_idx'.
  22: optional bool compact_mode
}

enum TPaimonOperation {
  INSERT = 0
  UPDATE = 1
  DELETE = 2
  // OPTIMIZE TABLE: the new files replace 'files_to_replace' in a COMPACT snapshot.
  COMPACT = 3
  // MERGE INTO: the sinks write UPDATE_AFTER, DELETE and INSERT rows like UPDATE and
  // DELETE, so the commit is the same as for those statements.
  MERGE = 4
}

// Describes the files an OPTIMIZE TABLE statement of a Paimon table replaces.
struct TPaimonCompactParams {
  // Id of the snapshot the files were selected from.
  1: required i64 initial_snapshot_id
  // Names of the data files that were read by the statement. Catalogd removes exactly
  // these files from the table when it commits the rewritten files.
  2: required list<string> files_to_replace
  // True if the new files may hold fewer rows than the replaced files, or changed rows:
  // the commit of a copy-on-write UPDATE or DELETE of an append-only table. The new
  // files are then not compared with the row count of the replaced files, and a bucket
  // of the replaced files may get no new file.
  3: optional bool rewrite_rows
  // True if the new files may hold more rows than the replaced files: the commit of a
  // copy-on-write MERGE, which also writes the source rows that match no target row.
  // Only meaningful with rewrite_rows.
  4: optional bool rows_may_increase
}

// Paimon-specific part of TFinalizeParams.
struct TPaimonDmlFinalizeParams {
  1: required TPaimonOperation operation
  // Commit user shared by all writers of the statement.
  2: required string commit_user
  // Set for INSERT OVERWRITE that targets a fully static partition or an
  // unpartitioned table. Empty map means the whole table. Not set means dynamic
  // partition overwrite (only partitions receiving data are replaced).
  3: optional map<string, string> static_overwrite_partition
  // Set iff 'operation' is COMPACT.
  4: optional TPaimonCompactParams compact_params
  // Set when the statement writes a Paimon branch (db.tbl.branch_name). Catalogd
  // commits with FileStoreTable.switchToBranch. Unset writes the main branch.
  5: optional string branch_name
}

// Paimon operation sent to catalogd for committing the DML.
struct TPaimonOperationParam {
  1: required TPaimonOperation operation
  2: required string commit_user
  3: required bool is_overwrite
  // See TPaimonDmlFinalizeParams.static_overwrite_partition.
  4: optional map<string, string> static_overwrite_partition
  // Serialization version of 'commit_messages'.
  5: required i32 commit_message_version
  // Commit messages produced by the JNI writer's CommitMessageSerializer.
  6: required list<binary> commit_messages
  // Coordinator query id for commit diagnostics and idempotency correlation.
  7: optional string query_id
  // Stable Paimon batch commit identifier (BatchWriteBuilder.COMMIT_IDENTIFIER).
  8: optional i64 commit_identifier
  // Hex digest of serialized commit_messages for duplicate-retry validation.
  9: optional string commit_messages_digest
  // Set iff 'operation' is COMPACT. See TPaimonDmlFinalizeParams.compact_params.
  10: optional TPaimonCompactParams compact_params
  // See TPaimonDmlFinalizeParams.branch_name.
  11: optional string branch_name
}
