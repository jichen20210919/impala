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
  // Serialized list of paimon predicate java object.
  2: optional binary predicates_list_obj
}
// Native scan setting for paimon scan node.
struct TPaimonNativeScanSetting {
  // table location for native scan.
  1: required string table_location
  // snapshot id for native scan.
  2: optional i64 snapshot_id
  // Paimon predicate tree for native scan (paimon-cpp PredicateBuilder).
  3: optional TPaimonPredicate predicate
  // JSON of the Paimon TableSchema, used by paimon-cpp SetTableSchema.
  4: optional string table_schema_json
  // Table options forwarded to paimon-cpp ReadContextBuilder.SetOptions.
  5: optional map<string, string> table_options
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
  // serialized list of paimon predicate object.
  4: optional binary predicates_list_obj;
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
}

struct TPaimonSplit {
  // whether the split is a data split.
  1: required bool is_data_split;
  // serialized form of split lists.
  2: required list<binary> data_split
}

// Parameters of the native (paimon-cpp) Paimon table sink used by INSERT.
// Paimon specific information about one node of a field type.
struct TPaimonTypeNodeInfo {
  // Precision of a TIMESTAMP or TIMESTAMP_LTZ node, -1 for other types.
  1: required i32 timestamp_precision
  // Whether the node is a TIMESTAMP_LTZ.
  2: required bool is_timestamp_ltz
}

struct TPaimonTableSink {
  // Root location of the Paimon table.
  1: required string table_location
  // Options passed to paimon-cpp WriteContextBuilder.SetOptions().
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
  // num_buckets > 0.
  7: optional list<i32> bucket_key_field_pos
  // Whether the table has a primary key.
  8: required bool is_pk_table
  // Value of the 'partition.default-name' option, used for NULL partition values.
  9: required string partition_default_name
  // For each Paimon field (in schema order), the nodes of its type tree in pre-order:
  // an ARRAY node is followed by its element, a MAP node by its key and its value, and
  // a ROW node by its fields in order.
  10: required list<list<TPaimonTypeNodeInfo>> field_type_nodes
}

enum TPaimonOperation {
  INSERT = 0
  UPDATE = 1
  DELETE = 2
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
  // Commit messages produced by paimon-cpp CommitMessage::Serialize().
  6: required list<binary> commit_messages
}
