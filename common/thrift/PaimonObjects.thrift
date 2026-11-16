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
  // Serialized PaimonJniReadFilter (partition + data), once per scan fragment.
  4: optional binary paimon_read_filters;
  // mem limit from backend.
  // not set means no limit.
  5: optional i64 mem_limit_bytes
  // arrow batch size
  6: optional i32 batch_size
  // fragment id, for logging.
  7: optional Types.TUniqueId fragment_id;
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
}