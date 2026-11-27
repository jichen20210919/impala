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

#include "exec/paimon/paimon-scanner-base.h"

#include <unordered_set>

#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-scan-node.h"
#include "gen-cpp/CatalogObjects_types.h"
#include "gutil/strings/substitute.h"

#include "common/names.h"

namespace impala {

PaimonScannerBase::PaimonScannerBase(PaimonScanNode& scan_node)
  : scan_node_(scan_node),
    tuple_desc_(scan_node.tuple_desc_),
    table_name_(scan_node.table_name_) {}

Status PaimonScannerBase::Prepare(RuntimeState* state) {
  return CollectProjection();
}

Status PaimonScannerBase::Init(RuntimeState* state) { return Status::OK(); }

Status PaimonScannerBase::ScanTable(RuntimeState* state) { return Status::OK(); }

Status PaimonScannerBase::GetNextBatchDirect(RuntimeState* state,
    struct ArrowArray** array, struct ArrowSchema** schema, long* rows, void* arg) {
  *rows = 0;
  return Status::OK();
}

Status PaimonScannerBase::CountRows(RuntimeState* state, int64_t* row_count) {
  return Status("Count(*) optimization is not supported for this Paimon scanner");
}

void* PaimonScannerBase::GetNextBatchArg(RuntimeState* state) { return nullptr; }

Status PaimonScannerBase::OnArrowBatchFetched(long offheap_consumed_bytes) {
  return Status::OK();
}

Status PaimonScannerBase::NormalizeBatch(std::shared_ptr<arrow::RecordBatch>* batch) {
  return Status::OK();
}

void PaimonScannerBase::Close(RuntimeState* state) {}

Status PaimonScannerBase::CollectProjection() {
  project_field_ids_.clear();
  project_field_names_.clear();
  read_row_kind_ = false;
  read_split_metadata_ = false;
  num_table_columns_ = 0;
  bool read_row_id = false;
  bool read_sequence_number = false;
  const vector<ColumnDescriptor>& col_descs = tuple_desc_->table_desc()->col_descs();
  std::unordered_set<int> seen_cols;
  for (const SlotDescriptor* slot_desc : tuple_desc_->slots()) {
    if (slot_desc->IsVirtual()) {
      switch (slot_desc->virtual_column_type()) {
        case TVirtualColumnType::PAIMON_ROW_KIND:
          read_row_kind_ = true;
          break;
        case TVirtualColumnType::PAIMON_ROW_ID:
          read_row_id = true;
          break;
        case TVirtualColumnType::PAIMON_SEQUENCE_NUMBER:
          read_sequence_number = true;
          break;
        case TVirtualColumnType::INPUT_FILE_NAME:
        case TVirtualColumnType::FILE_POSITION:
        case TVirtualColumnType::PARTITION_VALUE_SERIALIZED:
        case TVirtualColumnType::BUCKET_ID:
          // Filled by PaimonScanNode from TPaimonSplit metadata on the JNI path.
          read_split_metadata_ = true;
          break;
        default:
          return Status(Substitute("Unsupported virtual column $0 for Paimon table $1",
              to_string(slot_desc->virtual_column_type()), table_name_));
      }
      continue;
    }
    // The count(*) optimization slot has no column path.
    if (slot_desc->col_path().empty()) continue;
    int col_idx = slot_desc->col_path()[0];
    DCHECK_LT(col_idx, col_descs.size());
    if (!seen_cols.insert(col_idx).second) continue;
    // Top level ColumnDescriptors store the field ids.
    int field_id = col_descs[col_idx].field_id();
    DCHECK_NE(field_id, -1);
    project_field_ids_.push_back(field_id);
    project_field_names_.push_back(col_descs[col_idx].name());
  }
  num_table_columns_ = project_field_ids_.size();
  if (read_row_id) {
    project_field_ids_.push_back(PAIMON_ROW_ID_FIELD_ID);
    project_field_names_.push_back(PAIMON_ROW_ID_FIELD_NAME);
  }
  if (read_sequence_number) {
    project_field_ids_.push_back(PAIMON_SEQUENCE_NUMBER_FIELD_ID);
    project_field_names_.push_back(PAIMON_SEQUENCE_NUMBER_FIELD_NAME);
  }
  return Status::OK();
}

} // namespace impala
