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

#include "exec/paimon/paimon-parquet-run-reader.h"

#include <cctype>

#include <gutil/strings/substitute.h>

#include "exec/filter-context.h"
#include "exec/hdfs-scan-node-base.h"
#include "exec/parquet/hdfs-parquet-scanner.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"

#include "common/names.h"

using org::apache::impala::fb::FbPaimonMergeFile;
using namespace impala::io;

namespace impala {

namespace {

string ToLower(string s) {
  for (char& c : s) c = static_cast<char>(::tolower(static_cast<unsigned char>(c)));
  return s;
}

} // namespace

PaimonParquetRunReader::PaimonParquetRunReader(PaimonParquetRunHost* host,
    RuntimeState* state, const FbPaimonMergeFile* file,
    const vector<const SlotDescriptor*>& key_slots,
    const SlotDescriptor* sequence_slot, const SlotDescriptor* value_kind_slot,
    const SlotDescriptor* file_pos_slot)
  : host_(host),
    state_(state),
    file_(file),
    meta_(RunMetadataFromFb(file)),
    key_slots_(key_slots),
    sequence_slot_(sequence_slot),
    value_kind_slot_(value_kind_slot),
    file_pos_slot_(file_pos_slot) {}

Status PaimonParquetRunReader::Open(RuntimeState* state) {
  DCHECK(!opened_);
  DCHECK(!closed_);
  state_ = state;
  if (file_ == nullptr) {
    return Status("Paimon Parquet run missing merge file metadata");
  }
  string format = ToLower(meta_.file_format.empty() ? "parquet" : meta_.file_format);
  if (format != "parquet") {
    return Status(Substitute(
        "Paimon NATIVE_HDFS ordered runs only support parquet, got '$0'", format));
  }
  if (meta_.path.empty()) return Status("Paimon Parquet run missing path");
  if (meta_.has_deletion_vector || file_->deletion_vector() != nullptr) {
    return Status(Substitute(
        "Paimon NATIVE_HDFS run '$0' has a deletion vector; "
        "deletion vectors are not applied inside ordered runs yet",
        meta_.path));
  }
  if (host_ == nullptr) return Status("Paimon Parquet run missing scan host");
  RETURN_IF_ERROR(OpenScanner(state));
  opened_ = true;
  return Status::OK();
}

Status PaimonParquetRunReader::OpenScanner(RuntimeState* state) {
  DCHECK(host_ != nullptr);
  HdfsScanNodeBase* scan_node = host_->scan_node();
  if (scan_node == nullptr) return Status("Paimon Parquet run missing scan node");
  const HdfsTableDescriptor* table = scan_node->hdfs_table();
  if (table == nullptr || !table->IsPaimonHdfsTable()) {
    return Status(
        "Paimon NATIVE_HDFS Parquet runs require a synthetic HdfsTableDescriptor");
  }
  const auto& partitions = table->partition_descriptors();
  if (partitions.empty()) {
    return Status("Paimon MOR table has no partitions for Parquet run reading");
  }
  HdfsPartitionDescriptor* partition = partitions.begin()->second;
  int64_t partition_id = partition->id();

  int64_t file_len = meta_.file_size > 0 ? meta_.file_size :
      (meta_.length > 0 ? meta_.length : 0);
  if (file_len <= 0) {
    return Status(Substitute("Paimon Parquet run '$0' missing file size", meta_.path));
  }

  HdfsFileDesc* desc = nullptr;
  RETURN_IF_ERROR(host_->RegisterRunFile(partition_id, meta_.path, file_len, &desc));
  DCHECK(desc != nullptr);
  if (desc->file_length <= 0) desc->file_length = file_len;
  desc->file_format = THdfsFileFormat::PARQUET;

  // Full-file split so the scanner walks row groups in file order.
  // The anchor file of a merge unit may already have a scheduling split.
  if (desc->splits.empty()) {
    ScanRangeMetadata* split_md = state->obj_pool()->Add(
        new ScanRangeMetadata(partition_id, nullptr));
    ScanRange* original_split = scan_node->AllocateScanRange(desc->GetFileInfo(),
        desc->file_length, /* offset */ 0, {}, split_md, /* disk_id */ 0,
        /* expected_local */ false, BufferOpts::Uncached());
    desc->splits.push_back(original_split);
  }

  vector<HdfsFileDesc*> files = {desc};
  RETURN_IF_ERROR(HdfsParquetScanner::IssueInitialRanges(scan_node, files));

  BufferPool::ClientHandle* bp_client = host_->BufferPoolClientForRun();
  if (bp_client == nullptr) return Status("Paimon Parquet run missing buffer pool");
  int64_t reservation = bp_client->GetReservation();
  ScanRange* footer_range = nullptr;
  // Value and runtime filters run after the merge, on the logical row.
  static const vector<FilterContext> kNoFilters;
  RETURN_IF_ERROR(host_->StartNextScanRangeForRun(
      kNoFilters, &reservation, &footer_range));
  if (footer_range == nullptr) {
    return Status(Substitute(
        "Paimon Parquet run '$0' missing footer scan range", meta_.path));
  }
  scan_range_ = footer_range;

  scanner_ctx_.reset(new ScannerContext(state, scan_node, bp_client, reservation,
      partition, kNoFilters, scan_node->expr_results_pool()));
  scanner_ctx_->AddStream(scan_range_, reservation);
  RETURN_IF_ERROR(host_->OpenParquetScanner(scanner_ctx_.get(), &scanner_));
  row_batch_.reset(new RowBatch(
      scan_node->row_desc(), state->batch_size(), scan_node->mem_tracker()));
  varlen_pool_.reset(new MemPool(scan_node->mem_tracker()));
  next_file_pos_ = 0;
  return Status::OK();
}

Status PaimonParquetRunReader::ConvertBatch(
    RowBatch* row_batch, PaimonKeyValueBatch* out) {
  const TupleDescriptor* tuple_desc = host_->scan_node()->tuple_desc();
  const int tuple_size = tuple_desc->byte_size();
  for (int i = 0; i < row_batch->num_rows(); ++i) {
    TupleRow* row = row_batch->GetRow(i);
    Tuple* tuple = row->GetTuple(0);
    int64_t file_pos = next_file_pos_++;
    if (file_pos_slot_ != nullptr
        && !tuple->IsNull(file_pos_slot_->null_indicator_offset())) {
      file_pos = *tuple->GetBigIntSlot(file_pos_slot_->tuple_offset());
    }
    PaimonKeyValue kv;
    kv.file_position = file_pos;
    kv.key_fields.reserve(key_slots_.size());
    for (const SlotDescriptor* slot : key_slots_) {
      kv.key_fields.push_back(KeyFieldFromSlotBytes(tuple, slot->type(),
          slot->null_indicator_offset(), slot->tuple_offset()));
    }
    if (sequence_slot_ != nullptr
        && !tuple->IsNull(sequence_slot_->null_indicator_offset())) {
      kv.sequence = *tuple->GetBigIntSlot(sequence_slot_->tuple_offset());
    }
    if (value_kind_slot_ != nullptr
        && !tuple->IsNull(value_kind_slot_->null_indicator_offset())) {
      kv.value_kind = *reinterpret_cast<int8_t*>(
          tuple->GetSlot(value_kind_slot_->tuple_offset()));
    } else {
      kv.value_kind = PAIMON_KIND_INSERT;
    }
    DCHECK(varlen_pool_ != nullptr);
    Tuple* copy = tuple->DeepCopy(*tuple_desc, varlen_pool_.get());
    kv.SetBorrowedTuple(copy, tuple_size);
    out->rows.push_back(std::move(kv));
  }
  return Status::OK();
}

Status PaimonParquetRunReader::Next(PaimonKeyValueBatch* batch, bool* eos) {
  DCHECK(opened_ && !closed_);
  DCHECK(batch != nullptr && eos != nullptr);
  batch->Clear();
  *eos = false;
  if (scanner_ == nullptr || scanner_->eos()) {
    *eos = true;
    return Status::OK();
  }
  while (!scanner_->eos()) {
    row_batch_->Reset();
    RETURN_IF_ERROR(scanner_->GetNext(row_batch_.get()));
    RETURN_IF_ERROR(ConvertBatch(row_batch_.get(), batch));
    if (!batch->rows.empty()) return Status::OK();
  }
  *eos = true;
  return Status::OK();
}

void PaimonParquetRunReader::Close(RuntimeState* state) {
  (void)state;
  if (closed_) return;
  closed_ = true;
  if (scanner_ != nullptr) {
    scanner_->Close(row_batch_.get());
    scanner_.reset();
  }
  scanner_ctx_.reset();
  row_batch_.reset();
  if (varlen_pool_ != nullptr) {
    varlen_pool_->FreeAll();
    varlen_pool_.reset();
  }
}

} // namespace impala
