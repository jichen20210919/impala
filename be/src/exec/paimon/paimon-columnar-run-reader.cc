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

#include "exec/paimon/paimon-columnar-run-reader.h"

#include <cctype>
#include <limits>

#include <gutil/strings/substitute.h>

#include "exec/blob-reader.h"
#include "exec/hdfs-scan-node-base.h"
#include "exec/orc/hdfs-orc-scanner.h"
#include "exec/paimon/paimon-mor-scan-node.h"
#include "exec/parquet/hdfs-parquet-scanner.h"
#include "gen-cpp/PaimonObjects_generated.h"
#include "runtime/descriptors.h"
#include "runtime/exec-env.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/mem-pool.h"
#include "runtime/raw-value.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"
#include "util/hdfs-util.h"

#include "common/names.h"

using org::apache::impala::fb::FbPaimonDeletionVector;
using org::apache::impala::fb::FbPaimonMergeFile;
using namespace impala::io;

namespace impala {

namespace {

struct PaimonDvBuffer {
  int64_t deletion_file_length = 0;
  PaimonDeletionBitmap* bitmap = nullptr;
};

struct PaimonDvDeserializer {
  static Status Deserialize(const uint8_t* data, int64_t len, PaimonDvBuffer* out) {
    DCHECK(out != nullptr && out->bitmap != nullptr);
    return LoadPaimonDeletionVector(
        data, len, out->deletion_file_length, out->bitmap);
  }
};

using PaimonDvReader = BlobReader<PaimonDvBuffer, PaimonDvDeserializer>;

string ToLower(string s) {
  for (char& c : s) c = static_cast<char>(::tolower(c));
  return s;
}

string SlotToString(Tuple* tuple, const SlotDescriptor* slot) {
  if (tuple->IsNull(slot->null_indicator_offset())) return "";
  void* value = tuple->GetSlot(slot->tuple_offset());
  stringstream ss;
  RawValue::PrintValue(value, slot->type(), /* scale */ -1, &ss);
  return ss.str();
}

} // namespace

PaimonColumnarRunReader::PaimonColumnarRunReader(HdfsScanNodeBase* host,
    RuntimeState* state, const FbPaimonMergeFile* file,
    const vector<SlotDescriptor*>& key_slots, const SlotDescriptor* sequence_slot,
    const SlotDescriptor* value_kind_slot, const SlotDescriptor* file_pos_slot)
  : host_(host),
    state_(state),
    file_(file),
    meta_(RunMetadataFromFb(file)),
    key_slots_(key_slots),
    sequence_slot_(sequence_slot),
    value_kind_slot_(value_kind_slot),
    file_pos_slot_(file_pos_slot) {}

THdfsFileFormat::type PaimonColumnarRunReader::FileFormat() const {
  string format = ToLower(meta_.file_format.empty() ? "parquet" : meta_.file_format);
  if (format == "orc") return THdfsFileFormat::ORC;
  return THdfsFileFormat::PARQUET;
}

Status PaimonColumnarRunReader::Open(RuntimeState* state) {
  DCHECK(!opened_);
  state_ = state;
  if (file_ == nullptr) return Status("Paimon columnar run missing merge file metadata");
  string format = ToLower(meta_.file_format.empty() ? "parquet" : meta_.file_format);
  if (format != "parquet" && format != "orc") {
    return Status(Substitute(
        "Paimon NATIVE_MOR run reader only supports parquet/orc, got '$0'", format));
  }
  if (meta_.path.empty()) return Status("Paimon columnar run missing path");
  RETURN_IF_ERROR(LoadDeletionVector(state));
  RETURN_IF_ERROR(OpenScanner(state));
  opened_ = true;
  return Status::OK();
}

Status PaimonColumnarRunReader::LoadDeletionVector(RuntimeState* state) {
  if (file_->deletion_vector() == nullptr) return Status::OK();
  const FbPaimonDeletionVector* dv = file_->deletion_vector();
  if (dv->path() == nullptr || dv->path()->size() == 0) {
    return Status(Substitute(
        "Paimon deletion vector for '$0' is missing a path", meta_.path));
  }
  reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
  HdfsFsCache::HdfsFsMap fs_cache;
  PaimonDvReader reader;
  deletion_bitmap_ = make_unique<PaimonDeletionBitmap>();
  const string dv_path = dv->path()->str();
  hdfsFS fs = nullptr;
  RETURN_IF_ERROR(HdfsFsCache::instance()->GetConnection(
      dv_path, &fs, &fs_cache, nullptr, state->query_state()));
  int64_t file_size = 0;
  RETURN_IF_ERROR(GetFileSize(fs, dv_path.c_str(), &file_size));
  if (dv->offset() >= file_size) {
    return Status(Substitute(
        "Paimon deletion vector '$0' offset $1 past EOF $2", dv_path, dv->offset(),
        file_size));
  }
  int64_t available = file_size - dv->offset();
  int64_t wanted = dv->length();
  if (dv->length() <= numeric_limits<int64_t>::max() - 8) wanted = dv->length() + 8;
  int64_t read_len = min(available, wanted);
  PaimonDvBuffer decoded;
  decoded.deletion_file_length = dv->length();
  decoded.bitmap = deletion_bitmap_.get();
  ObjectPool pool;
  return reader.Load(reader_context_.get(), host_->mem_tracker(), &pool, dv_path,
      dv->offset(), read_len, &decoded, state->query_state());
}

Status PaimonColumnarRunReader::OpenScanner(RuntimeState* state) {
  auto* mor_host = dynamic_cast<PaimonMorScanNode*>(host_);
  if (mor_host == nullptr) {
    return Status("Paimon columnar run reader requires PaimonMorScanNode host");
  }
  const HdfsTableDescriptor* table = host_->hdfs_table();
  if (table == nullptr || !table->IsPaimonHdfsTable()) {
    return Status(
        "Paimon NATIVE_MOR columnar runs require a synthetic HdfsTableDescriptor "
        "(enableNativeHdfsDescriptor)");
  }
  HdfsPartitionDescriptor* partition = nullptr;
  const auto& partitions = table->partition_descriptors();
  if (partitions.empty()) {
    return Status("Paimon MOR table has no partitions for columnar run reading");
  }
  partition = partitions.begin()->second;
  int64_t partition_id = partition->id();

  int64_t file_len = meta_.file_size > 0 ? meta_.file_size :
      (meta_.length > 0 ? meta_.length : 0);
  if (file_len <= 0) {
    return Status(Substitute("Paimon columnar run '$0' missing file size", meta_.path));
  }

  THdfsFileFormat::type format = FileFormat();
  HdfsFileDesc* desc = nullptr;
  RETURN_IF_ERROR(
      mor_host->RegisterRunFile(partition_id, meta_.path, file_len, format, &desc));
  DCHECK(desc != nullptr);
  if (desc->file_length <= 0) desc->file_length = file_len;
  desc->file_format = format;

  // Full-file original split so the columnar scanner walks row groups / stripes
  // in order. First file of a merge unit may already have a scheduling split from
  // ProcessScanRanges; only add one when splits are empty.
  if (desc->splits.empty()) {
    ScanRangeMetadata* split_md = state->obj_pool()->Add(
        new ScanRangeMetadata(partition_id, nullptr));
    ScanRange* original_split = host_->AllocateScanRange(desc->GetFileInfo(),
        desc->file_length, /* offset */ 0, {}, split_md, /* disk_id */ 0,
        /* expected_local */ false, BufferOpts::Uncached());
    desc->splits.push_back(original_split);
  }

  // Issue footer range onto the MOR host queue (order-preserving; not ProcessSplit).
  vector<HdfsFileDesc*> files = {desc};
  if (format == THdfsFileFormat::ORC) {
    RETURN_IF_ERROR(HdfsOrcScanner::IssueInitialRanges(host_, files));
  } else {
    RETURN_IF_ERROR(HdfsParquetScanner::IssueInitialRanges(host_, files));
  }

  int64_t reservation = mor_host->BufferPoolClientForRun()->GetReservation();
  ScanRange* footer_range = nullptr;
  // Empty runtime filters: value/runtime filters are unsafe on overlapping runs.
  static const vector<FilterContext> kNoFilters;
  RETURN_IF_ERROR(mor_host->StartNextScanRangeForRun(
      kNoFilters, &reservation, &footer_range));
  if (footer_range == nullptr) {
    return Status(Substitute(
        "Paimon columnar run '$0' missing footer scan range after IssueInitialRanges",
        meta_.path));
  }
  scan_range_ = footer_range;

  scanner_ctx_.reset(new ScannerContext(state, host_, mor_host->BufferPoolClientForRun(),
      reservation, partition, kNoFilters, host_->expr_results_pool()));
  scanner_ctx_->AddStream(scan_range_, reservation);
  RETURN_IF_ERROR(mor_host->OpenColumnarScanner(scanner_ctx_.get(), &scanner_));
  row_batch_.reset(new RowBatch(
      host_->row_desc(), state->batch_size(), host_->mem_tracker()));
  varlen_pool_.reset(new MemPool(host_->mem_tracker()));
  next_file_pos_ = 0;
  return Status::OK();
}

Status PaimonColumnarRunReader::ConvertBatch(
    RowBatch* row_batch, PaimonKeyValueBatch* out) {
  const TupleDescriptor* tuple_desc = host_->tuple_desc();
  const int tuple_size = tuple_desc->byte_size();
  for (int i = 0; i < row_batch->num_rows(); ++i) {
    TupleRow* row = row_batch->GetRow(i);
    Tuple* tuple = row->GetTuple(0);
    int64_t file_pos = next_file_pos_++;
    if (file_pos_slot_ != nullptr
        && !tuple->IsNull(file_pos_slot_->null_indicator_offset())) {
      file_pos = *tuple->GetBigIntSlot(file_pos_slot_->tuple_offset());
    }
    // DV-before-merge: skip physically deleted positions.
    if (deletion_bitmap_ != nullptr && !deletion_bitmap_->IsEmpty()
        && deletion_bitmap_->Contains(file_pos)) {
      continue;
    }
    PaimonKeyValue kv;
    kv.file_position = file_pos;
    stringstream key_ss;
    for (size_t k = 0; k < key_slots_.size(); ++k) {
      if (k > 0) key_ss << '\0';
      key_ss << SlotToString(tuple, key_slots_[k]);
    }
    kv.key = key_ss.str();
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
    // Deep-copy fixed + varlen into the run-reader pool, then borrow that Tuple
    // (avoid a second memcpy into KeyValue::tuple_data). Borrow stays valid
    // until Close()/FreeAll on varlen_pool_.
    DCHECK(varlen_pool_ != nullptr);
    Tuple* copy = tuple->DeepCopy(*tuple_desc, varlen_pool_.get());
    kv.SetBorrowedTuple(copy, tuple_size);
    out->rows.push_back(std::move(kv));
  }
  return Status::OK();
}

Status PaimonColumnarRunReader::Next(PaimonKeyValueBatch* batch, bool* eos) {
  DCHECK(opened_ && !closed_);
  DCHECK(batch != nullptr && eos != nullptr);
  batch->Clear();
  *eos = false;
  if (scanner_ == nullptr || scanner_->eos()) {
    *eos = true;
    return Status::OK();
  }
  // Skip empty batches until we get rows or scanner eos (DV may drop a whole batch).
  while (!scanner_->eos()) {
    row_batch_->Reset();
    RETURN_IF_ERROR(scanner_->GetNext(row_batch_.get()));
    RETURN_IF_ERROR(ConvertBatch(row_batch_.get(), batch));
    if (!batch->rows.empty()) return Status::OK();
  }
  *eos = true;
  return Status::OK();
}

void PaimonColumnarRunReader::Close(RuntimeState* state) {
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
  if (reader_context_ != nullptr) {
    ExecEnv::GetInstance()->disk_io_mgr()->UnregisterContext(reader_context_.get());
    reader_context_.reset();
  }
}

} // namespace impala
