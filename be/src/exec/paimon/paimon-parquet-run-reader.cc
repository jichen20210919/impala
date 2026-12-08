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
#include <limits>

#include <gutil/strings/substitute.h>

#include "exec/blob-reader.h"
#include "exec/filter-context.h"
#include "exec/hdfs-scan-node-base.h"
#include "exec/orc/hdfs-orc-scanner.h"
#include "exec/parquet/hdfs-parquet-scanner.h"
#include "common/object-pool.h"
#include "runtime/descriptors.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/mem-pool.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"
#include "util/hdfs-util.h"

#include "common/names.h"

using org::apache::impala::fb::FbPaimonDeletionVector;
using org::apache::impala::fb::FbPaimonMergeFile;
using namespace impala::io;

namespace impala {

namespace {

string ToLower(string s) {
  for (char& c : s) c = static_cast<char>(::tolower(static_cast<unsigned char>(c)));
  return s;
}

struct PaimonDvBuffer {
  int64_t deletion_file_length = 0;
  PaimonDeletionBitmap* bitmap = nullptr;
  MemTracker* tracker = nullptr;
};

struct PaimonDvDeserializer {
  static Status Deserialize(const uint8_t* data, int64_t len, PaimonDvBuffer* out) {
    DCHECK(out != nullptr);
    DCHECK(out->bitmap != nullptr);
    return LoadPaimonDeletionVector(
        data, len, out->deletion_file_length, out->bitmap, out->tracker);
  }
};

using PaimonDvReader = BlobReader<PaimonDvBuffer, PaimonDvDeserializer>;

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

THdfsFileFormat::type PaimonParquetRunReader::FileFormat() const {
  string format = ToLower(meta_.file_format.empty() ? "parquet" : meta_.file_format);
  if (format == "orc") return THdfsFileFormat::ORC;
  return THdfsFileFormat::PARQUET;
}

Status PaimonParquetRunReader::Open(RuntimeState* state) {
  DCHECK(!opened_);
  DCHECK(!closed_);
  state_ = state;
  if (file_ == nullptr) {
    return Status("Paimon ordered run missing merge file metadata");
  }
  string format = ToLower(meta_.file_format.empty() ? "parquet" : meta_.file_format);
  if (format != "parquet" && format != "orc") {
    return Status(Substitute(
        "Paimon NATIVE_HDFS ordered runs only support parquet and orc, got '$0'",
        format));
  }
  if (meta_.path.empty()) return Status("Paimon ordered run missing path");
  if (host_ == nullptr) return Status("Paimon ordered run missing scan host");
  RETURN_IF_ERROR(LoadDeletionVector(state));
  RETURN_IF_ERROR(OpenScanner(state));
  opened_ = true;
  return Status::OK();
}

Status PaimonParquetRunReader::LoadDeletionVector(RuntimeState* state) {
  if (file_ == nullptr || file_->deletion_vector() == nullptr) return Status::OK();
  const FbPaimonDeletionVector* dv = file_->deletion_vector();
  if (dv->path() == nullptr || dv->path()->size() == 0) {
    return Status(Substitute(
        "Paimon deletion vector for '$0' is missing a path", meta_.path));
  }
  HdfsScanNodeBase* scan_node = host_->scan_node();
  if (scan_node == nullptr) return Status("Paimon ordered run missing scan node");
  io::RequestContext* ctx = scan_node->reader_context();
  if (ctx == nullptr) {
    return Status(Substitute(
        "Paimon deletion vector for '$0' has no IO context", meta_.path));
  }
  const string dv_path = dv->path()->str();
  hdfsFS fs = nullptr;
  HdfsFsCache::HdfsFsMap fs_cache;
  RETURN_IF_ERROR(HdfsFsCache::instance()->GetConnection(
      dv_path, &fs, &fs_cache, nullptr, state->query_state()));
  int64_t file_size = 0;
  RETURN_IF_ERROR(GetFileSize(fs, dv_path.c_str(), &file_size));
  if (dv->offset() < 0 || dv->offset() >= file_size) {
    return Status(Substitute(
        "Paimon deletion vector '$0' offset $1 is past end of file $2", dv_path,
        dv->offset(), file_size));
  }
  int64_t available = file_size - dv->offset();
  int64_t wanted = dv->length();
  if (dv->length() <= numeric_limits<int64_t>::max() - 8) wanted = dv->length() + 8;
  int64_t read_len = min(available, wanted);
  deletion_bitmap_ = make_unique<PaimonDeletionBitmap>();
  PaimonDvBuffer decoded;
  decoded.deletion_file_length = dv->length();
  decoded.bitmap = deletion_bitmap_.get();
  decoded.tracker = scan_node->mem_tracker();
  ObjectPool pool;
  PaimonDvReader reader;
  RETURN_IF_ERROR(reader.Load(ctx, scan_node->mem_tracker(), &pool, dv_path,
      dv->offset(), read_len, &decoded, state->query_state()));
  if (!deletion_bitmap_->IsLoaded()) {
    return Status(Substitute(
        "Paimon deletion vector for '$0' did not load", meta_.path));
  }
  if (dv->cardinality() > 0
      && deletion_bitmap_->Cardinality() != dv->cardinality()) {
    return Status(Substitute(
        "Paimon deletion vector for '$0' cardinality $1 does not match bitmap $2",
        meta_.path, dv->cardinality(), deletion_bitmap_->Cardinality()));
  }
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

  THdfsFileFormat::type format = FileFormat();
  HdfsFileDesc* desc = nullptr;
  RETURN_IF_ERROR(host_->RegisterRunFile(
      partition_id, meta_.path, file_len, format, &desc));
  DCHECK(desc != nullptr);
  if (desc->file_length <= 0) desc->file_length = file_len;
  desc->file_format = format;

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
  // No value conjuncts and no runtime filters. ORC SearchArgument stays empty
  // so a predicate cannot drop a newer version inside an overlapping run.
  if (format == THdfsFileFormat::ORC) {
    RETURN_IF_ERROR(HdfsOrcScanner::IssueInitialRanges(scan_node, files));
  } else {
    RETURN_IF_ERROR(HdfsParquetScanner::IssueInitialRanges(scan_node, files));
  }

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
    // Physical position is assigned before the bitmap probe, including rows
    // the scanner would have returned. Deleted versions never enter the merge.
    if (deletion_bitmap_ != nullptr && deletion_bitmap_->IsLoaded()
        && !deletion_bitmap_->IsEmpty() && deletion_bitmap_->Contains(file_pos)) {
      host_->AddDvRowsSkipped(1);
      continue;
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
