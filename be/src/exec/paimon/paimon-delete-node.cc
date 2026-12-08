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

#include "exec/paimon/paimon-delete-node.h"

#include <cstring>
#include <limits>

#include <boost/filesystem.hpp>
#include <gutil/strings/substitute.h>

#include "common/logging.h"
#include "exec/blob-reader.h"
#include "exec/exec-node-util.h"
#include "gen-cpp/PlanNodes_types.h"
#include "gen-cpp/control_service.pb.h"
#include "runtime/descriptors.h"
#include "runtime/exec-env.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/io/disk-io-mgr.h"
#include "runtime/mem-pool.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"
#include "util/flat_buffer.h"
#include "util/hdfs-util.h"
#include "util/runtime-profile-counters.h"

#include "common/names.h"

namespace impala {

namespace filesystem = boost::filesystem;

namespace {

/// BlobReader output. `deletion_file_length` is DeletionFile.length(), which
/// is not always the number of bytes read.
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

/// Reads the on-disk frame and decodes it. Bitmap32's span is
/// DeletionFile.length() + 8. Bitmap64's span is `length`. The file-size cap
/// keeps a Bitmap64 vector at EOF from reading past the file. A decode error
/// leaves `out` unloaded.
Status ReadPaimonDeletionVector(io::RequestContext* ctx, MemTracker* tracker,
    ObjectPool* pool, QueryState* qs, HdfsFsCache::HdfsFsMap* fs_cache,
    PaimonDvReader* reader, const string& path, int64_t offset, int64_t length,
    PaimonDeletionBitmap* out) {
  if (offset < 0 || length <= 0) {
    return Status(Substitute(
        "Invalid Paimon deletion vector '$0' offset $1 length $2", path, offset,
        length));
  }
  hdfsFS fs = nullptr;
  RETURN_IF_ERROR(HdfsFsCache::instance()->GetConnection(
      path, &fs, fs_cache, nullptr, qs));
  int64_t file_size = 0;
  RETURN_IF_ERROR(GetFileSize(fs, path.c_str(), &file_size));
  if (offset >= file_size) {
    return Status(Substitute(
        "Paimon deletion vector '$0' offset $1 is past end of file $2", path, offset,
        file_size));
  }
  int64_t available = file_size - offset;
  int64_t wanted = length;
  if (length <= std::numeric_limits<int64_t>::max() - 8) wanted = length + 8;
  int64_t read_len = std::min(available, wanted);
  PaimonDvBuffer decoded;
  decoded.deletion_file_length = length;
  decoded.bitmap = out;
  decoded.tracker = tracker;
  return reader->Load(ctx, tracker, pool, path, offset, read_len, &decoded, qs);
}

/// Same path HdfsScanNodeBase stores on HdfsFileDesc, which is what
/// INPUT__FILE__NAME materializes.
string DataFilePath(const HdfsFileSplitPB& split,
    const HdfsTableDescriptor* hdfs_table,
    const HdfsPartitionDescriptor* partition_desc) {
  filesystem::path file_path;
  if (hdfs_table->IsPaimonHdfsTable() && split.has_absolute_path()
      && !split.absolute_path().empty()
      && (split.relative_path().empty()
          || split.relative_path() == split.absolute_path())) {
    file_path.append(split.absolute_path(), filesystem::path::codecvt());
  } else {
    DCHECK(partition_desc != nullptr);
    file_path.append(partition_desc->location(), filesystem::path::codecvt())
        .append(split.relative_path(), filesystem::path::codecvt());
  }
  return file_path.native();
}

} // namespace

Status PaimonDeletePlanNode::Init(const TPlanNode& tnode, FragmentState* state) {
  RETURN_IF_ERROR(PlanNode::Init(tnode, state));
  DCHECK(tnode.__isset.paimon_delete_node);
  clear_file_path_slot_ = tnode.paimon_delete_node.clear_file_path_slot;
  return Status::OK();
}

Status PaimonDeletePlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonDeleteNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

PaimonDeleteNode::PaimonDeleteNode(
    ObjectPool* pool, const PaimonDeletePlanNode& pnode, const DescriptorTbl& descs)
  : ExecNode(pool, pnode, descs) {}

PaimonDeleteNode::~PaimonDeleteNode() = default;

Status PaimonDeleteNode::Prepare(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  RETURN_IF_ERROR(ExecNode::Prepare(state));
  clear_file_path_slot_ =
      static_cast<const PaimonDeletePlanNode&>(plan_node_).clear_file_path_slot_;

  DCHECK_EQ(1, plan_node_.children_.size());
  const vector<TupleDescriptor*>& tuple_descs = row_desc()->tuple_descriptors();
  bool found_path = false;
  bool found_pos = false;
  int pos_tuple_idx = -1;
  for (int i = 0; i < static_cast<int>(tuple_descs.size()); ++i) {
    for (SlotDescriptor* slot : tuple_descs[i]->slots()) {
      if (slot->virtual_column_type() == TVirtualColumnType::INPUT_FILE_NAME) {
        file_path_offset_ = slot->tuple_offset();
        file_path_null_indicator_offset_ = slot->null_indicator_offset();
        tuple_idx_ = i;
        found_path = true;
      } else if (slot->virtual_column_type() == TVirtualColumnType::FILE_POSITION) {
        pos_offset_ = slot->tuple_offset();
        pos_null_indicator_offset_ = slot->null_indicator_offset();
        pos_tuple_idx = i;
        found_pos = true;
      }
    }
  }
  if (!found_path || !found_pos || tuple_idx_ != pos_tuple_idx) {
    return Status("Paimon delete node requires INPUT__FILE__NAME and "
        "FILE__POSITION on the same child tuple");
  }

  dv_load_timer_ = ADD_TIMER(runtime_profile_, "DeletionVectorLoadTime");
  deletion_vectors_loaded_counter_ =
      ADD_COUNTER(runtime_profile_, "DeletionVectorsLoaded", TUnit::UNIT);
  rows_deleted_counter_ =
      ADD_COUNTER(runtime_profile_, "RowsDeleted", TUnit::UNIT);
  data_cache_hit_count_ =
      ADD_COUNTER(runtime_profile_, "DataCacheHitCount", TUnit::UNIT);
  data_cache_partial_hit_count_ =
      ADD_COUNTER(runtime_profile_, "DataCachePartialHitCount", TUnit::UNIT);
  data_cache_miss_count_ =
      ADD_COUNTER(runtime_profile_, "DataCacheMissCount", TUnit::UNIT);
  data_cache_hit_bytes_ =
      ADD_COUNTER(runtime_profile_, "DataCacheHitBytes", TUnit::BYTES);
  data_cache_miss_bytes_ =
      ADD_COUNTER(runtime_profile_, "DataCacheMissBytes", TUnit::BYTES);
  return Status::OK();
}

Status PaimonDeleteNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(ExecNode::Open(state));
  if (reader_context_ == nullptr) {
    reader_context_ = ExecEnv::GetInstance()->disk_io_mgr()->RegisterContext();
    reader_context_->set_data_cache_hit_counter(data_cache_hit_count_);
    reader_context_->set_data_cache_partial_hit_counter(data_cache_partial_hit_count_);
    reader_context_->set_data_cache_miss_counter(data_cache_miss_count_);
    reader_context_->set_data_cache_hit_bytes_counter(data_cache_hit_bytes_);
    reader_context_->set_data_cache_miss_bytes_counter(data_cache_miss_bytes_);
  }
  if (!deletion_vectors_loaded_) {
    RETURN_IF_ERROR(LoadDeletionVectors(state));
    deletion_vectors_loaded_ = true;
  }
  RETURN_IF_ERROR(child(0)->Open(state));
  child_row_batch_.reset(
      new RowBatch(child(0)->row_desc(), state->batch_size(), mem_tracker()));
  child_row_idx_ = 0;
  child_eos_ = false;
  return Status::OK();
}

Status PaimonDeleteNode::LoadDeletionVectors(RuntimeState* state) {
  SCOPED_TIMER(dv_load_timer_);
  DCHECK_EQ(1, plan_node_.children_.size());
  PlanNode* scan = PlanNode::LookPastTupleCache(plan_node_.children_[0]);
  if (scan->tnode_->node_type != TPlanNodeType::HDFS_SCAN_NODE) {
    return Status(Substitute(
        "Paimon delete node $0 expected an HDFS scan child, found node $1",
        id_, scan->tnode_->node_id));
  }
  DCHECK(scan->tnode_->__isset.hdfs_scan_node);
  const int scan_node_id = scan->tnode_->node_id;
  const auto tuple_id = scan->tnode_->hdfs_scan_node.tuple_id;
  const TupleDescriptor* tuple_desc = state->desc_tbl().GetTupleDescriptor(tuple_id);
  DCHECK(tuple_desc != nullptr);
  DCHECK(tuple_desc->table_desc() != nullptr);
  const auto* hdfs_table =
      static_cast<const HdfsTableDescriptor*>(tuple_desc->table_desc());

  // Ranges assigned to this fragment instance. The child scan only produces
  // rows for these files.
  const auto& scan_ranges = state->instance_ctx_pb().per_node_scan_ranges();
  auto range_it = scan_ranges.find(scan_node_id);
  if (range_it == scan_ranges.end()) return Status::OK();

  HdfsFsCache::HdfsFsMap fs_cache;
  PaimonDvReader reader;
  for (const ScanRangeParamsPB& params : range_it->second.scan_ranges()) {
    if (!params.scan_range().has_file_metadata()
        || params.scan_range().file_metadata().empty()) {
      continue;
    }
    using FbMeta = org::apache::impala::fb::FbSplitFileMetadata;
    const FbMeta* file_metadata = flatbuffers::GetRoot<FbMeta>(
        params.scan_range().file_metadata().data());
    if (file_metadata == nullptr || file_metadata->paimon_metadata() == nullptr
        || file_metadata->paimon_metadata()->deletion_vector() == nullptr) {
      // No deletion vector for this file: pass every row through.
      continue;
    }
    const auto* dv = file_metadata->paimon_metadata()->deletion_vector();
    DCHECK(params.scan_range().has_hdfs_file_split());
    const HdfsFileSplitPB& split = params.scan_range().hdfs_file_split();
    const HdfsPartitionDescriptor* partition_desc = nullptr;
    if (!split.relative_path().empty()) {
      partition_desc = hdfs_table->GetPartition(split.partition_id());
      if (partition_desc == nullptr) {
        return Status(Substitute(
            "Paimon delete node $0 missing partition $1", id_, split.partition_id()));
      }
    }
    const string data_path = DataFilePath(split, hdfs_table, partition_desc);
    if (data_path.empty()) {
      return Status(Substitute(
          "Paimon delete node $0 scan range is missing a data file path", id_));
    }
    StringValue probe(const_cast<char*>(data_path.data()),
        static_cast<int>(data_path.size()));
    if (deleted_rows_.find(probe) != deleted_rows_.end()) continue;

    if (dv->path() == nullptr || dv->path()->size() == 0) {
      return Status(Substitute(
          "Paimon deletion vector for '$0' is missing a path", data_path));
    }
    const string dv_path = dv->path()->str();
    VLOG(2) << "Loading Paimon deletion vector for " << data_path << " from "
            << dv_path << " offset " << dv->offset() << " length " << dv->length()
            << " cardinality " << dv->cardinality();
    auto bitmap = std::make_unique<PaimonDeletionBitmap>();
    RETURN_IF_ERROR(ReadPaimonDeletionVector(reader_context_.get(), mem_tracker(),
        &obj_pool_, state->query_state(), &fs_cache, &reader, dv_path, dv->offset(),
        dv->length(), bitmap.get()));
    // Cardinality 0 on the flatbuffer means the writer omitted it.
    if (dv->cardinality() > 0 && bitmap->Cardinality() != dv->cardinality()) {
      return Status(Substitute(
          "Paimon deletion vector for '$0' cardinality $1 does not match bitmap $2",
          data_path, dv->cardinality(), bitmap->Cardinality()));
    }

    const int len = static_cast<int>(data_path.size());
    char* copy = reinterpret_cast<char*>(expr_perm_pool()->Allocate(len));
    if (copy == nullptr) return Status("Failed to allocate memory.");
    memcpy(copy, data_path.data(), len);
    deleted_rows_.emplace(StringValue(copy, len), std::move(bitmap));
    COUNTER_ADD(deletion_vectors_loaded_counter_, 1);
  }
  return Status::OK();
}

Status PaimonDeleteNode::GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  DCHECK(child_row_batch_ != nullptr);
  DCHECK(!row_batch->AtCapacity());
  if (ReachedLimit()) {
    *eos = true;
    return Status::OK();
  }

  *eos = false;
  const int num_rows_before = row_batch->num_rows();
  do {
    RETURN_IF_CANCELLED(state);
    RETURN_IF_ERROR(QueryMaintenance(state));
    const bool child_batch_done = child_row_batch_->num_rows() == 0
        || child_row_idx_ == child_row_batch_->num_rows();
    if (child_batch_done) {
      if (child_row_batch_->num_rows() > 0) {
        child_row_batch_->TransferResourceOwnership(row_batch);
      }
      child_row_idx_ = 0;
      child_row_batch_->Reset();
      if (row_batch->AtCapacity()) break;
      if (child_eos_) {
        *eos = true;
        break;
      }
      RETURN_IF_ERROR(child(0)->GetNext(state, child_row_batch_.get(), &child_eos_));
      if (child_row_batch_->num_rows() == 0) continue;
    }

    const int added = FilterChildBatch(row_batch);
    row_batch->CommitRows(added);
    if (limit_ != -1) {
      const int64_t produced = row_batch->num_rows() - num_rows_before;
      const int64_t room = limit_ - rows_returned();
      if (produced >= room) {
        if (produced > room) {
          row_batch->set_num_rows(num_rows_before + static_cast<int>(room));
        }
        *eos = true;
        child_row_batch_->TransferResourceOwnership(row_batch);
        break;
      }
    }
  } while (!*eos && !row_batch->AtCapacity());

  const int produced = row_batch->num_rows() - num_rows_before;
  // Output rows share the child tuples. Null the path only after filtering so
  // later rows in the child batch can still be probed.
  if (clear_file_path_slot_) {
    for (int i = num_rows_before; i < num_rows_before + produced; ++i) {
      Tuple* tuple = row_batch->GetRow(i)->GetTuple(tuple_idx_);
      if (tuple != nullptr) tuple->SetNull(file_path_null_indicator_offset_);
    }
  }
  IncrementNumRowsReturned(produced);
  COUNTER_SET(rows_returned_counter_, rows_returned());
  return Status::OK();
}

int PaimonDeleteNode::FilterChildBatch(RowBatch* out) {
  DCHECK(!out->AtCapacity());
  const int max_rows = out->capacity() - out->num_rows();
  if (max_rows == 0) return 0;
  RowBatch::Iterator in(child_row_batch_.get(), child_row_idx_);
  int dst = out->AddRow();
  int added = 0;
  while (!in.AtEnd() && added < max_rows) {
    const int src = in.RowNum();
    const StringValue* path = PathOf(in.Get());
    const PaimonDeletionBitmap* bitmap = nullptr;
    if (path != nullptr) {
      auto it = deleted_rows_.find(*path);
      if (it != deleted_rows_.end() && it->second != nullptr
          && !it->second->IsEmpty()) {
        bitmap = it->second.get();
      }
    }
    const int copied = CountRowsToCopy(bitmap, path, max_rows - added, &in);
    const int consumed = in.RowNum() - src;
    if (consumed > copied) COUNTER_ADD(rows_deleted_counter_, consumed - copied);
    if (copied == 0) continue;
    out->CopyRows(child_row_batch_.get(), copied, src, dst + added);
    added += copied;
  }
  child_row_idx_ = in.RowNum();
  return added;
}

int PaimonDeleteNode::CountRowsToCopy(const PaimonDeletionBitmap* bitmap,
    const StringValue* path, int remaining_capacity, RowBatch::Iterator* it) {
  DCHECK(!it->AtEnd());
  const int max_rows = std::min(it->RemainingRows(), remaining_capacity);
  DCHECK_GT(max_rows, 0);
  if (bitmap == nullptr) {
    int rows = 0;
    while (rows < max_rows && SamePath(path, PathOf(it->Get()))) {
      it->Next();
      ++rows;
    }
    return rows;
  }

  // Advance past the current row before deciding, matching
  // IcebergDeleteNode::CountRowsToCopy. A deleted row is consumed and not
  // counted. A file change is not consumed.
  int64_t pos = PosOf(it->Get());
  it->Next();
  int64_t next_deleted = bitmap->EqualOrLarger(pos);
  int rows = 0;
  while (pos < next_deleted) {
    ++rows;
    if (rows == max_rows) break;
    if (it->AtEnd() || !SamePath(path, PathOf(it->Get()))) break;
    pos = PosOf(it->Get());
    it->Next();
    if (pos > next_deleted) next_deleted = bitmap->EqualOrLarger(pos);
  }
  return rows;
}

const StringValue* PaimonDeleteNode::PathOf(TupleRow* row) const {
  Tuple* tuple = row->GetTuple(tuple_idx_);
  if (tuple == nullptr || tuple->IsNull(file_path_null_indicator_offset_)) {
    return nullptr;
  }
  return tuple->GetStringSlot(file_path_offset_);
}

int64_t PaimonDeleteNode::PosOf(TupleRow* row) const {
  Tuple* tuple = row->GetTuple(tuple_idx_);
  DCHECK(tuple != nullptr);
  DCHECK(!tuple->IsNull(pos_null_indicator_offset_));
  return *tuple->GetBigIntSlot(pos_offset_);
}

bool PaimonDeleteNode::SamePath(const StringValue* a, const StringValue* b) const {
  if (a == nullptr || b == nullptr) return a == b;
  return *a == *b;
}

Status PaimonDeleteNode::Reset(RuntimeState* state, RowBatch* row_batch) {
  child_row_idx_ = 0;
  child_eos_ = false;
  if (child_row_batch_ != nullptr) {
    child_row_batch_->TransferResourceOwnership(row_batch);
    child_row_batch_->Reset();
  }
  return ExecNode::Reset(state, row_batch);
}

void PaimonDeleteNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  if (reader_context_ != nullptr) {
    ExecEnv::GetInstance()->disk_io_mgr()->UnregisterContext(reader_context_.get());
    reader_context_.reset();
  }
  obj_pool_.Clear();
  deleted_rows_.clear();
  child_row_batch_.reset();
  ExecNode::Close(state);
}

} // namespace impala
