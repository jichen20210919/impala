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

#include "exec/paimon/paimon-mor-scan-node.h"

#include <cctype>
#include <unordered_map>
#include <unordered_set>

#include <gutil/strings/substitute.h>

#include "common/logging.h"
#include "exec/exec-node-util.h"
#include "exec/exec-node.inline.h"
#include "exec/paimon/paimon-aggregation-merge-function.h"
#include "exec/paimon/paimon-columnar-run-reader.h"
#include "exec/paimon/paimon-concatenating-run-reader.h"
#include "exec/paimon/paimon-dedup-merge-function.h"
#include "exec/paimon/paimon-first-row-merge-function.h"
#include "exec/paimon/paimon-native-util.h"
#include "exec/paimon/paimon-partial-update-merge-function.h"
#include "gen-cpp/PlanNodes_types.h"
#include "gen-cpp/control_service.pb.h"
#include "runtime/descriptors.h"
#include "runtime/exec-env.h"
#include "runtime/fragment-state.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/mem-pool.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"
#include "util/runtime-profile-counters.h"
#include "util/scope-exit-trigger.h"

#include "common/names.h"

using org::apache::impala::fb::FbPaimonMergeFile;
using org::apache::impala::fb::FbPaimonMergeSplit;

namespace impala {

namespace {

string ToLower(const string& s) {
  string out = s;
  for (char& c : out) c = static_cast<char>(::tolower(c));
  return out;
}

Status ValidateMergeSplit(const FbPaimonMergeSplit* split, int index) {
  if (split == nullptr) {
    return Status(Substitute("Paimon MOR merge_splits[$0] is null", index));
  }
  if (split->merge_engine() == nullptr || split->merge_engine()->size() == 0) {
    return Status(Substitute(
        "Paimon MOR merge_splits[$0] missing merge_engine", index));
  }
  string engine = ToLower(split->merge_engine()->str());
  if (engine != "deduplicate" && engine != "aggregation"
      && engine != "partial-update" && engine != "first-row") {
    return Status(Substitute(
        "Paimon NATIVE_MOR only supports merge engines 'deduplicate', "
        "'aggregation', 'partial-update', and 'first-row', got '$0'",
        split->merge_engine()->str()));
  }
  if (split->files() == nullptr) return Status::OK();
  for (flatbuffers::uoffset_t i = 0; i < split->files()->size(); ++i) {
    const FbPaimonMergeFile* file = split->files()->Get(i);
    if (file == nullptr || file->path() == nullptr || file->path()->size() == 0) {
      return Status(Substitute(
          "Paimon MOR merge_splits[$0].files[$1] missing path", index, i));
    }
    string format = file->file_format() == nullptr ? "parquet" :
        ToLower(file->file_format()->str());
    if (format != "parquet" && format != "orc") {
      return Status(Substitute(
          "Paimon NATIVE_MOR only supports parquet/orc files, got '$0'", format));
    }
    // Mixed schema_id is OK: Parquet/ORC scanners project by Paimon field id.
  }
  return Status::OK();
}

} // namespace

Status PaimonMorScanPlanNode::Init(const TPlanNode& tnode, FragmentState* state) {
  if (!tnode.__isset.hdfs_scan_node) {
    return Status("Paimon MOR scan requires hdfs_scan_node thrift fields "
        "(synthetic HdfsTableDescriptor)");
  }
  RETURN_IF_ERROR(HdfsScanPlanNode::Init(tnode, state));
  // Register remaining files from FbPaimonMergeSplit on each range's file_metadata.
  const vector<const PlanFragmentInstanceCtxPB*>& instance_ctx_pbs =
      state->instance_ctx_pbs();
  HdfsFsCache::HdfsFsMap fs_cache;
  for (const PlanFragmentInstanceCtxPB* ctx : instance_ctx_pbs) {
    auto ranges = ctx->per_node_scan_ranges().find(tnode.node_id);
    if (ranges == ctx->per_node_scan_ranges().end()) continue;
    int idx = 0;
    for (const ScanRangeParamsPB& params : ranges->second.scan_ranges()) {
      if (!params.scan_range().has_file_metadata()) {
        return Status(Substitute(
            "Paimon MOR scan range missing FbPaimonMergeSplit file_metadata"));
      }
      const FbPaimonMergeSplit* split = flatbuffers::GetRoot<FbPaimonMergeSplit>(
          params.scan_range().file_metadata().c_str());
      RETURN_IF_ERROR(ValidateMergeSplit(split, idx++));
      if (split->files() == nullptr) continue;
      DCHECK(params.scan_range().has_hdfs_file_split());
      int64_t partition_id = params.scan_range().hdfs_file_split().partition_id();
      for (flatbuffers::uoffset_t i = 0; i < split->files()->size(); ++i) {
        const FbPaimonMergeFile* file = split->files()->Get(i);
        string path = file->path()->str();
        HdfsFileDesc* desc = shared_state_.obj_pool()->Add(new HdfsFileDesc(path));
        desc->file_length = file->file_size() > 0 ? file->file_size() :
            (file->length() > 0 ? file->length() : 0);
        desc->mtime = 1;
        string fmt = file->file_format() == nullptr ? "parquet" :
            ToLower(file->file_format()->str());
        desc->file_format = (fmt == "orc") ? THdfsFileFormat::ORC :
            THdfsFileFormat::PARQUET;
        desc->file_compression = THdfsCompression::NONE;
        RETURN_IF_ERROR(HdfsFsCache::instance()->GetConnection(
            path, &desc->fs, &fs_cache, nullptr, state->query_state()));
        shared_state_.AddFileDesc(partition_id, desc);
      }
    }
  }
  return Status::OK();
}

Status PaimonMorScanPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonMorScanNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

void PaimonMorScanPlanNode::Codegen(FragmentState* state) {
  DCHECK(state->ShouldCodegen());
  // Codegen EvalConjuncts for the post-merge GetNext path only. Do not invoke
  // HdfsScanPlanNode::Codegen — that embeds ScanNode conjuncts into Parquet/ORC
  // ProcessScratchBatch and would filter overlapping versions before merge.
  PlanNode::Codegen(state);
  AddCodegenStatus(
      Status("Paimon MOR skips run-scanner conjunct codegen (post-merge only)"));
}

PaimonMorScanNode::PaimonMorScanNode(ObjectPool* pool,
    const PaimonMorScanPlanNode& pnode, const DescriptorTbl& descs)
  : HdfsScanNodeBase(pool, pnode, pnode.tnode_->hdfs_scan_node, descs) {}

PaimonMorScanNode::~PaimonMorScanNode() = default;

Status PaimonMorScanNode::Prepare(RuntimeState* state) {
  RETURN_IF_ERROR(HdfsScanNodeBase::Prepare(state));
  // HdfsScanNodeBase wires ExecNode conjunct_evals into conjunct_evals_map_ so
  // Parquet/ORC scanners would apply them per-run. Clear the scan-tuple entry so
  // ordered-run readers keep every version; GetNext still uses conjunct_evals().
  auto conjunct_it = conjunct_evals_map_.find(tuple_desc_->id());
  if (conjunct_it != conjunct_evals_map_.end()) conjunct_it->second.clear();
  thrift_dict_filter_conjuncts_map_ = nullptr;

  // Snapshot before Open: empty assignment uses a Prepare-scoped default that
  // does not outlive FragmentInstanceState::Prepare().
  no_merge_units_ =
      scan_range_params_ == nullptr || scan_range_params_->empty();
  merge_splits_counter_ = ADD_COUNTER(runtime_profile(), "MergeSplits", TUnit::UNIT);
  merge_files_counter_ = ADD_COUNTER(runtime_profile(), "MergeFiles", TUnit::UNIT);
  concatenated_section_files_counter_ = ADD_COUNTER(
      runtime_profile(), "MergeConcatenatedSectionFiles", TUnit::UNIT);
  single_run_counter_ =
      ADD_COUNTER(runtime_profile(), "MergeSingleRunFastPath", TUnit::UNIT);
  // Eligible Parquet/ORC runs are already ordered; disk spill stays unused.
  ordering_spill_bytes_counter_ =
      ADD_COUNTER(runtime_profile(), "MergeOrderingSpillBytes", TUnit::BYTES);
  COUNTER_SET(ordering_spill_bytes_counter_, 0);

  for (SlotDescriptor* slot : virtual_column_slots_) {
    if (slot->virtual_column_type() == TVirtualColumnType::INPUT_FILE_NAME) continue;
    if (slot->virtual_column_type() == TVirtualColumnType::FILE_POSITION) {
      file_pos_slot_ = slot;
    }
  }
  // Sequence / value_kind are physical columns on PK Parquet/ORC files (FE forces
  // them into the scan tuple for NATIVE_MOR).
  for (SlotDescriptor* slot : materialized_slots_) {
    const string& col_name = hdfs_table_->GetColumnDesc(slot).name();
    if (strcasecmp(col_name.c_str(), PAIMON_SEQUENCE_NUMBER_FIELD_NAME) == 0) {
      sequence_slot_ = slot;
    } else if (strcasecmp(col_name.c_str(), "_VALUE_KIND") == 0) {
      value_kind_slot_ = slot;
    }
  }
  // Primary keys from FE (table.primaryKeys()). Fall back to all non-system
  // slots only when the thrift list is absent (should not happen for M1).
  unordered_set<string> pk_names;
  const TPlanNode* tnode = plan_node_.tnode_;
  if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node
      && tnode->paimon_mor_scan_node.__isset.primary_key_columns) {
    for (const string& pk : tnode->paimon_mor_scan_node.primary_key_columns) {
      pk_names.insert(ToLower(pk));
    }
  }
  for (SlotDescriptor* slot : materialized_slots_) {
    if (slot == sequence_slot_ || slot == value_kind_slot_) continue;
    const string& col_name = hdfs_table_->GetColumnDesc(slot).name();
    if (!pk_names.empty()) {
      if (pk_names.count(ToLower(col_name)) > 0) key_slots_.push_back(slot);
    } else {
      key_slots_.push_back(slot);
    }
  }
  if (key_slots_.empty()) {
    return Status("Paimon NATIVE_MOR requires at least one primary-key slot");
  }
  if (sequence_slot_ == nullptr || value_kind_slot_ == nullptr) {
    return Status("Paimon NATIVE_MOR requires _SEQUENCE_NUMBER and _VALUE_KIND "
        "slots in the scan tuple");
  }
  if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node
      && tnode->paimon_mor_scan_node.__isset.merge_engine) {
    merge_engine_ = ToLower(tnode->paimon_mor_scan_node.merge_engine);
  }
  merge_varlen_pool_ = make_unique<MemPool>(mem_tracker());
  return Status::OK();
}

Status PaimonMorScanNode::CreateMergeFunction(
    unique_ptr<PaimonMergeFunction>* out) {
  DCHECK(out != nullptr);
  if (merge_engine_ == "deduplicate" || merge_engine_.empty()) {
    *out = make_unique<PaimonDedupMergeFunction>();
    return Status::OK();
  }
  const TPlanNode* tnode = plan_node_.tnode_;
  bool remove_on_delete = false;
  bool ignore_delete = false;
  unordered_map<string, string> agg_by_col;
  if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node) {
    const TPaimonMorScanNode& mor = tnode->paimon_mor_scan_node;
    if (mor.__isset.remove_record_on_delete) {
      remove_on_delete = mor.remove_record_on_delete;
    }
    if (mor.__isset.ignore_delete) ignore_delete = mor.ignore_delete;
    if (mor.__isset.agg_columns) {
      for (const TPaimonAggColumn& col : mor.agg_columns) {
        agg_by_col[ToLower(col.column_name)] = ToLower(col.aggregate_function);
      }
    }
  }
  if (merge_engine_ == "partial-update") {
    vector<const SlotDescriptor*> value_slots;
    unordered_map<string, const SlotDescriptor*> slot_by_name;
    for (SlotDescriptor* slot : materialized_slots_) {
      if (slot == sequence_slot_ || slot == value_kind_slot_) continue;
      value_slots.push_back(slot);
      slot_by_name[ToLower(hdfs_table_->GetColumnDesc(slot).name())] = slot;
    }
    vector<PaimonSequenceGroupSpec> seq_groups;
    unordered_set<string> remove_on_seq;
    if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node) {
      const TPaimonMorScanNode& mor = tnode->paimon_mor_scan_node;
      if (mor.__isset.remove_record_on_sequence_group) {
        for (const string& c : mor.remove_record_on_sequence_group) {
          remove_on_seq.insert(ToLower(c));
        }
      }
      if (mor.__isset.sequence_groups) {
        for (const TPaimonSequenceGroup& tg : mor.sequence_groups) {
          PaimonSequenceGroupSpec g;
          for (const string& c : tg.sequence_columns) {
            auto it = slot_by_name.find(ToLower(c));
            if (it == slot_by_name.end()) {
              return Status(Substitute(
                  "Paimon sequence-group sequence column '$0' not in scan", c));
            }
            if (it->second->type().type != TYPE_BIGINT
                && it->second->type().type != TYPE_INT
                && it->second->type().type != TYPE_SMALLINT
                && it->second->type().type != TYPE_TINYINT) {
              return Status(Substitute(
                  "Paimon sequence-group column '$0' must be an integer type",
                  c));
            }
            g.sequence_slots.push_back(it->second);
            if (remove_on_seq.count(ToLower(c)) > 0) {
              g.remove_record_on_delete = true;
            }
          }
          for (const string& c : tg.protected_columns) {
            auto it = slot_by_name.find(ToLower(c));
            if (it == slot_by_name.end()) {
              return Status(Substitute(
                  "Paimon sequence-group protected column '$0' not in scan",
                  c));
            }
            g.protected_slots.push_back(it->second);
          }
          seq_groups.push_back(std::move(g));
        }
      }
    }
    *out = make_unique<PaimonPartialUpdateMergeFunction>(tuple_desc_,
        std::move(value_slots), remove_on_delete, ignore_delete,
        merge_varlen_pool_.get(), std::move(seq_groups));
    return Status::OK();
  }
  if (merge_engine_ == "first-row") {
    *out = make_unique<PaimonFirstRowMergeFunction>(ignore_delete);
    return Status::OK();
  }
  if (merge_engine_ != "aggregation") {
    return Status(Substitute(
        "Paimon NATIVE_MOR unsupported merge_engine '$0'", merge_engine_));
  }
  vector<PaimonAggColumnSpec> specs;
  for (SlotDescriptor* slot : materialized_slots_) {
    if (slot == sequence_slot_ || slot == value_kind_slot_) continue;
    const string& col_name = hdfs_table_->GetColumnDesc(slot).name();
    string lower = ToLower(col_name);
    // Primary-key slots still need a PRIMARY_KEY aggregator so retract/cover
    // keeps the latest key payload aligned with Paimon AggregateMergeFunction.
    PaimonAggKind kind = PaimonAggKind::LAST_NON_NULL;
    auto it = agg_by_col.find(lower);
    if (it != agg_by_col.end()) {
      kind = ParsePaimonAggKind(it->second);
    } else {
      bool is_pk = false;
      for (const SlotDescriptor* pk : key_slots_) {
        if (pk == slot) {
          is_pk = true;
          break;
        }
      }
      kind = is_pk ? PaimonAggKind::PRIMARY_KEY : PaimonAggKind::LAST_NON_NULL;
    }
    if (kind == PaimonAggKind::SUM_BIGINT && slot->type().type != TYPE_BIGINT) {
      return Status(Substitute(
          "Paimon aggregation 'sum' only supports BIGINT column '$0'", col_name));
    }
    specs.push_back(PaimonAggColumnSpec{slot, kind});
  }
  *out = make_unique<PaimonAggregationMergeFunction>(
      tuple_desc_, std::move(specs), remove_on_delete, merge_varlen_pool_.get());
  return Status::OK();
}

Status PaimonMorScanNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(HdfsScanNodeBase::Open(state));
  shared_state_->AddCancellationHook(state);
  RETURN_IF_ERROR(OpenAssignedMergeUnits(state));
  return Status::OK();
}

Status PaimonMorScanNode::OpenAssignedMergeUnits(RuntimeState* state) {
  int64_t num_splits = 0;
  int64_t num_files = 0;
  // Keep remaining_scan_range_submissions > 0 while IssueInitialRanges enqueues
  // footer ranges from each Parquet run Open(); then decrement like MT Open.
  auto submissions_trigger = MakeScopeExitTrigger(
      [&]() { UpdateRemainingScanRangeSubmissions(-1); });

  // Empty snapshots: skip scan_range_params_ (may be dangling after Prepare).
  if (!no_merge_units_) {
    for (const ScanRangeParamsPB& params : *scan_range_params_) {
      if (!params.scan_range().has_file_metadata()) continue;
      const string& meta = params.scan_range().file_metadata();
      const FbPaimonMergeSplit* split =
          flatbuffers::GetRoot<FbPaimonMergeSplit>(meta.data());
      RETURN_IF_ERROR(ValidateMergeSplit(split, num_splits));
      ++num_splits;
      if (split->files() == nullptr || split->files()->size() == 0) continue;
      vector<unique_ptr<PaimonRunReader>> file_readers;
      for (flatbuffers::uoffset_t i = 0; i < split->files()->size(); ++i) {
        const FbPaimonMergeFile* file = split->files()->Get(i);
        ++num_files;
        vector<SlotDescriptor*> keys;
        for (const SlotDescriptor* s : key_slots_) {
          keys.push_back(const_cast<SlotDescriptor*>(s));
        }
        // Defer Open until after section grouping so concatenating readers can
        // open children lazily (one active file per section).
        file_readers.push_back(make_unique<PaimonColumnarRunReader>(
            this, state, file, keys, sequence_slot_, value_kind_slot_,
            file_pos_slot_));
      }
      vector<unique_ptr<PaimonRunReader>> readers;
      int64_t concatenated = GroupNonOverlappingSortedSections(
          std::move(file_readers), &readers);
      COUNTER_ADD(concatenated_section_files_counter_, concatenated);
      for (unique_ptr<PaimonRunReader>& r : readers) {
        RETURN_IF_ERROR(r->Open(state));
      }
      if (merger_ == nullptr) {
        unique_ptr<PaimonMergeFunction> merge_fn;
        RETURN_IF_ERROR(CreateMergeFunction(&merge_fn));
        merger_ = make_unique<PaimonMorMerger>(std::move(merge_fn));
        RETURN_IF_ERROR(merger_->Init(std::move(readers)));
      } else {
        return Status(
            "Paimon NATIVE_MOR: multiple merge units per fragment instance are "
            "not yet supported; increase executors or reduce split count");
      }
    }
  }
  COUNTER_SET(merge_splits_counter_, num_splits);
  COUNTER_SET(merge_files_counter_, num_files);
  if (merger_ == nullptr) {
    unique_ptr<PaimonMergeFunction> merge_fn;
    RETURN_IF_ERROR(CreateMergeFunction(&merge_fn));
    merger_ = make_unique<PaimonMorMerger>(std::move(merge_fn));
    RETURN_IF_ERROR(merger_->Init({}));
  }
  COUNTER_SET(single_run_counter_, merger_->single_run() ? 1 : 0);
  return Status::OK();
}

Status PaimonMorScanNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  RETURN_IF_CANCELLED(state);
  *eos = false;
  DCHECK(merger_ != nullptr);

  int64_t tuple_buffer_size;
  uint8_t* tuple_buffer;
  RETURN_IF_ERROR(row_batch->ResizeAndAllocateTupleBuffer(
      state, &tuple_buffer_size, &tuple_buffer));
  Tuple* tuple = reinterpret_cast<Tuple*>(tuple_buffer);
  tuple->Init(tuple_buffer_size);

  while (!ReachedLimit() && !row_batch->AtCapacity()) {
    PaimonKeyValue kv;
    bool merge_eos = false;
    RETURN_IF_ERROR(merger_->GetNext(&kv, &merge_eos));
    if (merge_eos) {
      *eos = true;
      break;
    }
    int row_idx = row_batch->AddRow();
    TupleRow* row = row_batch->GetRow(row_idx);
    Tuple* dst = tuple;
    RETURN_IF_ERROR(MaterializeKeyValue(kv, dst, row_batch->tuple_data_pool()));
    row->SetTuple(0, dst);
    if (ExecNode::EvalConjuncts(
            conjunct_evals().data(), conjunct_evals().size(), row)) {
      row_batch->CommitLastRow();
      IncrementNumRowsReturned(1);
      char* next = reinterpret_cast<char*>(dst) + tuple_desc_->byte_size();
      tuple = reinterpret_cast<Tuple*>(next);
      tuple->Init(tuple_desc_->byte_size());
    }
  }
  if (ReachedLimit()) *eos = true;
  return Status::OK();
}

Status PaimonMorScanNode::MaterializeKeyValue(
    const PaimonKeyValue& kv, Tuple* tuple, MemPool* pool) {
  const Tuple* src = kv.GetTuple();
  if (src != nullptr) {
    DCHECK_EQ(kv.TupleByteSize(), tuple_desc_->byte_size());
    DCHECK(pool != nullptr);
    // Copy into 'tuple' and deep-copy varlen into the output RowBatch pool so
    // strings outlive the run-reader MemPool (closed after GetNext finishes).
    src->DeepCopy(tuple, *tuple_desc_, pool);
    return Status::OK();
  }
  // Unit-test / empty payload path: leave nulls.
  Tuple::ClearNullBits(tuple, tuple_desc_->null_bytes_offset(),
      tuple_desc_->num_null_bytes());
  return Status::OK();
}

Status PaimonMorScanNode::AddDiskIoRanges(const vector<io::ScanRange*>& ranges,
    EnqueueLocation enqueue_location) {
  // Keep footer ranges on a per-instance deque. The shared MT scan_range_queue_
  // is unsafe here: concurrent OpenAssignedMergeUnits across instances can steal
  // each other's IssueInitialRanges footers, then block forever in
  // GetNextScanRange while remaining_scan_range_submissions_ > 0.
  if (enqueue_location == EnqueueLocation::HEAD) {
    pending_ranges_.insert(pending_ranges_.begin(), ranges.begin(), ranges.end());
  } else {
    pending_ranges_.insert(pending_ranges_.end(), ranges.begin(), ranges.end());
  }
  return Status::OK();
}

Status PaimonMorScanNode::GetNextScanRangeToRead(
    io::ScanRange** scan_range, bool* needs_buffers) {
  if (pending_ranges_.empty()) {
    *scan_range = nullptr;
    *needs_buffers = false;
    return Status::OK();
  }
  *scan_range = pending_ranges_.front();
  pending_ranges_.pop_front();
  // Same as HdfsScanNodeMt: enqueue alone does not schedule I/O; StartScanRange
  // registers the range with this instance's DiskIoMgr RequestContext.
  DCHECK(reader_context() != nullptr);
  RETURN_IF_ERROR(reader_context()->StartScanRange(*scan_range, needs_buffers));
  return Status::OK();
}

Status PaimonMorScanNode::OpenColumnarScanner(
    ScannerContext* context, boost::scoped_ptr<HdfsScanner>* scanner) {
  return CreateAndOpenScannerHelper(context, scanner);
}

Status PaimonMorScanNode::RegisterRunFile(int64_t partition_id, const string& path,
    int64_t file_len, THdfsFileFormat::type file_format, HdfsFileDesc** desc) {
  HdfsFileDesc* created = shared_state_->obj_pool()->Add(new HdfsFileDesc(path));
  created->file_length = file_len;
  created->mtime = 1;
  created->file_format = file_format;
  created->file_compression = THdfsCompression::NONE;
  HdfsFsCache::HdfsFsMap fs_cache;
  RETURN_IF_ERROR(HdfsFsCache::instance()->GetConnection(
      path, &created->fs, &fs_cache, nullptr, runtime_state_->query_state()));
  // AddFileDesc returns the existing descriptor when ProcessScanRanges already
  // registered this path (first file of the merge unit).
  *desc = shared_state_->AddFileDesc(partition_id, created);
  return Status::OK();
}

void PaimonMorScanNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  if (merger_ != nullptr) {
    merger_->Close(state);
    merger_.reset();
  }
  if (merge_varlen_pool_ != nullptr) {
    merge_varlen_pool_->FreeAll();
    merge_varlen_pool_.reset();
  }
  HdfsScanNodeBase::Close(state);
}

} // namespace impala
