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

#include "exec/paimon/paimon-aggregation-merge-function.h"
#include "exec/paimon/paimon-dedup-merge-function.h"
#include "exec/paimon/paimon-first-row-merge-function.h"
#include "exec/paimon/paimon-merge-function.h"
#include "exec/paimon/paimon-partial-update-merge-function.h"

#include "codegen/llvm-codegen.h"
#include "exec/exec-node-util.h"
#include "exec/exec-node.inline.h"
#include "exec/filter-context.h"
#include "gen-cpp/PlanNodes_types.h"
#include "runtime/descriptors.h"
#include "runtime/fragment-state.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/mem-pool.h"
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

string ToLower(string s) {
  for (char& c : s) c = static_cast<char>(::tolower(static_cast<unsigned char>(c)));
  return s;
}

string NormalizeMergeEngine(string engine) {
  engine = ToLower(std::move(engine));
  if (engine == "aggregate") return "aggregation";
  return engine;
}

bool IsSupportedMorEngine(const string& engine) {
  return engine == "deduplicate" || engine == "aggregation"
      || engine == "first-row" || engine == "partial-update";
}

bool SameFile(const string& range_path, const string& file_path) {
  if (range_path.empty() || file_path.empty()) return false;
  if (range_path == file_path) return true;
  auto suffix = [](const string& longer, const string& shorter) {
    return longer.size() > shorter.size()
        && longer.compare(longer.size() - shorter.size(), shorter.size(), shorter) == 0
        && longer[longer.size() - shorter.size() - 1] == '/';
  };
  return suffix(range_path, file_path) || suffix(file_path, range_path);
}

const FbPaimonMergeFile* FirstFile(const FbPaimonMergeSplit* split) {
  if (split == nullptr || split->files() == nullptr || split->files()->size() == 0) {
    return nullptr;
  }
  return split->files()->Get(0);
}

} // namespace

Status PaimonMorScanPlanNode::Init(const TPlanNode& tnode, FragmentState* state) {
  if (!tnode.__isset.hdfs_scan_node) {
    return Status("Paimon MOR scan requires synthetic hdfs_scan_node fields");
  }
  if (!tnode.__isset.paimon_mor_scan_node) {
    return Status("Paimon MOR scan missing paimon_mor_scan_node");
  }
  return HdfsScanPlanNode::Init(tnode, state);
}

Status PaimonMorScanPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonMorScanNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

void PaimonMorScanPlanNode::Codegen(FragmentState* state) {
  DCHECK(state->ShouldCodegen());
  // Do not call HdfsScanPlanNode::Codegen. That embeds ScanNode conjuncts into
  // Parquet/ORC ProcessScratchBatch and would drop older versions before merge.
  PlanNode::Codegen(state);
  if (IsNodeCodegenDisabled()) return;
  AddCodegenStatus(CodegenPostMergeEvalConjuncts(state), "Post-merge");
  AddCodegenStatus(Status(
      "Paimon MOR skips run-scanner conjunct codegen (post-merge only)"));
}

Status PaimonMorScanPlanNode::CodegenPostMergeEvalConjuncts(FragmentState* state) {
  LlvmCodeGen* codegen = state->codegen();
  DCHECK(codegen != nullptr);
  llvm::Function* eval_conjuncts_fn = nullptr;
  RETURN_IF_ERROR(ExecNode::CodegenEvalConjuncts(
      codegen, conjuncts_, &eval_conjuncts_fn, "PaimonMorPostMergeEvalConjuncts"));
  DCHECK(eval_conjuncts_fn != nullptr);
  codegen->AddFunctionToJit(eval_conjuncts_fn, &codegend_eval_conjuncts_fn_);
  return Status::OK();
}

PaimonMorScanNode::PaimonMorScanNode(ObjectPool* pool,
    const PaimonMorScanPlanNode& pnode, const DescriptorTbl& descs)
  : HdfsScanNodeBase(pool, pnode, pnode.tnode_->hdfs_scan_node, descs),
    codegend_eval_conjuncts_fn_(pnode.codegend_eval_conjuncts_fn_) {}

PaimonMorScanNode::~PaimonMorScanNode() = default;

Status PaimonMorScanNode::Prepare(RuntimeState* state) {
  RETURN_IF_ERROR(HdfsScanNodeBase::Prepare(state));
  auto conjunct_it = conjunct_evals_map_.find(tuple_desc()->id());
  if (conjunct_it != conjunct_evals_map_.end()) conjunct_it->second.clear();
  thrift_dict_filter_conjuncts_map_ = nullptr;

  no_merge_units_ = scan_range_params_ == nullptr || scan_range_params_->empty();
  merge_splits_counter_ = ADD_COUNTER(runtime_profile(), "MergeSplits", TUnit::UNIT);
  merge_files_counter_ = ADD_COUNTER(runtime_profile(), "MergeFiles", TUnit::UNIT);
  dv_rows_skipped_counter_ =
      ADD_COUNTER(runtime_profile(), "DvRowsSkippedBeforeMerge", TUnit::UNIT);
  // Value predicates stay on the logical row. Clearing stats conjuncts keeps
  // ORC from building a SearchArgument for overlapping runs.
  stats_conjunct_evals_.clear();
  runtime_profile()->AddInfoString(
      "OrcSearchArgument", "none (overlapping runs)");

  for (const SlotDescriptor* slot : virtual_column_slots()) {
    if (slot->virtual_column_type() == TVirtualColumnType::FILE_POSITION) {
      file_pos_slot_ = slot;
    }
  }
  vector<string> pk_names;
  const TPlanNode* tnode = plan_node_.tnode_;
  if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node) {
    const TPaimonMorScanNode& mor = tnode->paimon_mor_scan_node;
    if (mor.__isset.primary_keys) {
      for (const string& pk : mor.primary_keys) pk_names.push_back(ToLower(pk));
    }
    bool thrift_engine = false;
    if (mor.__isset.merge_engine) {
      merge_engine_ = NormalizeMergeEngine(mor.merge_engine);
      thrift_engine = true;
    }
    bool saw_split_engine = false;
    owned_splits_.reserve(mor.merge_splits.size());
    for (const string& bytes : mor.merge_splits) {
      OwnedSplit owned;
      owned.bytes = bytes;
      owned.split = flatbuffers::GetRoot<FbPaimonMergeSplit>(owned.bytes.data());
      if (owned.split == nullptr) {
        return Status("Paimon MOR merge split could not be decoded");
      }
      if (owned.split->merge_engine() != nullptr) {
        string engine = NormalizeMergeEngine(owned.split->merge_engine()->str());
        if (!engine.empty()) {
          if (!thrift_engine && !saw_split_engine) {
            merge_engine_ = engine;
            saw_split_engine = true;
          } else if (engine != merge_engine_) {
            return Status(Substitute(
                "Paimon MOR merge split engine '$0' does not match '$1'",
                engine, merge_engine_));
          }
        }
      }
      owned_splits_.push_back(std::move(owned));
    }
  }
  if (!IsSupportedMorEngine(merge_engine_)) {
    return Status(Substitute(
        "Paimon NATIVE_HDFS MOR only supports deduplicate, aggregation, "
        "first-row, and partial-update, got '$0'",
        merge_engine_));
  }
  merge_varlen_pool_ = make_unique<MemPool>(mem_tracker());
  // Pointers must be refreshed after the vector stops growing.
  for (OwnedSplit& owned : owned_splits_) {
    owned.split = flatbuffers::GetRoot<FbPaimonMergeSplit>(owned.bytes.data());
  }

  for (const SlotDescriptor* slot : materialized_slots()) {
    const string col_name = ToLower(hdfs_table()->GetColumnDesc(slot).name());
    if (col_name == "_sequence_number") sequence_slot_ = slot;
    else if (col_name == "_value_kind") value_kind_slot_ = slot;
  }
  for (const string& pk : pk_names) {
    for (const SlotDescriptor* slot : materialized_slots()) {
      const string col_name = ToLower(hdfs_table()->GetColumnDesc(slot).name());
      if (col_name == pk) {
        key_slots_.push_back(slot);
        break;
      }
    }
  }
  if (key_slots_.empty()) {
    return Status("Paimon NATIVE_HDFS MOR requires at least one primary-key slot");
  }
  if (sequence_slot_ == nullptr || value_kind_slot_ == nullptr) {
    return Status("Paimon NATIVE_HDFS MOR requires _sequence_number and _value_kind");
  }

  vector<bool> used(owned_splits_.size(), false);
  if (!no_merge_units_) {
    for (const ScanRangeParamsPB& params : *scan_range_params_) {
      const HdfsFileSplitPB& file_split = params.scan_range().hdfs_file_split();
      string range_path = file_split.absolute_path().empty()
          ? file_split.relative_path() : file_split.absolute_path();
      const FbPaimonMergeSplit* matched = nullptr;
      for (size_t i = 0; i < owned_splits_.size(); ++i) {
        if (used[i]) continue;
        const FbPaimonMergeFile* first = FirstFile(owned_splits_[i].split);
        if (first == nullptr || first->path() == nullptr) continue;
        if (!SameFile(range_path, first->path()->str())) continue;
        used[i] = true;
        matched = owned_splits_[i].split;
        break;
      }
      if (matched == nullptr) {
        return Status(Substitute(
            "Paimon MOR scan range '$0' does not match a merge unit", range_path));
      }
      pending_units_.push_back(matched);
    }
  }
  return Status::OK();
}

Status PaimonMorScanNode::OpenMergeUnit(
    RuntimeState* state, const FbPaimonMergeSplit* split) {
  vector<unique_ptr<PaimonRunReader>> readers;
  if (split->files() != nullptr) {
    for (flatbuffers::uoffset_t i = 0; i < split->files()->size(); ++i) {
      const FbPaimonMergeFile* file = split->files()->Get(i);
      readers.push_back(make_unique<PaimonParquetRunReader>(
          this, state, file, key_slots_, sequence_slot_, value_kind_slot_,
          file_pos_slot_));
      RETURN_IF_ERROR(readers.back()->Open(state));
      COUNTER_ADD(merge_files_counter_, 1);
    }
  }
  unique_ptr<PaimonMergeFunction> merge_fn;
  RETURN_IF_ERROR(CreateMergeFunction(&merge_fn));
  unique_ptr<PaimonMorMerger> merger =
      make_unique<PaimonMorMerger>(std::move(merge_fn));
  RETURN_IF_ERROR(merger->Init(std::move(readers)));
  mergers_.push_back(std::move(merger));
  COUNTER_ADD(merge_splits_counter_, 1);
  return Status::OK();
}

Status PaimonMorScanNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(HdfsScanNodeBase::Open(state));
  // JIT finishes before Open, so this label reflects the GetNext path.
  runtime_profile()->AddInfoString("PostMergeConjuncts",
      codegend_eval_conjuncts_fn_.load() != nullptr ? "codegen" : "interpreted");
  shared_state_->AddCancellationHook(state);
  auto submissions = MakeScopeExitTrigger(
      [&]() { UpdateRemainingScanRangeSubmissions(-1); });
  if (!no_merge_units_) {
    for (const FbPaimonMergeSplit* split : pending_units_) {
      RETURN_IF_ERROR(OpenMergeUnit(state, split));
    }
  }
  pending_units_.clear();
  return Status::OK();
}

bool PaimonMorScanNode::RuntimeFiltersPass(TupleRow* row) const {
  for (const FilterContext& ctx : filter_ctxs()) {
    if (!ctx.Eval(row)) return false;
  }
  return true;
}

bool PaimonMorScanNode::EvalPostMergeConjuncts(TupleRow* row) const {
  PaimonMorScanPlanNode::EvalConjunctsFn fn = codegend_eval_conjuncts_fn_.load();
  if (fn != nullptr) {
    return fn(conjunct_evals().data(), conjunct_evals().size(), row);
  }
  return ExecNode::EvalConjuncts(
      conjunct_evals().data(), conjunct_evals().size(), row);
}

Status PaimonMorScanNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  RETURN_IF_CANCELLED(state);
  *eos = false;

  int64_t tuple_buffer_size;
  uint8_t* tuple_buffer;
  RETURN_IF_ERROR(row_batch->ResizeAndAllocateTupleBuffer(
      state, &tuple_buffer_size, &tuple_buffer));
  Tuple* tuple = reinterpret_cast<Tuple*>(tuple_buffer);
  tuple->Init(tuple_buffer_size);

  while (!ReachedLimit() && !row_batch->AtCapacity()) {
    if (mergers_.empty()) {
      *eos = true;
      break;
    }
    PaimonKeyValue kv;
    bool merge_eos = false;
    RETURN_IF_ERROR(mergers_.front()->GetNext(&kv, &merge_eos));
    if (merge_eos) {
      mergers_.front()->Close(state);
      mergers_.pop_front();
      continue;
    }
    int row_idx = row_batch->AddRow();
    TupleRow* row = row_batch->GetRow(row_idx);
    RETURN_IF_ERROR(MaterializeKeyValue(kv, tuple, row_batch->tuple_data_pool()));
    row->SetTuple(0, tuple);
    // Predicates and runtime filters run on the final logical row only.
    if (!EvalPostMergeConjuncts(row)) continue;
    if (!RuntimeFiltersPass(row)) continue;
    row_batch->CommitLastRow();
    IncrementNumRowsReturned(1);
    char* next = reinterpret_cast<char*>(tuple) + tuple_desc()->byte_size();
    tuple = reinterpret_cast<Tuple*>(next);
    tuple->Init(tuple_desc()->byte_size());
  }
  if (ReachedLimit()) *eos = true;
  return Status::OK();
}

Status PaimonMorScanNode::MaterializeKeyValue(
    const PaimonKeyValue& kv, Tuple* tuple, MemPool* pool) {
  const Tuple* src = kv.GetTuple();
  if (src != nullptr) {
    DCHECK_EQ(kv.TupleByteSize(), tuple_desc()->byte_size());
    src->DeepCopy(tuple, *tuple_desc(), pool);
    return Status::OK();
  }
  tuple->Init(tuple_desc()->byte_size());
  return Status::OK();
}

Status PaimonMorScanNode::AddDiskIoRanges(const vector<io::ScanRange*>& ranges,
    EnqueueLocation enqueue_location) {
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
  DCHECK(reader_context() != nullptr);
  RETURN_IF_ERROR(reader_context()->StartScanRange(*scan_range, needs_buffers));
  return Status::OK();
}

Status PaimonMorScanNode::OpenParquetScanner(
    ScannerContext* context, boost::scoped_ptr<HdfsScanner>* scanner) {
  return CreateAndOpenScannerHelper(context, scanner);
}

void PaimonMorScanNode::AddDvRowsSkipped(int64_t n) {
  if (dv_rows_skipped_counter_ != nullptr) COUNTER_ADD(dv_rows_skipped_counter_, n);
}

Status PaimonMorScanNode::RegisterRunFile(int64_t partition_id, const string& path,
    int64_t file_len, THdfsFileFormat::type format, HdfsFileDesc** desc) {
  HdfsFileDesc* created = shared_state_->obj_pool()->Add(new HdfsFileDesc(path));
  created->file_length = file_len;
  created->mtime = 1;
  created->file_format = format;
  created->file_compression = THdfsCompression::NONE;
  HdfsFsCache::HdfsFsMap fs_cache;
  RETURN_IF_ERROR(HdfsFsCache::instance()->GetConnection(
      path, &created->fs, &fs_cache, nullptr, runtime_state_->query_state()));
  *desc = shared_state_->GetOrAddFileDesc(partition_id, created);
  return Status::OK();
}

void PaimonMorScanNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  for (unique_ptr<PaimonMorMerger>& merger : mergers_) {
    if (merger != nullptr) merger->Close(state);
  }
  mergers_.clear();
  if (merge_varlen_pool_ != nullptr) {
    merge_varlen_pool_->FreeAll();
    merge_varlen_pool_.reset();
  }
  HdfsScanNodeBase::Close(state);
}

Status PaimonMorScanNode::CreateMergeFunction(unique_ptr<PaimonMergeFunction>* out) {
  DCHECK(out != nullptr);
  if (merge_engine_ == "deduplicate" || merge_engine_.empty()) {
    *out = make_unique<PaimonDedupMergeFunction>();
    return Status::OK();
  }
  bool ignore_delete = false;
  bool remove_on_delete = false;
  const TPlanNode* tnode = plan_node_.tnode_;
  if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node) {
    const TPaimonMorScanNode& mor = tnode->paimon_mor_scan_node;
    if (mor.__isset.ignore_delete) ignore_delete = mor.ignore_delete;
    if (mor.__isset.remove_record_on_delete) {
      remove_on_delete = mor.remove_record_on_delete;
    }
  }
  if (merge_engine_ == "first-row") {
    *out = make_unique<PaimonFirstRowMergeFunction>(ignore_delete);
    return Status::OK();
  }
  if (merge_engine_ == "partial-update") {
    vector<const SlotDescriptor*> value_slots;
    for (const SlotDescriptor* slot : materialized_slots()) {
      if (slot == sequence_slot_ || slot == value_kind_slot_
          || slot == file_pos_slot_) {
        continue;
      }
      value_slots.push_back(slot);
    }
    vector<PaimonSequenceGroupSpec> groups;
    if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node) {
      const TPaimonMorScanNode& mor = tnode->paimon_mor_scan_node;
      unordered_set<string> remove_seq;
      if (mor.__isset.remove_record_on_sequence_group) {
        for (const string& name : mor.remove_record_on_sequence_group) {
          remove_seq.insert(ToLower(name));
        }
      }
      auto find_slot = [this](const string& name) -> const SlotDescriptor* {
        const string lower = ToLower(name);
        for (const SlotDescriptor* slot : materialized_slots()) {
          if (ToLower(hdfs_table()->GetColumnDesc(slot).name()) == lower) {
            return slot;
          }
        }
        return nullptr;
      };
      if (mor.__isset.sequence_groups) {
        for (const TPaimonSequenceGroup& sg : mor.sequence_groups) {
          PaimonSequenceGroupSpec spec;
          for (const string& seq : sg.sequence_columns) {
            const SlotDescriptor* slot = find_slot(seq);
            if (slot == nullptr) {
              return Status(Substitute(
                  "Paimon sequence-group sequence column '$0' not in scan",
                  seq));
            }
            if (slot->type().type != TYPE_INT
                && slot->type().type != TYPE_BIGINT) {
              return Status(Substitute(
                  "Paimon sequence-group column '$0' must be INT or BIGINT",
                  seq));
            }
            spec.sequence_slots.push_back(slot);
            if (remove_seq.count(ToLower(seq)) > 0) {
              spec.remove_record_on_delete = true;
            }
          }
          for (const string& col : sg.protected_columns) {
            const SlotDescriptor* slot = find_slot(col);
            if (slot == nullptr) {
              return Status(Substitute(
                  "Paimon sequence-group protected column '$0' not in scan",
                  col));
            }
            spec.protected_slots.push_back(slot);
          }
          groups.push_back(std::move(spec));
        }
      }
    }
    *out = make_unique<PaimonPartialUpdateMergeFunction>(
        tuple_desc(), std::move(value_slots), remove_on_delete, ignore_delete,
        merge_varlen_pool_.get(), std::move(groups));
    return Status::OK();
  }
  if (merge_engine_ != "aggregation") {
    return Status(Substitute(
        "Paimon NATIVE_HDFS MOR unsupported merge engine '$0'", merge_engine_));
  }
  unordered_map<string, string> agg_by_col;
  if (tnode != nullptr && tnode->__isset.paimon_mor_scan_node) {
    const TPaimonMorScanNode& mor = tnode->paimon_mor_scan_node;
    if (mor.__isset.agg_columns) {
      for (const TPaimonAggColumn& col : mor.agg_columns) {
        agg_by_col[ToLower(col.column_name)] = ToLower(col.aggregate_function);
      }
    }
  }
  vector<PaimonAggColumnSpec> specs;
  for (const SlotDescriptor* slot : materialized_slots()) {
    if (slot == sequence_slot_ || slot == value_kind_slot_
        || slot == file_pos_slot_) {
      continue;
    }
    const string col_name = hdfs_table()->GetColumnDesc(slot).name();
    const string lower = ToLower(col_name);
    PaimonAggKind kind = PaimonAggKind::LAST_NON_NULL;
    auto it = agg_by_col.find(lower);
    if (it != agg_by_col.end()) {
      if (!ParsePaimonAggKind(it->second, &kind)) {
        return Status(Substitute(
            "Paimon aggregation function '$0' is not supported for column '$1'",
            it->second, col_name));
      }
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
      tuple_desc(), std::move(specs), remove_on_delete, merge_varlen_pool_.get());
  return Status::OK();
}

} // namespace impala
