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

#include <gutil/strings/substitute.h>

#include "common/logging.h"
#include "exec/exec-node-util.h"
#include "gen-cpp/PlanNodes_types.h"
#include "runtime/runtime-state.h"
#include "util/runtime-profile-counters.h"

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
  if (engine != "deduplicate") {
    return Status(Substitute(
        "Paimon NATIVE_MOR only supports merge engine 'deduplicate', got '$0'",
        engine));
  }
  if (split->files() == nullptr) return Status::OK();
  for (flatbuffers::uoffset_t i = 0; i < split->files()->size(); ++i) {
    const FbPaimonMergeFile* file = split->files()->Get(i);
    if (file == nullptr || file->path() == nullptr || file->path()->size() == 0) {
      return Status(Substitute(
          "Paimon MOR merge_splits[$0].files[$1] missing path", index, i));
    }
  }
  return Status::OK();
}

} // namespace

Status PaimonMorScanPlanNode::Init(const TPlanNode& tnode, FragmentState* state) {
  RETURN_IF_ERROR(ScanPlanNode::Init(tnode, state));
  DCHECK(tnode.__isset.paimon_mor_scan_node);
  const TPaimonMorScanNode& mor = tnode.paimon_mor_scan_node;
  merge_splits_.clear();
  merge_splits_.reserve(mor.merge_splits.size());
  for (int i = 0; i < static_cast<int>(mor.merge_splits.size()); ++i) {
    const string& buf = mor.merge_splits[i];
    if (buf.empty()) {
      return Status(Substitute("Paimon MOR merge_splits[$0] is empty", i));
    }
    const FbPaimonMergeSplit* split =
        flatbuffers::GetRoot<FbPaimonMergeSplit>(buf.data());
    RETURN_IF_ERROR(ValidateMergeSplit(split, i));
    merge_splits_.push_back(split);
  }
  return Status::OK();
}

Status PaimonMorScanPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonMorScanNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

PaimonMorScanNode::PaimonMorScanNode(ObjectPool* pool,
    const PaimonMorScanPlanNode& pnode, const DescriptorTbl& descs)
  : ScanNode(pool, pnode, descs),
    merge_splits_(pnode.merge_splits_) {}

PaimonMorScanNode::~PaimonMorScanNode() = default;

Status PaimonMorScanNode::Prepare(RuntimeState* state) {
  RETURN_IF_ERROR(ScanNode::Prepare(state));
  merge_splits_counter_ = ADD_COUNTER(runtime_profile(), "MergeSplits", TUnit::UNIT);
  merge_files_counter_ = ADD_COUNTER(runtime_profile(), "MergeFiles", TUnit::UNIT);
  total_files_ = 0;
  for (const FbPaimonMergeSplit* split : merge_splits_) {
    if (split->files() != nullptr) {
      total_files_ += split->files()->size();
    }
  }
  COUNTER_SET(merge_splits_counter_, static_cast<int64_t>(merge_splits_.size()));
  COUNTER_SET(merge_files_counter_, total_files_);
  // Touch the dedup merge core so M1 links against unit-tested merge code.
  merge_fn_.Reset();
  return Status::OK();
}

Status PaimonMorScanNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(ScanNode::Open(state));
  // Empty table / no files: succeed and return eos from GetNext.
  if (total_files_ == 0) return Status::OK();
  // Gated until Parquet ordered-run readers feed PaimonDedupMergeFunction.
  return Status(
      "Paimon NATIVE_MOR scan is not yet implemented "
      "(Parquet run readers pending); use PAIMON_SCAN_TYPE=AUTO/NATIVE/JNI");
}

Status PaimonMorScanNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  RETURN_IF_CANCELLED(state);
  DCHECK_EQ(total_files_, 0);
  *eos = true;
  return Status::OK();
}

void PaimonMorScanNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  ScanNode::Close(state);
}

} // namespace impala
