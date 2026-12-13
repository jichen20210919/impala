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

#include "exec/paimon/paimon-global-index-assign-node.h"

#include "exec/exec-node-util.h"
#include "gen-cpp/PlanNodes_types.h"
#include "runtime/runtime-state.h"

#include "common/names.h"

namespace impala {

Status PaimonGlobalIndexAssignPlanNode::Init(
    const TPlanNode& tnode, FragmentState* state) {
  DCHECK(tnode.__isset.paimon_global_index_assign_node);
  return PlanNode::Init(tnode, state);
}

Status PaimonGlobalIndexAssignPlanNode::CreateExecNode(
    RuntimeState* state, ExecNode** node) const {
  ObjectPool* pool = state->obj_pool();
  *node = pool->Add(new PaimonGlobalIndexAssignNode(pool, *this, state->desc_tbl()));
  return Status::OK();
}

PaimonGlobalIndexAssignNode::PaimonGlobalIndexAssignNode(ObjectPool* pool,
    const PaimonGlobalIndexAssignPlanNode& pnode, const DescriptorTbl& descs)
    : ExecNode(pool, pnode, descs) {}

Status PaimonGlobalIndexAssignNode::Prepare(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  RETURN_IF_ERROR(ExecNode::Prepare(state));
  return Status::OK();
}

Status PaimonGlobalIndexAssignNode::Open(RuntimeState* state) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedOpenEventAdder ea(this);
  RETURN_IF_ERROR(ExecNode::Open(state));
  return child(0)->Open(state);
}

Status PaimonGlobalIndexAssignNode::GetNext(
    RuntimeState* state, RowBatch* row_batch, bool* eos) {
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  ScopedGetNextEventAdder ea(this, eos);
  RETURN_IF_ERROR(ExecDebugAction(TExecNodePhase::GETNEXT, state));
  RETURN_IF_CANCELLED(state);
  RETURN_IF_ERROR(QueryMaintenance(state));
  // TODO(IMPALA-15524): JNI GlobalIndexAssigner using record_kind_slot_id_.
  return child(0)->GetNext(state, row_batch, eos);
}

void PaimonGlobalIndexAssignNode::Close(RuntimeState* state) {
  if (is_closed()) return;
  SCOPED_TIMER(runtime_profile_->total_time_counter());
  child(0)->Close(state);
  ExecNode::Close(state);
}

} // namespace impala