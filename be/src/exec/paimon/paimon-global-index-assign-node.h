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

#pragma once

#include <memory>

#include "exec/exec-node.h"
#include "runtime/descriptors.h"

namespace impala {

/// Plan-time state for {@link PaimonGlobalIndexAssignNode}.
class PaimonGlobalIndexAssignPlanNode : public PlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  ~PaimonGlobalIndexAssignPlanNode() override {}

  TSlotId record_kind_slot_id_ = TSlotId(-1);
  TSlotId assigned_bucket_slot_id_ = TSlotId(-1);
};

/// Drops KEY_PART bootstrap rows and stamps {@code __paimon_assigned_bucket} on ROW
/// records. JNI {@code GlobalIndexAssigner} (bucket + retractions) is follow-up work.
class PaimonGlobalIndexAssignNode : public ExecNode {
 public:
  PaimonGlobalIndexAssignNode(ObjectPool* pool,
      const PaimonGlobalIndexAssignPlanNode& pnode, const DescriptorTbl& descs);

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;

 private:
  int8_t RecordKind(TupleRow* row) const;
  void SetAssignedBucket(TupleRow* row, int32_t bucket) const;
  Status FilterChildBatch(RowBatch* out, int* added);

  const SlotDescriptor* record_kind_slot_ = nullptr;
  const SlotDescriptor* assigned_bucket_slot_ = nullptr;

  std::unique_ptr<RowBatch> child_row_batch_;
  int child_row_idx_ = 0;
  bool child_eos_ = false;

  RuntimeProfile::Counter* key_part_rows_filtered_counter_ = nullptr;
  RuntimeProfile::Counter* rows_emitted_counter_ = nullptr;
};

} // namespace impala