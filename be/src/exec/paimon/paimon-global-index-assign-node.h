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

#include <jni.h>
#include <memory>
#include <string>
#include <vector>

#include "exec/exec-node.h"
#include "exec/paimon/paimon-row-batch-converter.h"
#include "runtime/descriptors.h"

namespace arrow {
class Array;
class RecordBatch;
}

namespace impala {

class ArrowToTupleConverter;
class PaimonRowBatchConverter;
class ScalarExprEvaluator;
class TupleRow;

/// Plan-time state for {@link PaimonGlobalIndexAssignNode}.
class ScalarExpr;

class PaimonGlobalIndexAssignPlanNode : public PlanNode {
 public:
  Status Init(const TPlanNode& tnode, FragmentState* state) override;
  Status CreateExecNode(RuntimeState* state, ExecNode** node) const override;
  void Close() override;
  ~PaimonGlobalIndexAssignPlanNode() override {}

  TSlotId record_kind_slot_id_ = TSlotId(-1);
  TSlotId assigned_bucket_slot_id_ = TSlotId(-1);
  TSlotId value_kind_slot_id_ = TSlotId(-1);
  std::vector<TSlotId> data_column_slot_ids_;
  std::vector<std::string> data_column_names_;
  int32_t num_assigners_ = 1;
  int32_t cross_partition_statement_mode_ = 0;
  std::string static_overwrite_partition_json_;
  std::string jni_tbl_obj_;
  std::vector<ScalarExpr*> data_column_exprs_;
  std::vector<PaimonRowBatchConverter::Field> data_column_fields_;
};

/// JNI {@code GlobalIndexAssigner} for DISTRIBUTED cross-partition KEY_DYNAMIC inserts.
class PaimonGlobalIndexAssignNode : public ExecNode {
 public:
  PaimonGlobalIndexAssignNode(ObjectPool* pool,
      const PaimonGlobalIndexAssignPlanNode& pnode, const DescriptorTbl& descs);

  static Status InitJNI() WARN_UNUSED_RESULT;

  Status Prepare(RuntimeState* state) override;
  Status Open(RuntimeState* state) override;
  Status GetNext(RuntimeState* state, RowBatch* row_batch, bool* eos) override;
  void Close(RuntimeState* state) override;

 private:
  Status IngestChildBatch(RowBatch* batch);
  Status FillOutputBatch(RuntimeState* state, RowBatch* row_batch, int* added);
  int8_t RecordKind(TupleRow* row) const;

  const SlotDescriptor* record_kind_slot_ = nullptr;
  const SlotDescriptor* assigned_bucket_slot_ = nullptr;
  const SlotDescriptor* value_kind_slot_ = nullptr;

  std::vector<ScalarExprEvaluator*> input_expr_evals_;
  std::vector<int> input_field_idxs_;
  std::vector<int> arrow_data_slot_indices_;
  std::unique_ptr<PaimonRowBatchConverter> input_converter_;
  std::unique_ptr<ArrowToTupleConverter> arrow_converter_;

  std::unique_ptr<RowBatch> child_row_batch_;
  bool child_eos_ = false;
  bool input_finished_ = false;
  bool bootstrap_finished_ = false;
  bool output_eos_ = false;

  int32_t num_assigners_ = 1;

  std::shared_ptr<arrow::RecordBatch> pending_arrow_batch_;
  std::shared_ptr<arrow::Array> pending_value_kind_column_;
  std::vector<int32_t> pending_buckets_;
  int pending_output_idx_ = 0;

  RuntimeProfile::Counter* ingest_timer_ = nullptr;
  RuntimeProfile::Counter* assign_timer_ = nullptr;
  RuntimeProfile::Counter* output_timer_ = nullptr;
  RuntimeProfile::Counter* rows_emitted_counter_ = nullptr;

  inline static jclass assigner_jni_cl_ = nullptr;
  inline static jmethodID assigner_jni_ctor_ = nullptr;
  inline static jmethodID assigner_jni_open_ = nullptr;
  inline static jmethodID assigner_jni_ingest_ = nullptr;
  inline static jmethodID assigner_jni_finish_ingest_ = nullptr;
  inline static jmethodID assigner_jni_drain_ = nullptr;
  inline static jmethodID assigner_jni_close_ = nullptr;

  jobject j_assigner_ = nullptr;
};

} // namespace impala