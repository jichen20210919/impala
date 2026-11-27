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

#include "exec/paimon/paimon-jni-scanner.h"
#include "exec/paimon/paimon-scan-node.h"
#include "common/status.h"
#include "exec/exec-node-util.h"
#include "exec/exec-node.inline.h"
#include <jni.h>
#include "exec/paimon/paimon-scanner-base.h"
#include "util/jni-util.h"
#include "util/runtime-profile-counters.h"
#include "rpc/thrift-util.h"
#include "runtime/exec-env.h"
#include "runtime/runtime-state.h"
#include "runtime/tuple-row.h"
#include "util/jni-util.h"

namespace impala {

PaimonJniScanner::PaimonJniScanner(PaimonScanNode& scan_node)
  : PaimonScannerBase(scan_node) {}

Status PaimonJniScanner::InitJNI() {
  DCHECK(paimon_jni_scanner_cl_ == nullptr) << "InitJNI() already called!";
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env == nullptr) return Status("Failed to get/create JVM");

  // Global class references:
  RETURN_IF_ERROR(JniUtil::GetGlobalClassRef(
      env, "org/apache/impala/util/paimon/PaimonJniScanner", &paimon_jni_scanner_cl_));

  // Method ids:
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, paimon_jni_scanner_cl_, "<init>", "([B)V", &paimon_jni_scanner_ctor_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, paimon_jni_scanner_cl_, "ScanTable", "()V", &paimon_jni_scanner_scan_table_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, paimon_jni_scanner_cl_, "GetNextBatch",
      "([J)J", &paimon_jni_scanner_get_next_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(env, paimon_jni_scanner_cl_, "GetProfileStats",
      "()[J", &paimon_jni_scanner_get_profile_stats_));
  RETURN_IF_ERROR(JniUtil::GetMethodID(
      env, paimon_jni_scanner_cl_, "close", "()V", &paimon_jni_scanner_close_));

  return Status::OK();
}

Status PaimonJniScanner::Init(RuntimeState * state) {
  SCOPED_TIMER(create_reader_timer_);
  JNIEnv* env = JniUtil::GetJNIEnv();

  jbyteArray jbytes_scan_param =
      env->NewByteArray(paimon_jni_scan_param_serialized_.size());
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(jbytes_scan_param, 0, paimon_jni_scan_param_serialized_.size(),
      reinterpret_cast<const jbyte*>(paimon_jni_scan_param_serialized_.data()));
  RETURN_ERROR_IF_EXC(env);
  jobject j_jni_scanner =
      env->NewObject(paimon_jni_scanner_cl_, paimon_jni_scanner_ctor_, jbytes_scan_param);
  RETURN_ERROR_IF_EXC(env);
  RETURN_IF_ERROR(JniUtil::LocalToGlobalRef(env, j_jni_scanner, &j_jni_scanner_));
  return Status::OK();
}

Status PaimonJniScanner::ScanTable(RuntimeState * state) {
  SCOPED_TIMER(create_reader_timer_);
  JNIEnv* env = JniUtil::GetJNIEnv();

  env->CallObjectMethod(j_jni_scanner_, paimon_jni_scanner_scan_table_);
  RETURN_ERROR_IF_EXC(env);
  return Status::OK();
}

void* PaimonJniScanner::GetNextBatchArg(RuntimeState* state) {
  // Off-heap tracking is done inside GetNextBatchDirect(); no per-call arg needed.
  return nullptr;
}

Status PaimonJniScanner::GetNextBatchDirect(RuntimeState * state,
    struct ArrowArray** array, struct ArrowSchema** schema, long* rows,
    void* v_offheap_used) {
  JNIEnv* env = JniUtil::GetJNIEnv();
  /// Will pass a long array to java method, and the returned are two memory address.
  /// 1st is the schema memory address, the second is the memory address of arrow
  /// array vector. the two memory address are in the offheap region of JVM,
  /// and the offheap usage in bytes.
  jlongArray address_array = env->NewLongArray(3);
  RETURN_ERROR_IF_EXC(env);
  jlong result;
  {
    SCOPED_TIMER(read_timer_);
    result = env->CallLongMethod(
        j_jni_scanner_, paimon_jni_scanner_get_next_, address_array);
  }
  RETURN_ERROR_IF_EXC(env);
  jlong values[3];
  env->GetLongArrayRegion(address_array, 0, 3, &values[0]);
  *schema = (struct ArrowSchema*)values[0];
  *array = (struct ArrowArray*)values[1];
  *rows = result;
  if (result > 0) COUNTER_ADD(num_batches_counter_, 1);
  env->DeleteLocalRef(address_array);
  // The Java side reports the total off-heap memory of its Arrow allocator, which
  // replaces what was charged for the previous batch.
  OffheapTrackFree();
  return OffheapTrackAllocation(values[2]);
}

Status PaimonJniScanner::OnArrowBatchFetched(long offheap_consumed_bytes) {
  // Tracking is handled in GetNextBatchDirect().
  return Status::OK();
}

void PaimonJniScanner::UpdateProfileStats(JNIEnv* env) {
  DCHECK(j_jni_scanner_ != nullptr);
  jobject stats_obj = env->CallObjectMethod(
      j_jni_scanner_, paimon_jni_scanner_get_profile_stats_);
  Status status = JniUtil::GetJniExceptionMsg(env, false);
  if (!status.ok()) {
    LOG(WARNING) << "Failed to read Paimon JNI scan profile stats for table "
                 << table_name_ << ": " << status.GetDetail();
    return;
  }
  if (stats_obj == nullptr) return;
  jlongArray stats = static_cast<jlongArray>(stats_obj);
  if (env->GetArrayLength(stats) < 2) {
    env->DeleteLocalRef(stats);
    return;
  }
  jlong values[2];
  env->GetLongArrayRegion(stats, 0, 2, values);
  env->DeleteLocalRef(stats);
  status = JniUtil::GetJniExceptionMsg(env, false);
  if (!status.ok()) {
    LOG(WARNING) << "Failed to read Paimon JNI scan profile stats for table "
                 << table_name_ << ": " << status.GetDetail();
    return;
  }
  COUNTER_SET(num_rows_counter_, values[0]);
  COUNTER_SET(peak_offheap_bytes_counter_, values[1]);
}

void PaimonJniScanner::Close(RuntimeState* state) {
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env != nullptr) {
    if (j_jni_scanner_ != nullptr) {
      // Read rows and peak off-heap before close() releases the Arrow allocator.
      UpdateProfileStats(env);
      /// Call close method to free resources of java PaimonJniScanner.
      env->CallObjectMethod(j_jni_scanner_, paimon_jni_scanner_close_);
      env->DeleteGlobalRef(j_jni_scanner_);
      j_jni_scanner_ = nullptr;
    }
  }
  OffheapTrackFree();
  if (arrow_batch_mem_tracker_ != nullptr) {
    arrow_batch_mem_tracker_->Close();
  }
}

string PaimonJniScanner::DebugString() {
  std::stringstream out;
  out << "PaimonJniScanner: [ Paimon table name: " << table_name_ << "; ";
  out << tuple_desc_->DebugString() << "]";
  return out.str();
}

Status PaimonJniScanner::Prepare(RuntimeState * state) {
  if (JniUtil::GetJNIEnv() == nullptr) return Status("Failed to get/create JVM");
  RETURN_IF_ERROR(PaimonScannerBase::Prepare(state));
  RuntimeProfile* profile = scan_node_.runtime_profile();
  create_reader_timer_ = ADD_TIMER(profile, "PaimonJniCreateReaderTime");
  read_timer_ = ADD_TIMER(profile, "PaimonJniReadTime");
  num_splits_counter_ = ADD_COUNTER(profile, "PaimonJniSplits", TUnit::UNIT);
  num_batches_counter_ = ADD_COUNTER(profile, "PaimonJniBatchesRead", TUnit::UNIT);
  num_rows_counter_ = ADD_COUNTER(profile, "PaimonJniRows", TUnit::UNIT);
  peak_offheap_bytes_counter_ =
      ADD_COUNTER(profile, "PaimonJniPeakOffHeapBytes", TUnit::BYTES);
  arrow_batch_mem_tracker_.reset(
      new MemTracker(-1, "Arrow Batch", scan_node_.mem_tracker(), false));
 /// Construct the jni scan param, the param will be used in PaimonJniScanner.
  const TPaimonScanNode& paimon_scan_node = scan_node_.scan_node_;
  DCHECK(paimon_scan_node.paimon_scan_type == TPaimonScanType::PAIMON_SCAN_JNI);
  DCHECK(paimon_scan_node.__isset.jni_scan_setting);
  const TPaimonJNIScanSetting& paimon_jni_scan_setting =
      paimon_scan_node.jni_scan_setting;
  paimon_jni_scan_param_.__set_paimon_table_obj(
      paimon_jni_scan_setting.paimon_table_obj);
  if (paimon_jni_scan_setting.__isset.paimon_read_filters) {
    paimon_jni_scan_param_.__set_paimon_read_filters(
        paimon_jni_scan_setting.paimon_read_filters);
  }
  /// update projection id, will get the top-level field ids of each tuple.

  paimon_jni_scan_param_.__set_projection(project_field_ids_);
  paimon_jni_scan_param_.__set_read_row_kind(read_row_kind_);
  paimon_jni_scan_param_.__set_mem_limit_bytes(
      arrow_batch_mem_tracker_->GetLowestLimit(MemLimit::HARD));
  paimon_jni_scan_param_.__set_batch_size(state->batch_size());
  paimon_jni_scan_param_.__set_fragment_id(state->fragment_instance_id());
  // Sentinel field id for __paimon_search_score (see PaimonSearchSpec in FE).
  static const int32_t PAIMON_SEARCH_SCORE_FIELD_ID = -999;
  bool emit_search_score = false;
  for (int32_t field_id : project_field_ids_) {
    if (field_id == PAIMON_SEARCH_SCORE_FIELD_ID) {
      emit_search_score = true;
      break;
    }
  }
  paimon_jni_scan_param_.__set_emit_search_score(emit_search_score);
  if (paimon_scan_node.__isset.pushed_limit) {
    paimon_jni_scan_param_.__set_limit(paimon_scan_node.pushed_limit);
  }
  if (paimon_scan_node.__isset.topn) {
    paimon_jni_scan_param_.__set_topn(paimon_scan_node.topn);
  }
  std::vector<std::string> scan_range_vector;
  for (const ScanRangeParamsPB* params : scan_node_.surviving_scan_ranges()) {
    DCHECK(params->scan_range().has_paimon_split());
    const std::string& split = params->scan_range().paimon_split();
    scan_range_vector.push_back(split);
  }
  paimon_jni_scan_param_.__set_splits(scan_range_vector);
  COUNTER_SET(num_splits_counter_, static_cast<int64_t>(scan_range_vector.size()));
  /// serialize the jni scan param to binary.
  impala::ThriftSerializer serializer(false);
  RETURN_IF_ERROR(serializer.SerializeToString<TPaimonJniScanParam>(
      &paimon_jni_scan_param_, &paimon_jni_scan_param_serialized_));
  return Status::OK();
}

} // namespace impala
