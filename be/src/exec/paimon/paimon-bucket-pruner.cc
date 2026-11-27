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

#include "exec/paimon/paimon-bucket-pruner.h"

#include "util/jni-util.h"

#include "common/names.h"

namespace impala {

namespace {

jclass paimon_bucket_pruner_cl_ = nullptr;
jmethodID allowed_buckets_method_ = nullptr;

} // namespace

void PaimonBucketPruner::InitJvm() {
  JNIEnv* env = JniUtil::GetJNIEnv();
  jclass local_cl = env->FindClass("org/apache/impala/util/paimon/PaimonBucketPruner");
  ABORT_IF_EXC(env);
  paimon_bucket_pruner_cl_ = reinterpret_cast<jclass>(env->NewGlobalRef(local_cl));
  env->DeleteLocalRef(local_cl);
  ABORT_IF_EXC(env);
  JniMethodDescriptor desc = {"allowedBuckets", "([BII[B)[I", &allowed_buckets_method_};
  ABORT_IF_ERROR(
      JniUtil::LoadStaticJniMethod(env, paimon_bucket_pruner_cl_, &desc));
}

Status PaimonBucketPruner::AllowedBuckets(const std::string& table_obj,
    int bucket_key_field_index, int num_buckets, const std::string& values_thrift,
    std::unordered_set<int32_t>* allowed_buckets) {
  DCHECK(allowed_buckets != nullptr);
  allowed_buckets->clear();
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env == nullptr) return Status("Failed to get/create JVM");
  if (paimon_bucket_pruner_cl_ == nullptr) InitJvm();

  jbyteArray j_table = env->NewByteArray(table_obj.size());
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(j_table, 0, table_obj.size(),
      reinterpret_cast<const jbyte*>(table_obj.data()));
  RETURN_ERROR_IF_EXC(env);

  jbyteArray j_values = env->NewByteArray(values_thrift.size());
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(j_values, 0, values_thrift.size(),
      reinterpret_cast<const jbyte*>(values_thrift.data()));
  RETURN_ERROR_IF_EXC(env);

  jintArray j_result = static_cast<jintArray>(env->CallStaticObjectMethod(
      paimon_bucket_pruner_cl_, allowed_buckets_method_, j_table,
      bucket_key_field_index, num_buckets, j_values));
  RETURN_ERROR_IF_EXC(env);
  env->DeleteLocalRef(j_table);
  env->DeleteLocalRef(j_values);

  if (j_result == nullptr) {
    return Status("PaimonBucketPruner.allowedBuckets returned null");
  }
  const jsize len = env->GetArrayLength(j_result);
  if (len > 0) {
    std::vector<jint> buckets(len);
    env->GetIntArrayRegion(j_result, 0, len, buckets.data());
    RETURN_ERROR_IF_EXC(env);
    for (jint b : buckets) allowed_buckets->insert(static_cast<int32_t>(b));
  }
  env->DeleteLocalRef(j_result);
  return Status::OK();
}

} // namespace impala