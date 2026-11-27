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

#include "common/status.h"

#include <jni.h>
#include <string>
#include <unordered_set>

namespace impala {

/// JNI bridge to org.apache.impala.util.paimon.PaimonBucketPruner.
class PaimonBucketPruner {
 public:
  /// Registers global refs for the Java class and static method. Called once at startup.
  static void InitJvm();

  /// Maps thrift-serialized IN_LIST values to bucket ids that may contain them.
  static Status AllowedBuckets(const std::string& table_obj, int bucket_key_field_index,
      int num_buckets, const std::string& values_thrift,
      std::unordered_set<int32_t>* allowed_buckets);
};

} // namespace impala