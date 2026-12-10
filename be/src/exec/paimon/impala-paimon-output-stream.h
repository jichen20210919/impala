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

#include <cstdint>
#include <string>

#include <paimon/fs/file_system.h>

#include "common/hdfs.h"

namespace impala {

/// paimon::OutputStream backed by libhdfs. Used by the native Paimon table sink.
class ImpalaPaimonOutputStream : public paimon::OutputStream {
 public:
  ImpalaPaimonOutputStream(hdfsFS fs, hdfsFile file, std::string path);
  ~ImpalaPaimonOutputStream() override;

  paimon::Result<int64_t> Write(const char* buffer, int64_t size) override;
  paimon::Status Flush() override;
  paimon::Result<int64_t> GetPos() const override;
  paimon::Result<std::string> GetUri() const override;
  paimon::Status Close() override;

 private:
  hdfsFS fs_;
  hdfsFile file_;
  std::string path_;
  int64_t pos_ = 0;
  bool closed_ = false;
};

} // namespace impala
