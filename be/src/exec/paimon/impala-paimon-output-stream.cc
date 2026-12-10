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

#include "exec/paimon/impala-paimon-output-stream.h"

#include "exec/paimon/paimon-native-util.h"
#include "util/hdfs-util.h"

#include "common/names.h"

namespace impala {

ImpalaPaimonOutputStream::ImpalaPaimonOutputStream(
    hdfsFS fs, hdfsFile file, string path)
  : fs_(fs), file_(file), path_(std::move(path)) {
  DCHECK(fs_ != nullptr);
  DCHECK(file_ != nullptr);
}

ImpalaPaimonOutputStream::~ImpalaPaimonOutputStream() {
  if (!closed_ && file_ != nullptr) {
    hdfsCloseFile(fs_, file_);
    file_ = nullptr;
  }
}

paimon::Result<int64_t> ImpalaPaimonOutputStream::Write(
    const char* buffer, int64_t size) {
  if (closed_) return paimon::Status::Invalid("Write on closed stream: ", path_);
  if (size < 0) return paimon::Status::Invalid("Negative write size");
  if (size == 0) return 0;
  tSize written = hdfsWrite(fs_, file_, buffer, static_cast<tSize>(size));
  if (written < 0) {
    return paimon::Status::IOError(
        GetHdfsErrorMsg("Failed to write ", path_));
  }
  pos_ += written;
  return static_cast<int64_t>(written);
}

paimon::Status ImpalaPaimonOutputStream::Flush() {
  if (closed_) return paimon::Status::Invalid("Flush on closed stream: ", path_);
  if (hdfsFlush(fs_, file_) != 0) {
    return paimon::Status::IOError(
        GetHdfsErrorMsg("Failed to flush ", path_));
  }
  return paimon::Status::OK();
}

paimon::Result<int64_t> ImpalaPaimonOutputStream::GetPos() const {
  if (closed_) return paimon::Status::Invalid("GetPos on closed stream: ", path_);
  return pos_;
}

paimon::Result<string> ImpalaPaimonOutputStream::GetUri() const {
  return path_;
}

paimon::Status ImpalaPaimonOutputStream::Close() {
  if (closed_) return paimon::Status::OK();
  closed_ = true;
  if (file_ != nullptr) {
    int rc = hdfsCloseFile(fs_, file_);
    file_ = nullptr;
    if (rc != 0) {
      return paimon::Status::IOError(
          GetHdfsErrorMsg("Failed to close ", path_));
    }
  }
  return paimon::Status::OK();
}

} // namespace impala
