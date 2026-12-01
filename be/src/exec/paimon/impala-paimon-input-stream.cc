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

#include "exec/paimon/impala-paimon-input-stream.h"

#include <algorithm>

#include "exec/paimon/paimon-async-read-completer.h"
#include "exec/paimon/paimon-native-util.h"
#include "runtime/io/request-context.h"
#include "runtime/io/request-ranges.h"

#include "common/names.h"

using impala::io::BufferOpts;
using impala::io::RequestContext;
using impala::io::ScanRange;

namespace impala {

ImpalaPaimonInputStream::ImpalaPaimonInputStream(RequestContext* reader_context,
    string path, hdfsFS fs, int64_t length, int64_t mtime_ms, int cache_options,
    PaimonAsyncReadCompleter* async_completer)
  : reader_context_(reader_context),
    path_(std::move(path)),
    fs_(fs),
    length_(length),
    mtime_ms_(mtime_ms),
    cache_options_(cache_options),
    async_completer_(async_completer) {}

ImpalaPaimonInputStream::~ImpalaPaimonInputStream() { range_pool_.Clear(); }

paimon::Status ImpalaPaimonInputStream::Seek(
    int64_t offset, paimon::SeekOrigin origin) {
  int64_t new_pos;
  switch (origin) {
    case paimon::FS_SEEK_SET: new_pos = offset; break;
    case paimon::FS_SEEK_CUR: new_pos = pos_ + offset; break;
    case paimon::FS_SEEK_END: new_pos = length_ + offset; break;
    default: return paimon::Status::Invalid("Invalid seek origin for ", path_);
  }
  if (new_pos < 0 || new_pos > length_) {
    return paimon::Status::Invalid("Seek to ", new_pos, " out of bounds for ", path_,
        " of length ", length_);
  }
  pos_ = new_pos;
  return paimon::Status::OK();
}

paimon::Result<int64_t> ImpalaPaimonInputStream::Read(char* buffer, int64_t size) {
  paimon::Result<int64_t> bytes_read = ReadAt(buffer, size, pos_);
  if (bytes_read.ok()) pos_ += bytes_read.value();
  return bytes_read;
}

paimon::Result<int64_t> ImpalaPaimonInputStream::Read(
    char* buffer, int64_t size, int64_t offset) {
  return ReadAt(buffer, size, offset);
}

void ImpalaPaimonInputStream::ReadAsync(char* buffer, int64_t size, int64_t offset,
    std::function<void(paimon::Status)>&& callback) {
  DCHECK(async_completer_ != nullptr);
  paimon::Result<int64_t> len = ValidateRead(size, offset);
  if (!len.ok()) {
    callback(len.status());
    return;
  }
  if (len.value() == 0) {
    callback(paimon::Status::OK());
    return;
  }
  paimon::Result<ScanRange*> range = StartRead(buffer, len.value(), offset);
  if (!range.ok()) {
    callback(range.status());
    return;
  }
  PaimonAsyncReadCompleter::Request request;
  request.range = range.value();
  request.expected_len = len.value();
  request.path = path_;
  request.callback = std::move(callback);
  if (!async_completer_->Offer(request)) {
    // The scanner is closing and the pool is shut down. Finish on this thread so the
    // range is not left in flight without a GetNext() consumer.
    PaimonAsyncReadCompleter::Complete(request);
  }
}

paimon::Result<int64_t> ImpalaPaimonInputStream::ValidateRead(
    int64_t size, int64_t offset) const {
  if (size < 0 || offset < 0 || offset > length_) {
    return paimon::Status::Invalid("Invalid read of ", size, " bytes at offset ", offset,
        " of ", path_, " with length ", length_);
  }
  return std::min(size, length_ - offset);
}

paimon::Result<ScanRange*> ImpalaPaimonInputStream::StartRead(
    char* buffer, int64_t len, int64_t offset) {
  ScanRange* range = ScanRange::AllocateScanRange(&range_pool_,
      ScanRange::FileInfo{path_.c_str(), fs_, mtime_ms_}, len, offset, {}, nullptr,
      /*disk_id=*/-1, /*expected_local=*/false,
      BufferOpts::ReadInto(reinterpret_cast<uint8_t*>(buffer), len, cache_options_));
  bool needs_buffers;
  Status status = reader_context_->StartScanRange(range, &needs_buffers);
  DCHECK(!status.ok() || !needs_buffers) << "Already provided a buffer";
  if (!status.ok()) return ToPaimonStatus(status);
  return range;
}

paimon::Status ImpalaPaimonInputStream::IssueRead(
    char* buffer, int64_t len, int64_t offset) {
  paimon::Result<ScanRange*> range = StartRead(buffer, len, offset);
  if (!range.ok()) return range.status();
  PaimonAsyncReadCompleter::Request request;
  request.range = range.value();
  request.expected_len = len;
  request.path = path_;
  paimon::Status result = paimon::Status::OK();
  request.callback = [&result](paimon::Status status) { result = std::move(status); };
  PaimonAsyncReadCompleter::Complete(request);
  return result;
}

paimon::Result<int64_t> ImpalaPaimonInputStream::ReadAt(
    char* buffer, int64_t size, int64_t offset) {
  paimon::Result<int64_t> len = ValidateRead(size, offset);
  if (!len.ok()) return len;
  if (len.value() == 0) return static_cast<int64_t>(0);
  PAIMON_RETURN_NOT_OK(IssueRead(buffer, len.value(), offset));
  return len.value();
}

} // namespace impala
