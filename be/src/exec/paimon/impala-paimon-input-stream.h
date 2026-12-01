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
#include <functional>
#include <memory>
#include <string>

#include <paimon/fs/file_system.h>

#include "common/hdfs.h"
#include "common/object-pool.h"

namespace impala {

class PaimonAsyncReadCompleter;

namespace io {
class RequestContext;
class ScanRange;
}

/// paimon::InputStream that reads each requested byte range with an IoMgr scan range
/// that reads directly into the caller's buffer, so reads benefit from the data cache.
///
/// Sync Read() / Read(offset) block in ScanRange::GetNext(). ReadAsync() starts the
/// range without blocking and completes via 'async_completer'.
///
/// 'reader_context' and 'async_completer' must outlive the stream. Drain
/// 'async_completer' before destroying the stream so in-flight GetNext() calls finish.
class ImpalaPaimonInputStream : public paimon::InputStream {
 public:
  /// 'cache_options' is a combination of io::BufferOpts caching flags.
  /// 'async_completer' may be null only when ReadAsync() is never called.
  ImpalaPaimonInputStream(io::RequestContext* reader_context, std::string path,
      hdfsFS fs, int64_t length, int64_t mtime_ms, int cache_options,
      PaimonAsyncReadCompleter* async_completer);
  ~ImpalaPaimonInputStream() override;

  paimon::Status Seek(int64_t offset, paimon::SeekOrigin origin) override;
  paimon::Result<int64_t> GetPos() const override { return pos_; }
  paimon::Result<int64_t> Read(char* buffer, int64_t size) override;
  paimon::Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override;
  void ReadAsync(char* buffer, int64_t size, int64_t offset,
      std::function<void(paimon::Status)>&& callback) override;
  paimon::Result<std::string> GetUri() const override { return path_; }
  paimon::Result<int64_t> Length() const override { return length_; }
  paimon::Status Close() override { return paimon::Status::OK(); }

 private:
  /// Returns the number of bytes to read for a request of 'size' bytes at 'offset',
  /// which is smaller than 'size' only at the end of the file, or an error if the
  /// request is invalid.
  paimon::Result<int64_t> ValidateRead(int64_t size, int64_t offset) const;

  /// Allocates and starts a scan range that reads 'len' bytes at 'offset' into
  /// 'buffer'. On success returns the range; the caller must GetNext() it.
  paimon::Result<io::ScanRange*> StartRead(
      char* buffer, int64_t len, int64_t offset);

  /// Reads exactly 'len' bytes at 'offset' into 'buffer' through the IoMgr.
  paimon::Status IssueRead(char* buffer, int64_t len, int64_t offset);

  /// Reads up to 'size' bytes at 'offset'. Returns the number of bytes read.
  paimon::Result<int64_t> ReadAt(char* buffer, int64_t size, int64_t offset);

  io::RequestContext* const reader_context_;
  const std::string path_;
  const hdfsFS fs_;
  const int64_t length_;
  const int64_t mtime_ms_;
  const int cache_options_;
  PaimonAsyncReadCompleter* const async_completer_;
  int64_t pos_ = 0;
  /// Owns the scan ranges issued by this stream. Released when the stream is destroyed.
  ObjectPool range_pool_;
};

} // namespace impala
