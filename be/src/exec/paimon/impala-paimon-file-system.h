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
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include <paimon/fs/file_system.h>

#include "common/hdfs.h"

namespace impala {

class PaimonAsyncReadCompleter;

namespace io {
class RequestContext;
}

/// paimon::FileSystem implementation used by native Paimon scan and write.
/// Reads go through the Impala IoMgr when 'reader_context' is set. File metadata and
/// writes use libhdfs. Write-only construction (null reader/completer) is used by the
/// native table sink.
///
/// Thread-safe. When non-null, 'reader_context' and 'async_completer' must outlive this
/// object and every stream it opens. Drain 'async_completer' before destroying streams.
class ImpalaPaimonFileSystem : public paimon::FileSystem {
 public:
  /// 'cache_options' is a combination of io::BufferOpts caching flags applied to every
  /// read. It must not include USE_HDFS_CACHE, since reads use client buffers.
  /// 'async_completer' completes ReadAsync() without blocking the caller.
  ImpalaPaimonFileSystem(io::RequestContext* reader_context, int cache_options,
      PaimonAsyncReadCompleter* async_completer);

  /// Write-oriented constructor: Open() is unsupported; Create/Mkdirs/Rename/Delete use
  /// libhdfs only.
  ImpalaPaimonFileSystem();

  paimon::Result<std::unique_ptr<paimon::InputStream>> Open(
      const std::string& path) const override;
  paimon::Result<std::unique_ptr<paimon::OutputStream>> Create(
      const std::string& path, bool overwrite) const override;
  paimon::Status Mkdirs(const std::string& path) const override;
  paimon::Status Rename(const std::string& src, const std::string& dst) const override;
  paimon::Status Delete(const std::string& path, bool recursive) const override;
  paimon::Result<paimon::FileStatus> GetFileStatus(
      const std::string& path) const override;
  paimon::Status ListDir(const std::string& directory,
      std::vector<paimon::BasicFileStatus>* file_status_list) const override;
  paimon::Status ListFileStatus(const std::string& path,
      std::vector<paimon::FileStatus>* file_status_list) const override;
  paimon::Result<bool> Exists(const std::string& path) const override;

 private:
  struct PathInfo {
    hdfsFS fs = nullptr;
    bool is_dir = false;
    int64_t length = 0;
    /// Modification time in milliseconds. Always > 0, as required by io::ScanRange.
    int64_t mtime_ms = 1;
  };

  /// Returns the metadata of 'path', from the cache or from libhdfs. Returns a
  /// NotExist status if the path doesn't exist.
  paimon::Status GetPathInfo(const std::string& path, PathInfo* info) const;

  /// Returns the libhdfs connection for 'path'.
  static paimon::Status GetConnection(const std::string& path, hdfsFS* fs);

  /// Thread-safe cache of file metadata, keyed by path.
  class PathInfoCache {
   public:
    /// Copies the cached info of 'path' to 'info' and returns true if present.
    bool Lookup(const std::string& path, PathInfo* info) const;
    void Insert(const std::string& path, const PathInfo& info);

   private:
    mutable std::mutex lock_;
    std::unordered_map<std::string, PathInfo> entries_;
  };

  io::RequestContext* const reader_context_;
  const int cache_options_;
  PaimonAsyncReadCompleter* const async_completer_;
  mutable PathInfoCache path_cache_;
};

} // namespace impala
