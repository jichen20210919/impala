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

#include "exec/paimon/impala-paimon-file-system.h"

#include <algorithm>
#include <cerrno>
#include <fcntl.h>

#include "common/status.h"
#include "exec/paimon/impala-paimon-input-stream.h"
#include "exec/paimon/impala-paimon-output-stream.h"
#include "exec/paimon/paimon-async-read-completer.h"
#include "exec/paimon/paimon-native-util.h"
#include "runtime/hdfs-fs-cache.h"
#include "runtime/io/request-context.h"
#include "util/hdfs-util.h"

#include "common/names.h"

using impala::io::BufferDescriptor;
using impala::io::BufferOpts;
using impala::io::RequestContext;
using impala::io::ScanRange;

namespace impala {

namespace {

/// libhdfs reports modification times in seconds.
int64_t ToMtimeMs(tTime last_mod_secs) {
  return std::max<int64_t>(1, static_cast<int64_t>(last_mod_secs) * 1000);
}

/// Converts the libhdfs entry 'info' to a paimon file status for 'path'.
paimon::FileStatus ToFileStatus(const string& path, const hdfsFileInfo& info) {
  return paimon::FileStatus(path, info.mSize, info.mKind == kObjectKindDirectory,
      ToMtimeMs(info.mLastMod));
}

} // namespace

ImpalaPaimonFileSystem::ImpalaPaimonFileSystem(RequestContext* reader_context,
    int cache_options, PaimonAsyncReadCompleter* async_completer)
  : reader_context_(reader_context),
    cache_options_(cache_options),
    async_completer_(async_completer) {
  DCHECK(reader_context_ != nullptr);
  DCHECK(async_completer_ != nullptr);
  DCHECK_EQ(cache_options_ & BufferOpts::USE_HDFS_CACHE, 0);
}

ImpalaPaimonFileSystem::ImpalaPaimonFileSystem()
  : reader_context_(nullptr), cache_options_(0), async_completer_(nullptr) {}

bool ImpalaPaimonFileSystem::PathInfoCache::Lookup(
    const string& path, PathInfo* info) const {
  lock_guard<mutex> l(lock_);
  auto it = entries_.find(path);
  if (it == entries_.end()) return false;
  *info = it->second;
  return true;
}

void ImpalaPaimonFileSystem::PathInfoCache::Insert(
    const string& path, const PathInfo& info) {
  lock_guard<mutex> l(lock_);
  entries_.emplace(path, info);
}

paimon::Status ImpalaPaimonFileSystem::GetConnection(const string& path, hdfsFS* fs) {
  Status status = HdfsFsCache::instance()->GetConnection(path, fs);
  if (!status.ok()) return ToPaimonStatus(status);
  return paimon::Status::OK();
}

paimon::Status ImpalaPaimonFileSystem::GetPathInfo(
    const string& path, PathInfo* info) const {
  if (path_cache_.Lookup(path, info)) return paimon::Status::OK();
  PathInfo result;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &result.fs));
  hdfsFileInfo* file_info = hdfsGetPathInfo(result.fs, path.c_str());
  if (file_info == nullptr) {
    if (errno == ENOENT) return paimon::Status::NotExist("Path not found: ", path);
    return paimon::Status::IOError(GetHdfsErrorMsg("Failed to get file info ", path));
  }
  paimon::FileStatus status = ToFileStatus(path, *file_info);
  result.is_dir = status.IsDir();
  result.length = status.GetLen();
  result.mtime_ms = status.GetModificationTime();
  hdfsFreeFileInfo(file_info, 1);
  // Only files are cached; directories may gain entries while the scan runs.
  if (!result.is_dir) path_cache_.Insert(path, result);
  *info = result;
  return paimon::Status::OK();
}

paimon::Result<unique_ptr<paimon::InputStream>> ImpalaPaimonFileSystem::Open(
    const string& path) const {
  if (reader_context_ == nullptr || async_completer_ == nullptr) {
    return paimon::Status::Invalid(
        "ImpalaPaimonFileSystem Open requires a reader context");
  }
  PathInfo info;
  PAIMON_RETURN_NOT_OK(GetPathInfo(path, &info));
  if (info.is_dir) return paimon::Status::Invalid("Cannot open directory ", path);
  return unique_ptr<paimon::InputStream>(
      new ImpalaPaimonInputStream(reader_context_, path, info.fs, info.length,
          info.mtime_ms, cache_options_, async_completer_));
}

paimon::Result<unique_ptr<paimon::OutputStream>> ImpalaPaimonFileSystem::Create(
    const string& path, bool overwrite) const {
  hdfsFS fs = nullptr;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &fs));
  int flags = O_WRONLY;
  if (!overwrite) flags |= O_EXCL;
  hdfsFile file = hdfsOpenFile(fs, path.c_str(), flags, 0, 0, 0);
  if (file == nullptr) {
    return paimon::Status::IOError(
        GetHdfsErrorMsg("Failed to create file ", path));
  }
  return unique_ptr<paimon::OutputStream>(
      new ImpalaPaimonOutputStream(fs, file, path));
}

paimon::Status ImpalaPaimonFileSystem::Mkdirs(const string& path) const {
  hdfsFS fs = nullptr;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &fs));
  if (hdfsCreateDirectory(fs, path.c_str()) != 0) {
    // Idempotent mkdir: succeed if the directory already exists.
    hdfsFileInfo* info = hdfsGetPathInfo(fs, path.c_str());
    if (info != nullptr) {
      bool is_dir = info->mKind == kObjectKindDirectory;
      hdfsFreeFileInfo(info, 1);
      if (is_dir) return paimon::Status::OK();
    }
    return paimon::Status::IOError(
        GetHdfsErrorMsg("Failed to create directory ", path));
  }
  return paimon::Status::OK();
}

paimon::Status ImpalaPaimonFileSystem::Rename(
    const string& src, const string& dst) const {
  hdfsFS fs = nullptr;
  PAIMON_RETURN_NOT_OK(GetConnection(src, &fs));
  if (hdfsRename(fs, src.c_str(), dst.c_str()) != 0) {
    return paimon::Status::IOError(
        GetHdfsErrorMsg("Failed to rename ", src + " to " + dst));
  }
  return paimon::Status::OK();
}

paimon::Status ImpalaPaimonFileSystem::Delete(const string& path, bool recursive) const {
  hdfsFS fs = nullptr;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &fs));
  if (hdfsDelete(fs, path.c_str(), recursive ? 1 : 0) != 0) {
    if (errno == ENOENT) return paimon::Status::OK();
    return paimon::Status::IOError(
        GetHdfsErrorMsg("Failed to delete ", path));
  }
  return paimon::Status::OK();
}

paimon::Result<paimon::FileStatus> ImpalaPaimonFileSystem::GetFileStatus(
    const string& path) const {
  PathInfo info;
  PAIMON_RETURN_NOT_OK(GetPathInfo(path, &info));
  return paimon::FileStatus(path, info.length, info.is_dir, info.mtime_ms);
}

paimon::Status ImpalaPaimonFileSystem::ListDir(const string& directory,
    vector<paimon::BasicFileStatus>* file_status_list) const {
  vector<paimon::FileStatus> statuses;
  PAIMON_RETURN_NOT_OK(ListFileStatus(directory, &statuses));
  for (const auto& status : statuses) {
    file_status_list->emplace_back(status.GetPath(), status.IsDir());
  }
  return paimon::Status::OK();
}

paimon::Status ImpalaPaimonFileSystem::ListFileStatus(const string& path,
    vector<paimon::FileStatus>* file_status_list) const {
  hdfsFS fs;
  PAIMON_RETURN_NOT_OK(GetConnection(path, &fs));
  int num_entries = 0;
  errno = 0;
  hdfsFileInfo* entries = hdfsListDirectory(fs, path.c_str(), &num_entries);
  if (entries == nullptr) {
    // libhdfs returns nullptr with errno 0 for an empty directory.
    if (errno == 0) return paimon::Status::OK();
    if (errno == ENOENT) return paimon::Status::NotExist("Path not found: ", path);
    return paimon::Status::IOError(GetHdfsErrorMsg("Failed to list directory ", path));
  }
  for (int i = 0; i < num_entries; ++i) {
    file_status_list->push_back(ToFileStatus(string(entries[i].mName), entries[i]));
  }
  hdfsFreeFileInfo(entries, num_entries);
  return paimon::Status::OK();
}

paimon::Result<bool> ImpalaPaimonFileSystem::Exists(const string& path) const {
  PathInfo info;
  paimon::Status status = GetPathInfo(path, &info);
  if (status.ok()) return true;
  if (status.IsNotExist()) return false;
  return status;
}

} // namespace impala
