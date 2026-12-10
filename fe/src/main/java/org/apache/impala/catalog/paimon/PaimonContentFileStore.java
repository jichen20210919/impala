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

package org.apache.impala.catalog.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.thrift.THash128;
import org.apache.impala.thrift.THdfsFileDesc;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonContentFileStore;
import org.apache.impala.util.Hash128;
import org.apache.impala.util.IcebergUtil;
import org.apache.impala.util.ListMap;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Catalog-cached Paimon data-file descriptors. Planning looks files up by
 * canonical path instead of reloading block locations per query.
 */
public class PaimonContentFileStore {
  private static final class EncodedFileDescriptor {
    final byte[] fileDesc_;
    final byte[] splitMetadata_;
    final byte[] deletionVector_;
    final String canonicalPath_;
    final HdfsFileFormat format_;
    final long schemaId_;
    final long rowCount_;

    EncodedFileDescriptor(byte[] fileDesc, byte[] splitMetadata, byte[] deletionVector,
        String canonicalPath, HdfsFileFormat format, long schemaId, long rowCount) {
      fileDesc_ = Preconditions.checkNotNull(fileDesc);
      splitMetadata_ = Preconditions.checkNotNull(splitMetadata);
      deletionVector_ = deletionVector;
      canonicalPath_ = Preconditions.checkNotNull(canonicalPath);
      format_ = Preconditions.checkNotNull(format);
      schemaId_ = schemaId;
      rowCount_ = rowCount;
    }
  }

  private final Map<Hash128, EncodedFileDescriptor> dataFiles_ = new HashMap<>();
  private final List<EncodedFileDescriptor> dataFileList_ = new ArrayList<>();
  // Time-travel / branch misses may stash on-demand loads without mutating the
  // catalogd snapshot store shared by other queries.
  private final Map<Hash128, EncodedFileDescriptor> oldFileDescMap_ =
      new ConcurrentHashMap<>();
  private boolean hasAvro_ = false;
  private boolean hasOrc_ = false;
  private boolean hasParquet_ = false;
  private Set<String> missingFiles_ = Collections.emptySet();

  public PaimonContentFileStore() {}

  public PaimonContentFileStore(List<PaimonFileDescriptor> files) {
    Preconditions.checkNotNull(files);
    for (PaimonFileDescriptor file : files) {
      add(file);
    }
  }

  public void add(PaimonFileDescriptor file) {
    Preconditions.checkNotNull(file);
    EncodedFileDescriptor encoded = encode(file);
    Hash128 pathHash = pathHash(file.canonicalPath());
    if (dataFiles_.put(pathHash, encoded) == null) {
      dataFileList_.add(encoded);
    }
    updateFormatFlags(file.fileFormat());
  }

  /**
   * Stashes an on-demand descriptor for a path that was not in the catalog
   * snapshot (for example time travel). Does not change format flags.
   */
  public void putOld(PaimonFileDescriptor file) {
    Preconditions.checkNotNull(file);
    oldFileDescMap_.put(pathHash(file.canonicalPath()), encode(file));
  }

  public PaimonFileDescriptor getByPath(String canonicalPath) {
    Hash128 pathHash = pathHash(canonicalPath);
    EncodedFileDescriptor encoded = dataFiles_.get(pathHash);
    if (encoded == null) encoded = oldFileDescMap_.get(pathHash);
    return encoded == null ? null : decode(encoded);
  }

  public PaimonFileDescriptor getByHash(Hash128 pathHash) {
    EncodedFileDescriptor encoded = dataFiles_.get(pathHash);
    if (encoded == null) encoded = oldFileDescMap_.get(pathHash);
    return encoded == null ? null : decode(encoded);
  }

  public List<PaimonFileDescriptor> getAllFiles() {
    return Lists.transform(dataFileList_, PaimonContentFileStore::decode);
  }

  public long getNumFiles() { return dataFileList_.size(); }

  public boolean hasAvro() { return hasAvro_; }

  public boolean hasOrc() { return hasOrc_; }

  public boolean hasParquet() { return hasParquet_; }

  public boolean hasMissingFile() { return !missingFiles_.isEmpty(); }

  public Set<String> getMissingFiles() { return missingFiles_; }

  public void setMissingFiles(Set<String> missingFiles) {
    missingFiles_ = missingFiles == null ? Collections.emptySet() :
        Collections.unmodifiableSet(new HashSet<>(missingFiles));
  }

  /**
   * Shares immutable snapshot maps; mutable time-travel cache is empty.
   */
  public PaimonContentFileStore cloneWithoutMutables() {
    PaimonContentFileStore ret = new PaimonContentFileStore();
    ret.dataFiles_.putAll(dataFiles_);
    ret.dataFileList_.addAll(dataFileList_);
    ret.hasAvro_ = hasAvro_;
    ret.hasOrc_ = hasOrc_;
    ret.hasParquet_ = hasParquet_;
    ret.missingFiles_ = missingFiles_;
    return ret;
  }

  public TPaimonContentFileStore toThrift() {
    return toThrift(/* networkAddresses */ null);
  }

  public TPaimonContentFileStore toThrift(List<TNetworkAddress> networkAddresses) {
    TPaimonContentFileStore ret = new TPaimonContentFileStore();
    Map<THash128, THdfsFileDesc> map = new HashMap<>();
    for (Map.Entry<Hash128, EncodedFileDescriptor> entry : dataFiles_.entrySet()) {
      map.put(entry.getKey().toThrift(), decode(entry.getValue()).toThrift());
    }
    if (!map.isEmpty()) ret.setPath_hash_to_data_file(map);
    ret.setHas_avro(hasAvro_);
    ret.setHas_orc(hasOrc_);
    ret.setHas_parquet(hasParquet_);
    ret.setMissing_files(new ArrayList<>(missingFiles_));
    if (networkAddresses != null && !networkAddresses.isEmpty()) {
      ret.setNetwork_addresses(networkAddresses);
    }
    return ret;
  }

  public TPaimonContentFileStore toThriftPartial(long startOffset, long maxFiles) {
    TPaimonContentFileStore ret = new TPaimonContentFileStore();
    if (startOffset < dataFileList_.size() && maxFiles > 0) {
      long end = Math.min(startOffset + maxFiles, dataFileList_.size());
      Map<THash128, THdfsFileDesc> map = new HashMap<>();
      // Rebuild path hashes for the requested slice.
      Map<EncodedFileDescriptor, Hash128> reverse = new HashMap<>();
      for (Map.Entry<Hash128, EncodedFileDescriptor> e : dataFiles_.entrySet()) {
        reverse.put(e.getValue(), e.getKey());
      }
      for (int i = (int) startOffset; i < end; ++i) {
        EncodedFileDescriptor encoded = dataFileList_.get(i);
        Hash128 pathHash = reverse.get(encoded);
        Preconditions.checkNotNull(pathHash);
        map.put(pathHash.toThrift(), decode(encoded).toThrift());
      }
      if (!map.isEmpty()) ret.setPath_hash_to_data_file(map);
    }
    if (startOffset == 0) {
      ret.setHas_avro(hasAvro_);
      ret.setHas_orc(hasOrc_);
      ret.setHas_parquet(hasParquet_);
      ret.setMissing_files(new ArrayList<>(missingFiles_));
    }
    return ret;
  }

  public static PaimonContentFileStore fromThrift(TPaimonContentFileStore tFileStore,
      List<TNetworkAddress> networkAddresses, ListMap<TNetworkAddress> hostIndex) {
    PaimonContentFileStore ret = new PaimonContentFileStore();
    if (tFileStore == null) return ret;
    if (tFileStore.isSetPath_hash_to_data_file()) {
      for (Map.Entry<THash128, THdfsFileDesc> entry :
          tFileStore.getPath_hash_to_data_file().entrySet()) {
        PaimonFileDescriptor fd = PaimonFileDescriptor.fromThrift(
            entry.getValue(), networkAddresses, hostIndex);
        Hash128 pathHash = Hash128.fromThrift(entry.getKey());
        EncodedFileDescriptor encoded = encode(fd);
        if (ret.dataFiles_.put(pathHash, encoded) == null) {
          ret.dataFileList_.add(encoded);
        }
        ret.updateFormatFlags(fd.fileFormat());
      }
    }
    ret.hasAvro_ = tFileStore.isSetHas_avro() && tFileStore.isHas_avro();
    ret.hasOrc_ = tFileStore.isSetHas_orc() && tFileStore.isHas_orc();
    ret.hasParquet_ = tFileStore.isSetHas_parquet() && tFileStore.isHas_parquet();
    ret.missingFiles_ = tFileStore.isSetMissing_files() ?
        Collections.unmodifiableSet(new HashSet<>(tFileStore.getMissing_files())) :
        Collections.emptySet();
    return ret;
  }

  public static long countContentFiles(TPaimonContentFileStore contentFiles) {
    if (contentFiles == null || !contentFiles.isSetPath_hash_to_data_file()) return 0;
    return contentFiles.getPath_hash_to_data_fileSize();
  }

  public static void mergeContentFiles(TPaimonContentFileStore base,
      TPaimonContentFileStore next) {
    if (next == null || !next.isSetPath_hash_to_data_file()) return;
    if (!base.isSetPath_hash_to_data_file()) {
      base.setPath_hash_to_data_file(new HashMap<>());
    }
    base.path_hash_to_data_file.putAll(next.path_hash_to_data_file);
  }

  public static Hash128 pathHash(String canonicalPath) {
    return IcebergUtil.getFilePathHash(canonicalPath);
  }

  private void updateFormatFlags(HdfsFileFormat format) {
    if (format == HdfsFileFormat.AVRO) hasAvro_ = true;
    if (format == HdfsFileFormat.ORC) hasOrc_ = true;
    if (format == HdfsFileFormat.PARQUET) hasParquet_ = true;
  }

  private static EncodedFileDescriptor encode(PaimonFileDescriptor fd) {
    byte[] descBytes = copyBytes(
        fd.fileDescriptor().getFbFileDescriptor().getByteBuffer());
    byte[] metaBytes = copyBytes(fd.splitFileMetadata());
    byte[] dvBytes = fd.deletionVector() == null ? null : copyBytes(fd.deletionVector());
    return new EncodedFileDescriptor(descBytes, metaBytes, dvBytes, fd.canonicalPath(),
        fd.fileFormat(), fd.schemaId(), fd.rowCount());
  }

  private static PaimonFileDescriptor decode(EncodedFileDescriptor encoded) {
    THdfsFileDesc bare = new THdfsFileDesc();
    bare.setFile_desc_data(encoded.fileDesc_);
    FileDescriptor fileDesc = FileDescriptor.fromThrift(bare);
    ByteBuffer splitMeta = ByteBuffer.wrap(encoded.splitMetadata_);
    ByteBuffer dv = encoded.deletionVector_ == null ?
        null : ByteBuffer.wrap(encoded.deletionVector_);
    return new PaimonFileDescriptor(fileDesc, encoded.canonicalPath_, encoded.format_,
        encoded.schemaId_, encoded.rowCount_, splitMeta, dv);
  }

  private static byte[] copyBytes(ByteBuffer bb) {
    ByteBuffer dup = bb.duplicate();
    byte[] arr = new byte[dup.remaining()];
    dup.get(arr);
    return arr;
  }
}
