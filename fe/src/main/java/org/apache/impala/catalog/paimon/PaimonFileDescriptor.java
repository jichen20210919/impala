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

import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.fb.FbPaimonDataFileFormat;
import org.apache.impala.fb.FbPaimonDeletionVector;
import org.apache.impala.fb.FbPaimonSplitMetadata;
import org.apache.impala.fb.FbSplitFileMetadata;
import org.apache.impala.thrift.THdfsFileDesc;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.util.ListMap;

import java.nio.ByteBuffer;
import java.util.List;

/**
 * One Paimon data file prepared for a NATIVE_HDFS scan. The embedded
 * {@link FbSplitFileMetadata} carries this file's own format, schema id, row
 * count, optional deletion vector, and identity partition values. Format is
 * not taken from the synthetic partition.
 */
public final class PaimonFileDescriptor {
  private final FileDescriptor fileDesc_;
  private final String canonicalPath_;
  private final HdfsFileFormat fileFormat_;
  private final long schemaId_;
  private final long rowCount_;
  private final ByteBuffer splitFileMetadata_;
  /** Separate {@code FbPaimonDeletionVector}, or null when this file has no DV. */
  private final ByteBuffer deletionVector_;

  PaimonFileDescriptor(FileDescriptor fileDesc, String canonicalPath,
      HdfsFileFormat fileFormat, long schemaId, long rowCount,
      ByteBuffer splitFileMetadata, ByteBuffer deletionVector) {
    fileDesc_ = Preconditions.checkNotNull(fileDesc);
    canonicalPath_ = Preconditions.checkNotNull(canonicalPath);
    fileFormat_ = Preconditions.checkNotNull(fileFormat);
    schemaId_ = schemaId;
    rowCount_ = rowCount;
    splitFileMetadata_ = Preconditions.checkNotNull(splitFileMetadata);
    deletionVector_ = deletionVector;
  }

  public FileDescriptor fileDescriptor() { return fileDesc_; }

  /** Stable absolute path used to associate a data file with its DV. */
  public String canonicalPath() { return canonicalPath_; }

  public HdfsFileFormat fileFormat() { return fileFormat_; }

  public long schemaId() { return schemaId_; }

  public long rowCount() { return rowCount_; }

  /** Encoded {@code FbSplitFileMetadata}. Position is unchanged for the caller. */
  public ByteBuffer splitFileMetadata() { return splitFileMetadata_.duplicate(); }

  /**
   * Encoded {@code FbPaimonDeletionVector}, or null when the planned DV entry
   * for this data file is null.
   */
  public ByteBuffer deletionVector() {
    return deletionVector_ == null ? null : deletionVector_.duplicate();
  }

  /**
   * Serializes the HDFS file descriptor and Paimon split metadata. Callers
   * reconstruct via {@link #fromThrift}.
   */
  public THdfsFileDesc toThrift() {
    THdfsFileDesc fd = fileDesc_.toThrift();
    fd.setFile_metadata(copyBytes(splitFileMetadata_));
    return fd;
  }

  public static PaimonFileDescriptor fromThrift(THdfsFileDesc desc,
      List<TNetworkAddress> networkAddresses, ListMap<TNetworkAddress> hostIndex) {
    Preconditions.checkNotNull(desc);
    Preconditions.checkState(desc.isSetFile_metadata());
    THdfsFileDesc bare = new THdfsFileDesc();
    bare.setFile_desc_data(desc.getFile_desc_data());
    FileDescriptor fileDesc = FileDescriptor.fromThrift(bare);
    if (networkAddresses != null) {
      Preconditions.checkNotNull(hostIndex);
      fileDesc = fileDesc.cloneWithNewHostIndex(networkAddresses, hostIndex);
    }
    ByteBuffer splitMeta = ByteBuffer.wrap(desc.getFile_metadata());
    FbSplitFileMetadata fbSplit =
        FbSplitFileMetadata.getRootAsFbSplitFileMetadata(splitMeta.duplicate());
    FbPaimonSplitMetadata paimon = fbSplit.paimonMetadata();
    Preconditions.checkNotNull(paimon, "Missing FbPaimonSplitMetadata");
    HdfsFileFormat format = fromFbFormat(paimon.fileFormat());
    ByteBuffer dv = null;
    FbPaimonDeletionVector fbDv = paimon.deletionVector();
    if (fbDv != null) {
      dv = PaimonUtil.createFbPaimonDeletionVector(
          fbDv.path(), fbDv.offset(), fbDv.length(), fbDv.cardinality());
    }
    String canonical = fileDesc.getAbsolutePath();
    if (canonical == null || canonical.isEmpty()) {
      canonical = fileDesc.getRelativePath();
    }
    Preconditions.checkArgument(canonical != null && !canonical.isEmpty(),
        "Paimon thrift file descriptor missing path");
    return new PaimonFileDescriptor(fileDesc, canonical, format, paimon.schemaId(),
        paimon.rowCount(), ByteBuffer.wrap(desc.getFile_metadata()), dv);
  }

  private static HdfsFileFormat fromFbFormat(byte fbFormat) {
    switch (fbFormat) {
      case FbPaimonDataFileFormat.ORC: return HdfsFileFormat.ORC;
      case FbPaimonDataFileFormat.AVRO: return HdfsFileFormat.AVRO;
      case FbPaimonDataFileFormat.PARQUET:
      default: return HdfsFileFormat.PARQUET;
    }
  }

  private static byte[] copyBytes(ByteBuffer bb) {
    ByteBuffer dup = bb.duplicate();
    byte[] arr = new byte[dup.remaining()];
    dup.get(arr);
    return arr;
  }
}
