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

import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.util.ListMap;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Builds {@link PaimonFileDescriptor}s from Paimon {@link RawFile}s. Canonicalizes
 * paths, loads block locations when the filesystem supports them, and stamps
 * per-file format / schema / row count / DV metadata. Does not plan a scan node.
 */
public final class PaimonFileMetadataLoader {
  /**
   * Resolves filesystem status and block locations. The Hadoop implementation
   * loads real blocks when {@link FileSystemUtil#supportsStorageIds} is true and
   * otherwise leaves scheduling to the synthetic no-blocks descriptor.
   */
  public interface BlockLocationSource {
    FileSystem fileSystem(Path path) throws IOException;

    boolean supportsBlockLocations(FileSystem fs);

    FileStatus fileStatus(FileSystem fs, Path path) throws IOException;

    BlockLocation[] blockLocations(FileSystem fs, FileStatus status) throws IOException;
  }

  /** Production source: Hadoop FileSystem status and block locations. */
  public static final BlockLocationSource HADOOP = new BlockLocationSource() {
    @Override
    public FileSystem fileSystem(Path path) throws IOException {
      return path.getFileSystem(FileSystemUtil.getConfiguration());
    }

    @Override
    public boolean supportsBlockLocations(FileSystem fs) {
      return FileSystemUtil.supportsStorageIds(fs);
    }

    @Override
    public FileStatus fileStatus(FileSystem fs, Path path) throws IOException {
      return fs.getFileStatus(path);
    }

    @Override
    public BlockLocation[] blockLocations(FileSystem fs, FileStatus status)
        throws IOException {
      if (status.getLen() == 0) return null;
      return fs.getFileBlockLocations(status, 0, status.getLen());
    }
  };

  /** One planned data file and its optional DV. A null DV is a real null entry. */
  public static final class FileInput {
    private final RawFile rawFile_;
    private final DeletionFile deletionFile_;

    public FileInput(RawFile rawFile, DeletionFile deletionFile) {
      rawFile_ = Preconditions.checkNotNull(rawFile);
      deletionFile_ = deletionFile;
    }

    public RawFile rawFile() { return rawFile_; }

    public DeletionFile deletionFile() { return deletionFile_; }
  }

  private final Table table_;
  private final String canonicalTableLocation_;
  private final BlockLocationSource locations_;

  public PaimonFileMetadataLoader(Table table) {
    this(table, HADOOP);
  }

  public PaimonFileMetadataLoader(Table table, BlockLocationSource locations) {
    table_ = Preconditions.checkNotNull(table);
    locations_ = Preconditions.checkNotNull(locations);
    canonicalTableLocation_ = canonicalPath(tableLocation(table));
  }

  /**
   * Fully qualifies {@code rawPath} and drops {@code .} / {@code ..} segments so
   * DV association does not depend on path spelling.
   */
  public static String canonicalPath(String rawPath) {
    Preconditions.checkArgument(rawPath != null && !rawPath.isEmpty(),
        "Paimon data file path is empty");
    Path qualified = FileSystemUtil.createFullyQualifiedPath(new Path(rawPath));
    URI normalized = qualified.toUri().normalize();
    String rendered = new Path(normalized).toString();
    if (rendered.length() > 1 && rendered.endsWith("/")) {
      rendered = rendered.substring(0, rendered.length() - 1);
    }
    return rendered;
  }

  /**
   * Groups by each file's own format. Callers must not key this map by the
   * synthetic partition format, which is a single shell value.
   */
  public static Map<HdfsFileFormat, List<PaimonFileDescriptor>> groupByActualFormat(
      List<PaimonFileDescriptor> files) {
    Map<HdfsFileFormat, List<PaimonFileDescriptor>> grouped =
        new EnumMap<>(HdfsFileFormat.class);
    for (PaimonFileDescriptor file : files) {
      grouped.computeIfAbsent(file.fileFormat(), unused -> new ArrayList<>()).add(file);
    }
    return grouped;
  }

  /**
   * Loads {@code rawFiles}. {@code deletionFiles} may be null (no DVs) or the
   * same length, with null slots for files that have no DV. A null slot is not
   * treated as the end of the list.
   */
  public List<PaimonFileDescriptor> loadSplit(DataSplit split, List<RawFile> rawFiles,
      List<DeletionFile> deletionFiles, ListMap<TNetworkAddress> hostIndex)
      throws ImpalaRuntimeException {
    Preconditions.checkNotNull(rawFiles);
    if (deletionFiles != null && deletionFiles.size() != rawFiles.size()) {
      throw new ImpalaRuntimeException(
          "Paimon deletionFiles size does not match data files");
    }
    List<FileInput> inputs = new ArrayList<>(rawFiles.size());
    for (int i = 0; i < rawFiles.size(); ++i) {
      DeletionFile deletion = deletionFiles == null ? null : deletionFiles.get(i);
      inputs.add(new FileInput(rawFiles.get(i), deletion));
    }
    return load(split, inputs, hostIndex);
  }

  public List<PaimonFileDescriptor> load(DataSplit split, List<FileInput> files,
      ListMap<TNetworkAddress> hostIndex) throws ImpalaRuntimeException {
    Preconditions.checkNotNull(split);
    Preconditions.checkNotNull(files);
    Preconditions.checkNotNull(hostIndex);
    List<PaimonFileDescriptor> out = new ArrayList<>(files.size());
    AtomicLong unknownDiskIds = new AtomicLong(0);
    for (FileInput input : files) {
      out.add(loadOne(split, input, hostIndex, unknownDiskIds));
    }
    return out;
  }

  /**
   * Loads descriptors for every raw-convertible {@link DataSplit} from an
   * unfiltered ReadBuilder plan. Used by catalogd to cache file metadata.
   * Non-raw splits are skipped (NATIVE_HDFS does not read them from this store).
   */
  public PaimonContentFileStore loadTable(ListMap<TNetworkAddress> hostIndex)
      throws ImpalaRuntimeException {
    Preconditions.checkNotNull(hostIndex);
    List<org.apache.paimon.table.source.Split> splits =
        table_.newReadBuilder().newScan().plan().splits();
    List<PaimonFileDescriptor> files = new ArrayList<>();
    for (org.apache.paimon.table.source.Split split : splits) {
      if (!(split instanceof DataSplit)) continue;
      DataSplit dataSplit = (DataSplit) split;
      java.util.Optional<List<RawFile>> converted = dataSplit.convertToRawFiles();
      if (!dataSplit.rawConvertible() || !converted.isPresent()) continue;
      List<DeletionFile> deletionFiles = dataSplit.deletionFiles().orElse(null);
      files.addAll(loadSplit(dataSplit, converted.get(), deletionFiles, hostIndex));
    }
    return new PaimonContentFileStore(files);
  }

  private PaimonFileDescriptor loadOne(DataSplit split, FileInput input,
      ListMap<TNetworkAddress> hostIndex, AtomicLong unknownDiskIds)
      throws ImpalaRuntimeException {
    RawFile raw = input.rawFile();
    HdfsFileFormat format = PaimonUtil.toHdfsFileFormat(raw.format());
    String canonical = canonicalPath(raw.path());
    String relative = relativeToTable(canonical, canonicalTableLocation_);
    FileDescriptor fd = toFileDescriptor(raw, canonical, relative, hostIndex,
        unknownDiskIds);
    ByteBuffer splitMeta = PaimonUtil.createFbPaimonSplitFileMetadata(
        table_, split, raw, input.deletionFile());
    ByteBuffer dv = null;
    if (input.deletionFile() != null) {
      DeletionFile del = input.deletionFile();
      long cardinality = del.cardinality() == null ? 0L : del.cardinality();
      dv = PaimonUtil.createFbPaimonDeletionVector(
          del.path(), del.offset(), del.length(), cardinality);
    }
    return new PaimonFileDescriptor(fd, canonical, format, raw.schemaId(),
        raw.rowCount(), splitMeta, dv);
  }

  private FileDescriptor toFileDescriptor(RawFile raw, String canonical,
      String relative, ListMap<TNetworkAddress> hostIndex, AtomicLong unknownDiskIds)
      throws ImpalaRuntimeException {
    Path path = new Path(canonical);
    try {
      FileSystem fs = locations_.fileSystem(path);
      if (!locations_.supportsBlockLocations(fs)) {
        // BE ScanRange requires mtime > 0. Object stores have no block map.
        FileStatus status = new FileStatus(raw.fileSize(), false, 1,
            FileDescriptor.MIN_SYNTHETIC_BLOCK_SIZE, 1L, path);
        return FileDescriptor.createWithNoBlocks(status, relative, canonical);
      }
      FileStatus status = locations_.fileStatus(fs, path);
      if (status.getLen() != raw.fileSize()) {
        throw new ImpalaRuntimeException(String.format(
            "Paimon file %s size %d does not match FileStatus length %d",
            canonical, raw.fileSize(), status.getLen()));
      }
      BlockLocation[] locations = status.getLen() == 0 ? null :
          locations_.blockLocations(fs, status);
      return FileDescriptor.create(status, relative, locations, hostIndex,
          status.isEncrypted(), status.isErasureCoded(), unknownDiskIds, canonical);
    } catch (IOException e) {
      throw new ImpalaRuntimeException(
          "Failed to load block locations for Paimon file: " + canonical, e);
    }
  }

  static String relativeToTable(String canonicalFile, String canonicalTable) {
    String table = stripTrailingSlash(canonicalTable);
    if (canonicalFile.startsWith(table + "/")) {
      return canonicalFile.substring(table.length() + 1);
    }
    // External path: relative equals absolute so the backend opens that path.
    return canonicalFile;
  }

  private static String stripTrailingSlash(String path) {
    if (path.length() > 1 && path.endsWith("/")) {
      return path.substring(0, path.length() - 1);
    }
    return path;
  }

  private static String tableLocation(Table table) {
    if (table instanceof org.apache.paimon.table.DataTable) {
      return ((org.apache.paimon.table.DataTable) table).location().toString();
    }
    throw new IllegalArgumentException(
        "Paimon file metadata requires a DataTable, got " + table.getClass());
  }
}
