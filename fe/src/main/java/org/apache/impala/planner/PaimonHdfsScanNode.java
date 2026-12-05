/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.impala.planner;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.planner.paimon.PaimonFsTableAdapter;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Impala HDFS columnar scan of a Paimon table ({@code PAIMON_SCAN_TYPE=NATIVE_HDFS}).
 * Emits {@code HDFS_SCAN_NODE} ranges from Paimon {@link RawFile}s so
 * {@code HdfsParquetScanner} / {@code HdfsOrcScanner} read the data files.
 */
public class PaimonHdfsScanNode extends HdfsScanNode {
  private final List<FileDescriptor> fileDescs_;

  public PaimonHdfsScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, FePaimonTable table, List<PaimonSplit> splits)
      throws ImpalaRuntimeException {
    this(id, tblRef, conjuncts, aggInfo, buildAdapterAndFiles(table, splits));
  }

  private PaimonHdfsScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, AdapterAndFiles built) {
    super(id, tblRef.getDesc(), "SCAN " + built.adapter.getFsType(), built.adapter,
        conjuncts, Collections.singletonList(built.adapter.getSyntheticPartition()),
        tblRef, aggInfo, null, false, new ScanNodeHelperImpl(aggInfo));
    fileDescs_ = built.fileDescs;
    Preconditions.checkState(partitions_.size() == 1);
  }

  @Override
  protected List<FileDescriptor> getFileDescriptorsWithLimit(
      FeFsPartition partition, boolean fsHasBlocks, long limit) {
    if (limit != -1 && fileDescs_.size() > limit) {
      return new ArrayList<>(fileDescs_.subList(0, (int) limit));
    }
    return new ArrayList<>(fileDescs_);
  }

  @Override
  protected void populateFileFormats() throws ImpalaRuntimeException {
    fileFormats_.add(partitions_.get(0).getFileFormat());
  }

  private static AdapterAndFiles buildAdapterAndFiles(
      FePaimonTable table, List<PaimonSplit> splits) throws ImpalaRuntimeException {
    List<RawFile> rawFiles = Lists.newArrayList();
    HdfsFileFormat format = HdfsFileFormat.PARQUET;
    for (PaimonSplit paimonSplit : splits) {
      for (Split split : paimonSplit.getSplit()) {
        if (split instanceof IndexedSplit) {
          throw new ImpalaRuntimeException(
              "Paimon HDFS scan does not support indexed splits");
        }
        if (!(split instanceof DataSplit)) {
          throw new ImpalaRuntimeException(
              "Paimon HDFS scan requires DataSplit, got " + split.getClass());
        }
        DataSplit dataSplit = (DataSplit) split;
        Optional<List<RawFile>> converted = dataSplit.convertToRawFiles();
        if (!dataSplit.rawConvertible() || !converted.isPresent()) {
          throw new ImpalaRuntimeException(
              "Paimon HDFS scan requires raw-convertible splits");
        }
        for (RawFile raw : converted.get()) {
          rawFiles.add(raw);
          format = formatFromRaw(raw.format());
        }
      }
    }
    PaimonFsTableAdapter adapter = new PaimonFsTableAdapter(table, format);
    List<FileDescriptor> fds = Lists.newArrayListWithCapacity(rawFiles.size());
    String base = adapter.getLocation();
    for (RawFile raw : rawFiles) {
      fds.add(toFileDescriptor(raw, base));
    }
    return new AdapterAndFiles(adapter, fds);
  }

  private static HdfsFileFormat formatFromRaw(String format)
      throws ImpalaRuntimeException {
    if (format == null || format.isEmpty()) return HdfsFileFormat.PARQUET;
    String normalized = format.toLowerCase(Locale.ROOT);
    if ("parquet".equals(normalized)) return HdfsFileFormat.PARQUET;
    if ("orc".equals(normalized)) return HdfsFileFormat.ORC;
    throw new ImpalaRuntimeException(
        "Paimon HDFS scan unsupported format: " + format);
  }

  private static FileDescriptor toFileDescriptor(RawFile raw, String tableLocation) {
    Path path = new Path(raw.path());
    FileStatus status = new FileStatus(
        raw.fileSize(), false, 1, FileDescriptor.MIN_SYNTHETIC_BLOCK_SIZE, 0L, path);
    String absPath = path.toString();
    String relPath = absPath;
    if (absPath.startsWith(tableLocation)) {
      relPath = absPath.substring(tableLocation.length());
      if (relPath.startsWith("/")) relPath = relPath.substring(1);
    }
    return FileDescriptor.createWithNoBlocks(status, relPath, absPath);
  }

  private static final class AdapterAndFiles {
    final PaimonFsTableAdapter adapter;
    final List<FileDescriptor> fileDescs;
    AdapterAndFiles(PaimonFsTableAdapter adapter, List<FileDescriptor> fileDescs) {
      this.adapter = adapter;
      this.fileDescs = fileDescs;
    }
  }
}
