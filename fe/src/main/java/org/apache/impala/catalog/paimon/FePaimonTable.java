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

import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.mapred.JobConf;
import org.apache.impala.analysis.LiteralExpr;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.ColumnStats;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.FileDescriptor;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.PrunablePartition;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TResultSet;
import org.apache.impala.thrift.TShowFilesParams;
import org.apache.impala.thrift.TShowStatsOp;
import org.apache.impala.util.ListMap;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * Frontend interface for interacting with a Paimon-backed table.
 *
 * Extends {@link FeFsTable} so append-only Parquet scans can reuse
 * {@code HdfsScanNode}/{@code HdfsParquetScanner}. Filesystem APIs delegate to
 * {@link #getFeFsTable()} (an embedded {@code HdfsTable}), matching Iceberg's pattern.
 */
public interface FePaimonTable extends FeFsTable, FeShowFileStmtSupport {
  final static Logger LOG = LoggerFactory.getLogger(FePaimonTable.class);

  public static JobConf jobConf = new JobConf();

  /**
   * Returns the cached paimon Table object that stores the metadata loaded by Paimon.
   */
  Table getPaimonApiTable();

  /**
   * Synthetic HDFS table used for Layer 2 Parquet scans. May be null when the
   * bridge has not been loaded (LocalCatalog without HDFS metadata).
   */
  FeFsTable getFeFsTable();

  default boolean hasSnapshotMetaTable() {
    Table table = getPaimonApiTable();
    return table instanceof FileStoreTable;
  }

  /**
   * @return the Paimon schema.
   */
  default RowType getPaimonSchema() { return getPaimonApiTable().rowType(); }

  default void applyPaimonTableStatsIfPresent() {
    Preconditions.checkState(getTTableStats() != null);
    Table table = getPaimonApiTable();
    Optional<Statistics> stats = table.statistics();
    if (!stats.isPresent()) return;
    if (getTTableStats().getNum_rows() < 0) {
      getTTableStats().setNum_rows(stats.get().mergedRecordCount().orElse(-1));
    }
    getTTableStats().setTotal_file_bytes(stats.get().mergedRecordSize().orElse(-1));
  }

  default void applyPaimonColumnStatsIfPresent() {
    Preconditions.checkState(getTTableStats() != null);
    Table table = getPaimonApiTable();
    Optional<Statistics> stats = table.statistics();
    if (!stats.isPresent()) return;
    Map<String, ColStats<?>> colStatsMap = stats.get().colStats();
    for (String colName : colStatsMap.keySet()) {
      Column col = this.getColumn(colName.toLowerCase());
      if (null == col) { continue; }

      if (!ColumnStats.isSupportedColType(col.getType())) {
        LOG.warn(String.format("Statistics for %s, column %s are not supported as " +
                        "column has type %s",
            getFullName(), col.getName(), col.getType()));
        continue;
      }

      ColStats<?> colStats = colStatsMap.get(colName);
      DataField dataField = table.rowType().getField(colName);
      Optional<ColumnStatisticsData> colStatsData =
          PaimonUtil.convertColStats(colStats, dataField);
      if (colStatsData.isPresent()) {
        if (!col.updateStats(colStatsData.get())) {
          LOG.warn(String.format(
              "Failed to load column stats for %s, column %s. Stats may be " +
              "incompatible with column type %s. Consider regenerating " +
                      "statistics for %s.",
              getFullName(), col.getName(), col.getType(), getFullName()));
        }
      }
    }
  }

  default TResultSet getTableStats(TShowStatsOp op) {
    if (TShowStatsOp.TABLE_STATS == op) {
      return PaimonUtil.doGetTableStats(this);
    } else if (TShowStatsOp.PARTITIONS == op) {
      return PaimonUtil.doGetPartitionStats(this);
    } else {
      throw new UnsupportedOperationException(
          "paimon table doesn't support Show Stats Op" + op.name());
    }
  }

  default TResultSet doGetTableFiles(TShowFilesParams request) {
      return PaimonUtil.doGetTableFiles(this, request);
  }

  default HdfsFileFormat getTableFormat() {
    return HdfsFileFormat.PAIMON;
  }

  default boolean supportPartitionFilter() {
    return false;
  }

  // --- FeFsTable delegation to the embedded HDFS bridge ---

  @Override
  default boolean isCacheable() {
    FeFsTable fs = getFeFsTable();
    return fs != null && fs.isCacheable();
  }

  @Override
  default boolean isLocationCacheable() {
    FeFsTable fs = getFeFsTable();
    return fs != null && fs.isLocationCacheable();
  }

  @Override
  default boolean isMarkedCached() {
    FeFsTable fs = getFeFsTable();
    return fs != null && fs.isMarkedCached();
  }

  @Override
  default String getLocation() {
    FeFsTable fs = getFeFsTable();
    if (fs != null) return fs.getLocation();
    Table api = getPaimonApiTable();
    if (api instanceof FileStoreTable) {
      return ((FileStoreTable) api).location().toString();
    }
    return null;
  }

  @Override
  default String getNullPartitionKeyValue() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getNullPartitionKeyValue() : FeFsTable.DEFAULT_NULL_COLUMN_VALUE;
  }

  @Override
  default String getHdfsBaseDir() {
    FeFsTable fs = getFeFsTable();
    if (fs != null) return fs.getHdfsBaseDir();
    String loc = getLocation();
    return loc == null ? "" : loc;
  }

  @Override
  default FileSystemUtil.FsType getFsType() {
    FeFsTable fs = getFeFsTable();
    if (fs != null) return fs.getFsType();
    String loc = getLocation();
    if (loc == null || loc.isEmpty()) return null;
    return FileSystemUtil.FsType.getFsType(loc);
  }

  @Override
  default long getTotalHdfsBytes() {
    if (getTTableStats() != null) return getTTableStats().getTotal_file_bytes();
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getTotalHdfsBytes() : 0;
  }

  @Override
  default boolean usesAvroSchemaOverride() {
    FeFsTable fs = getFeFsTable();
    return fs != null && fs.usesAvroSchemaOverride();
  }

  @Override
  default Set<HdfsFileFormat> getFileFormats() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getFileFormats() :
        Collections.singleton(HdfsFileFormat.PARQUET);
  }

  @Override
  default boolean hasWriteAccessToBaseDir() {
    FeFsTable fs = getFeFsTable();
    return fs != null && fs.hasWriteAccessToBaseDir();
  }

  @Override
  default String getFirstLocationWithoutWriteAccess() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getFirstLocationWithoutWriteAccess() : null;
  }

  @Override
  default TResultSet getTableStats() {
    return PaimonUtil.doGetTableStats(this);
  }

  @Override
  default Collection<? extends PrunablePartition> getPartitions() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getPartitions() : Collections.emptyList();
  }

  @Override
  default Set<Long> getPartitionIds() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getPartitionIds() : Collections.emptySet();
  }

  @Override
  default Map<Long, ? extends PrunablePartition> getPartitionMap() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getPartitionMap() : Collections.emptyMap();
  }

  @Override
  default TreeMap<LiteralExpr, Set<Long>> getPartitionValueMap(int col) {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getPartitionValueMap(col) : new TreeMap<>();
  }

  @Override
  default Set<Long> getNullPartitionIds(int colIdx) {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getNullPartitionIds(colIdx) : Collections.emptySet();
  }

  @Override
  default List<? extends FeFsPartition> loadPartitions(Collection<Long> ids) {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.loadPartitions(ids) : Collections.emptyList();
  }

  @Override
  default ListMap<TNetworkAddress> getHostIndex() {
    FeFsTable fs = getFeFsTable();
    return fs != null ? fs.getHostIndex() : new ListMap<>();
  }

  @Override
  default Map<Long, List<FileDescriptor>> getFilesSample(
      long percentBytes, long minSampleBytes, long randomSeed) {
    FeFsTable fs = getFeFsTable();
    if (fs == null) return Collections.emptyMap();
    return fs.getFilesSample(percentBytes, minSampleBytes, randomSeed);
  }
}
