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

package org.apache.impala.catalog.local;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonColumn;
import org.apache.impala.catalog.paimon.PaimonContentFileStore;
import org.apache.impala.catalog.paimon.PaimonMorSystemColumns;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableType;
import org.apache.impala.util.ListMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.paimon.table.Table;

import java.io.IOException;
import java.util.List;
import java.util.Set;

/**
 * Paimon table for LocalCatalog
 */
public class LocalPaimonTable extends LocalTable implements FePaimonTable {
  private static final Logger LOG = LoggerFactory.getLogger(LocalPaimonTable.class);
  private Table table_;
  private PaimonContentFileStore fileStore_;
  private ListMap<TNetworkAddress> hostIndex_ = new ListMap<>();

  public static LocalPaimonTable load(LocalDb db,
      org.apache.hadoop.hive.metastore.api.Table msTbl, MetaProvider.TableMetaRef ref)
      throws TableLoadingException {
    Preconditions.checkNotNull(db);
    Preconditions.checkNotNull(msTbl);
    Preconditions.checkNotNull(ref);
    try {
      Table table = PaimonUtil.createFileStoreTable(msTbl);
      List<Column> paimonColumns = PaimonUtil.toImpalaColumn(table);
      ColumnMap colMap = new ColumnMap(paimonColumns,
          /*numClusteringCols=*/table.partitionKeys().size(),
          db.getName() + "." + msTbl.getTableName(),
          /*isFullAcidSchema=*/false);
      LocalPaimonTable localPaimonTable =
          new LocalPaimonTable(db, msTbl, ref, colMap, table);
      try {
        MetaProvider.CachedPaimonFiles cached =
            db.getCatalog().getMetaProvider().loadPaimonContentFileStore(ref);
        if (cached != null) {
          localPaimonTable.fileStore_ = cached.fileStore;
          localPaimonTable.hostIndex_ = cached.hostIndex;
        }
      } catch (Exception e) {
        // Content-file cache is optional for JNI/paimon-cpp paths; NATIVE_HDFS
        // planning will fail closed if the store is missing required files.
        LOG.warn("Failed to load Paimon content file store for {}.{}",
            db.getName(), msTbl.getTableName(), e);
        localPaimonTable.fileStore_ = new PaimonContentFileStore();
      }
      return localPaimonTable;
    } catch (Exception ex) {
      throw new TableLoadingException("Failed to load table" + msTbl.getTableName(), ex);
    }
  }

  protected LocalPaimonTable(LocalDb db, org.apache.hadoop.hive.metastore.api.Table msTbl,
      MetaProvider.TableMetaRef ref, ColumnMap columnMap, Table table) {
    super(db, msTbl, ref, columnMap);
    table_ = table;
    fileStore_ = new PaimonContentFileStore();
    addVirtualColumns(PaimonUtil.getVirtualColumns(table));
    applyPaimonTableStatsIfPresent();
    applyPaimonColumnStatsIfPresent();
  }

  @Override
  public Table getPaimonApiTable() {
    return table_;
  }

  @Override
  public PaimonContentFileStore getContentFileStore() {
    return fileStore_;
  }

  @Override
  public ListMap<TNetworkAddress> getHostIndex() {
    return hostIndex_;
  }

  @Override
  public List<Column> getColumns() {
    List<Column> cols = super.getColumns();
    if (!PaimonMorSystemColumns.isEnabled(this)) return cols;
    List<Column> withSys = Lists.newArrayList(cols);
    withSys.addAll(PaimonMorSystemColumns.create(cols.size()));
    return withSys;
  }

  @Override
  public Column getColumn(String name) {
    Column col = super.getColumn(name);
    if (col != null || !PaimonMorSystemColumns.isEnabled(this)) return col;
    for (PaimonColumn sys : PaimonMorSystemColumns.create(super.getColumns().size())) {
      if (sys.getName().equalsIgnoreCase(name)) return sys;
    }
    return null;
  }

  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    TTableDescriptor tableDescriptor = new TTableDescriptor(tableId,
        TTableType.PAIMON_TABLE, getTColumnDescriptors(),
        PaimonUtil.nativeHdfsClusteringCols(this, getNumClusteringCols()),
        name_, db_.getName());
    try {
      tableDescriptor.setPaimonTable(PaimonUtil.getTPaimonTable(this));
    } catch (IOException e) { throw new RuntimeException(e); }
    PaimonUtil.setSyntheticHdfsTableIfEnabled(this, tableDescriptor);
    return tableDescriptor;
  }

  @Override
  public String toString() {
    return String.format("Local Paimon Table: %s", getFullName());
  }

}
