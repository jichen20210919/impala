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

import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.impala.catalog.CatalogException;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.Db;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.HdfsTable;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableType;
import org.apache.impala.util.paimon.PaimonHdfsScanSupport;
import org.apache.paimon.table.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * Paimon table for LocalCatalog. Embeds a synthetic {@link HdfsTable} so Layer 2
 * append-only Parquet scans can reuse {@code HdfsParquetScanner}.
 */
public class LocalPaimonTable extends LocalTable implements FePaimonTable {
  private static final Logger LOG = LoggerFactory.getLogger(LocalPaimonTable.class);
  private final Table table_;
  private final HdfsTable hdfsTable_;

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
      return new LocalPaimonTable(db, msTbl, ref, colMap, table);
    } catch (Exception ex) {
      throw new TableLoadingException("Failed to load table" + msTbl.getTableName(), ex);
    }
  }

  protected LocalPaimonTable(LocalDb db, org.apache.hadoop.hive.metastore.api.Table msTbl,
      MetaProvider.TableMetaRef ref, ColumnMap columnMap, Table table)
      throws CatalogException {
    super(db, msTbl, ref, columnMap);
    table_ = table;
    addVirtualColumns(PaimonUtil.getVirtualColumns(table));
    applyPaimonTableStatsIfPresent();
    applyPaimonColumnStatsIfPresent();
    hdfsTable_ = createHdfsBridge(db, msTbl);
  }

  private static HdfsTable createHdfsBridge(LocalDb localDb,
      org.apache.hadoop.hive.metastore.api.Table msTbl) throws CatalogException {
    org.apache.hadoop.hive.metastore.api.Table hdfsMsTbl = msTbl.deepCopy();
    PaimonHdfsScanSupport.forceParquetStorageDescriptor(hdfsMsTbl.getSd());
    // Synthetic unpartitioned surface; plan-time partitions carry Paimon keys.
    hdfsMsTbl.setPartitionKeys(Collections.emptyList());
    Database msDb = localDb.getMetaStoreDb();
    if (msDb == null) {
      msDb = new Database();
      msDb.setName(localDb.getName());
      msDb.setDescription("");
      msDb.setLocationUri("");
      msDb.setOwnerName("");
    }
    Db syntheticDb = new Db(localDb.getName(), msDb);
    String owner = msTbl.getOwner() != null ? msTbl.getOwner() : "";
    HdfsTable hdfsTable =
        new HdfsTable(hdfsMsTbl, syntheticDb, msTbl.getTableName(), owner);
    hdfsTable.initAsPaimonParquetBridge(hdfsMsTbl);
    return hdfsTable;
  }

  @Override
  public Table getPaimonApiTable() {
    return table_;
  }

  @Override
  public FeFsTable getFeFsTable() {
    return hdfsTable_;
  }

  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    TTableDescriptor tableDescriptor = new TTableDescriptor(tableId,
        TTableType.PAIMON_TABLE, getTColumnDescriptors(), getNumClusteringCols(),
        name_, db_.getName());
    try {
      tableDescriptor.setPaimonTable(PaimonUtil.getTPaimonTable(this));
    } catch (IOException e) { throw new RuntimeException(e); }
    // Only ship hdfsTable for Layer 2 Parquet scans.
    if (hdfsTable_ != null
        && PaimonHdfsScanSupport.getPlannedPartitions(getFullName()) != null) {
      tableDescriptor.setHdfsTable(
          PaimonHdfsScanSupport.toTHdfsTable(this, hdfsTable_, referencedPartitions));
    }
    return tableDescriptor;
  }

  @Override
  public String toString() {
    return String.format("Local Paimon Table: %s", getFullName());
  }
}
