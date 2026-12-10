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

import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.impala.analysis.TableName;
import org.apache.impala.catalog.ArrayType;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.catalog.SqlConstraints;
import org.apache.impala.catalog.VirtualColumn;
import org.apache.impala.thrift.TCatalogObjectType;
import org.apache.impala.thrift.TImpalaTableType;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableStats;

import java.util.List;
import java.util.Set;

/**
 * A forwarding class for FePaimonTable.
 * This is just boilerplate code that delegates all methods to base.
 * See Effective Java: "Favor composition over inheritance."
 */
abstract class ForwardingFePaimonTable implements FePaimonTable {
  private final FePaimonTable base_;

  protected ForwardingFePaimonTable(FePaimonTable base) { base_ = base; }

  public FePaimonTable getBase() { return base_; }

  @Override
  public org.apache.paimon.table.Table getPaimonApiTable() {
    return base_.getPaimonApiTable();
  }

  @Override
  public PaimonContentFileStore getContentFileStore() {
    return base_.getContentFileStore();
  }

  @Override
  public org.apache.impala.util.ListMap<org.apache.impala.thrift.TNetworkAddress>
      getHostIndex() {
    return base_.getHostIndex();
  }

  @Override
  public void enableNativeHdfsDescriptor() {
    PaimonNativeHdfsDescriptor.enable(this);
    base_.enableNativeHdfsDescriptor();
  }

  @Override
  public void enableMorSystemColumns() {
    PaimonMorSystemColumns.enable(this);
    base_.enableMorSystemColumns();
  }

  @Override
  public boolean isLoaded() { return base_.isLoaded(); }

  @Override
  public Table getMetaStoreTable() { return base_.getMetaStoreTable(); }

  @Override
  public String getStorageHandlerClassName() {
    return base_.getStorageHandlerClassName();
  }

  @Override
  public TCatalogObjectType getCatalogObjectType() {
    return base_.getCatalogObjectType();
  }

  @Override
  public String getName() { return base_.getName(); }

  @Override
  public String getFullName() { return base_.getFullName(); }

  @Override
  public TableName getTableName() { return base_.getTableName(); }

  @Override
  public TImpalaTableType getTableType() { return base_.getTableType(); }

  @Override
  public String getTableComment() { return base_.getTableComment(); }

  @Override
  public List<Column> getColumns() { return base_.getColumns(); }

  @Override
  public List<VirtualColumn> getVirtualColumns() { return base_.getVirtualColumns(); }

  @Override
  public List<Column> getColumnsInHiveOrder() { return base_.getColumnsInHiveOrder(); }

  @Override
  public List<String> getColumnNames() { return base_.getColumnNames(); }

  @Override
  public SqlConstraints getSqlConstraints() { return base_.getSqlConstraints(); }

  @Override
  public List<Column> getClusteringColumns() { return base_.getClusteringColumns(); }

  @Override
  public List<Column> getNonClusteringColumns() {
    return base_.getNonClusteringColumns();
  }

  @Override
  public int getNumClusteringCols() { return base_.getNumClusteringCols(); }

  @Override
  public boolean isClusteringColumn(Column c) { return base_.isClusteringColumn(c); }

  @Override
  public Column getColumn(String name) { return base_.getColumn(name); }

  @Override
  public ArrayType getType() { return base_.getType(); }

  @Override
  public FeDb getDb() { return base_.getDb(); }

  @Override
  public long getNumRows() { return base_.getNumRows(); }

  @Override
  public TTableStats getTTableStats() { return base_.getTTableStats(); }

  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    return base_.toThriftDescriptor(tableId, referencedPartitions);
  }

  @Override
  public long getWriteId() { return base_.getWriteId(); }

  @Override
  public ValidWriteIdList getValidWriteIds() { return base_.getValidWriteIds(); }

  @Override
  public String getOwnerUser() { return base_.getOwnerUser(); }

  @Override
  public long getCatalogVersion() { return base_.getCatalogVersion(); }

  @Override
  public long getLastLoadedTimeMs() { return base_.getLastLoadedTimeMs(); }
}
