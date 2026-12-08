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

import org.apache.impala.catalog.ArrayType;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.SqlConstraints;
import org.apache.impala.catalog.StructType;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableType;
import org.apache.paimon.table.Table;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * A forwarding FePaimonTable whose columns come from a Paimon API table other than
 * the base table's, e.g. a table pinned to an older snapshot or a system table.
 * Columns are laid out like in PaimonTable: partition columns first, followed by the
 * remaining columns in natural order.
 */
abstract class SchemaAwareForwardingFePaimonTable extends ForwardingFePaimonTable {
  // colsByPos[i] refers to the ith column in the table.
  private final ArrayList<Column> colsByPos_ = new ArrayList<>();

  // Map from lowercase column name to Column object.
  private final Map<String, Column> colsByName_ = new HashMap<>();

  // Type of this table (array of struct) that mirrors the columns.
  private final ArrayType type_ = new ArrayType(new StructType());

  private int numClusteringCols_ = 0;

  protected SchemaAwareForwardingFePaimonTable(FePaimonTable base) { super(base); }

  /**
   * Initializes the columns from the schema of 'table'.
   */
  protected void readSchema(Table table) throws ImpalaRuntimeException {
    List<Column> cols = PaimonUtil.convertToImpalaSchema(table.rowType());
    List<String> partitionKeys = table.partitionKeys().stream()
        .map(String::toLowerCase)
        .collect(Collectors.toList());
    List<Column> ordered = Lists.newArrayList();
    for (String name : partitionKeys) {
      int idx = PaimonUtil.getFieldIndexByNameIgnoreCase(table.rowType(), name);
      Preconditions.checkState(idx >= 0);
      ordered.add(cols.get(idx));
    }
    for (Column col : cols) {
      if (!partitionKeys.contains(col.getName())) ordered.add(col);
    }
    int pos = 0;
    for (Column col : ordered) {
      col.setPosition(pos++);
      addColumn(col);
    }
    numClusteringCols_ = partitionKeys.size();
  }

  private void addColumn(Column col) {
    Preconditions.checkState(col instanceof PaimonColumn);
    PaimonColumn pCol = (PaimonColumn) col;
    colsByPos_.add(pCol);
    colsByName_.put(pCol.getName().toLowerCase(), pCol);
    ((StructType) type_.getItemType())
        .addField(new PaimonStructField(pCol.getName(), pCol.getType(),
            pCol.getComment(), pCol.getFieldId(), pCol.isNullable()));
  }

  @Override
  public ArrayType getType() { return type_; }

  @Override
  public List<Column> getColumns() {
    if (!PaimonMorSystemColumns.isEnabled(this)) return colsByPos_;
    List<Column> withSys = Lists.newArrayList(colsByPos_);
    withSys.addAll(PaimonMorSystemColumns.create(colsByPos_.size()));
    return withSys;
  }

  @Override
  public List<Column> getColumnsInHiveOrder() {
    List<Column> columns = Lists.newArrayList(getNonClusteringColumns());
    columns.addAll(getClusteringColumns());
    return Collections.unmodifiableList(columns);
  }

  @Override
  public List<Column> getClusteringColumns() {
    return Collections.unmodifiableList(colsByPos_.subList(0, numClusteringCols_));
  }

  @Override
  public List<Column> getNonClusteringColumns() {
    return Collections.unmodifiableList(
        colsByPos_.subList(numClusteringCols_, colsByPos_.size()));
  }

  @Override
  public List<String> getColumnNames() { return Column.toColumnNames(colsByPos_); }

  @Override
  public SqlConstraints getSqlConstraints() { return null; }

  @Override
  public int getNumClusteringCols() { return numClusteringCols_; }

  @Override
  public boolean isClusteringColumn(Column c) {
    return c.getPosition() < numClusteringCols_;
  }

  @Override
  public Column getColumn(String name) {
    Column col = colsByName_.get(name.toLowerCase());
    if (col != null || !PaimonMorSystemColumns.isEnabled(this)) return col;
    for (PaimonColumn sys : PaimonMorSystemColumns.create(colsByPos_.size())) {
      if (sys.getName().equalsIgnoreCase(name)) return sys;
    }
    return null;
  }

  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    int clusteringCols =
        PaimonUtil.nativeHdfsClusteringCols(this, numClusteringCols_);
    TTableDescriptor tableDescriptor = new TTableDescriptor(tableId,
        TTableType.PAIMON_TABLE, getTColumnDescriptors(), clusteringCols, getName(),
        getDb().getName());
    try {
      tableDescriptor.setPaimonTable(PaimonUtil.getTPaimonTable(this));
    } catch (IOException e) { throw new RuntimeException(e); }
    PaimonUtil.setSyntheticHdfsTableIfEnabled(this, tableDescriptor);
    return tableDescriptor;
  }
}
