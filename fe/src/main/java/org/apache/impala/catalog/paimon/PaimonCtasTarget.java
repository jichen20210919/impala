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

import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.CtasTargetTable;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.catalog.StructType;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.service.MetadataOp;
import org.apache.impala.thrift.TCatalogObjectType;
import org.apache.impala.thrift.TCreateTableParams;
import org.apache.impala.thrift.TImpalaTableType;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableType;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Temporary target table for CREATE TABLE AS SELECT into Paimon. Holds an in-memory
 * {@link FileStoreTable} whose schema matches the table catalogd will create.
 */
public class PaimonCtasTarget extends CtasTargetTable implements FePaimonTable {
  private final FileStoreTable table_;

  public PaimonCtasTarget(FeDb db, org.apache.hadoop.hive.metastore.api.Table msTbl,
      TCreateTableParams params) throws ImpalaRuntimeException {
    super(msTbl, db, msTbl.getTableName(), msTbl.getOwner());
    table_ = PaimonUtil.createInMemoryFileStoreTable(msTbl, params);
    readSchema(table_);
  }

  private void readSchema(Table table) throws ImpalaRuntimeException {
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
  public Table getPaimonApiTable() { return table_; }

  @Override
  public TTableDescriptor toThriftDescriptor(int tableId,
      Set<Long> referencedPartitions) {
    TTableDescriptor tableDescriptor = new TTableDescriptor(tableId,
        TTableType.PAIMON_TABLE, getTColumnDescriptors(), numClusteringCols_, name_,
        db_.getName());
    try {
      tableDescriptor.setPaimonTable(PaimonUtil.getTPaimonTable(this));
    } catch (IOException e) { throw new RuntimeException(e); }
    return tableDescriptor;
  }

  @Override
  public TImpalaTableType getTableType() { return TImpalaTableType.TABLE; }

  @Override
  public String getTableComment() { return MetadataOp.getTableComment(msTable_); }

  @Override
  public TCatalogObjectType getCatalogObjectType() {
    return TCatalogObjectType.TABLE;
  }
}
