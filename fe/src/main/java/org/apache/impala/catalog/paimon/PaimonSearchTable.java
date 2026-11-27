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

package org.apache.impala.catalog.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.impala.catalog.ArrayType;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.StructType;
import org.apache.impala.catalog.Type;
import org.apache.impala.planner.paimon.PaimonSearchSpec;
import org.apache.impala.thrift.TColumnDescriptor;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.thrift.TTableType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Virtual FePaimonTable for {@code paimon_vector_search} /
 * {@code paimon_fulltext_search}: the base table schema plus
 * {@link PaimonSearchSpec#SEARCH_SCORE_COLUMN}.
 */
public class PaimonSearchTable extends ForwardingFePaimonTable {
  private final PaimonSearchSpec searchSpec_;
  private final ArrayList<Column> colsByPos_ = new ArrayList<>();
  private final Map<String, Column> colsByName_ = new HashMap<>();
  private final ArrayType type_ = new ArrayType(new StructType());
  private final int numClusteringCols_;

  public PaimonSearchTable(FePaimonTable base, PaimonSearchSpec searchSpec) {
    super(base);
    Preconditions.checkNotNull(searchSpec);
    searchSpec_ = searchSpec;
    numClusteringCols_ = base.getNumClusteringCols();
    for (Column col : base.getColumns()) {
      addColumn(col);
    }
    PaimonColumn scoreCol = new PaimonColumn(PaimonSearchSpec.SEARCH_SCORE_COLUMN,
        Type.FLOAT, "Paimon search score", colsByPos_.size(),
        PaimonSearchSpec.SEARCH_SCORE_FIELD_ID, false);
    addColumn(scoreCol);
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

  public PaimonSearchSpec getSearchSpec() { return searchSpec_; }

  @Override
  public ArrayType getType() { return type_; }

  @Override
  public List<Column> getColumns() { return colsByPos_; }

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
  public int getNumClusteringCols() { return numClusteringCols_; }

  @Override
  public boolean isClusteringColumn(Column c) {
    return c.getPosition() < numClusteringCols_;
  }

  @Override
  public Column getColumn(String name) { return colsByName_.get(name.toLowerCase()); }

  @Override
  public TTableDescriptor toThriftDescriptor(
      int tableId, Set<Long> referencedPartitions) {
    List<TColumnDescriptor> colDescs = new ArrayList<>();
    for (Column col : colsByPos_) { colDescs.add(col.toDescriptor()); }
    TTableDescriptor tableDescriptor = new TTableDescriptor(tableId,
        TTableType.PAIMON_TABLE, colDescs, numClusteringCols_, getName(),
        getDb().getName());
    try {
      tableDescriptor.setPaimonTable(PaimonUtil.getTPaimonTable(getBase()));
    } catch (IOException e) { throw new RuntimeException(e); }
    return tableDescriptor;
  }
}
