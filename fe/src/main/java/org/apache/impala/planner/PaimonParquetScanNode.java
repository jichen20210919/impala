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

package org.apache.impala.planner;

import java.util.List;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.MultiAggregateInfo;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.HdfsPartition;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.util.paimon.PaimonHdfsScanSupport;

import com.google.common.base.Preconditions;

/**
 * Append-only Parquet Paimon scan that reuses {@link HdfsScanNode} /
 * {@code HdfsParquetScanner}. Planned partitions carry one FileDescriptor per
 * Paimon data file and partition-key literals for BE template tuples.
 */
public class PaimonParquetScanNode extends HdfsScanNode {
  private final List<HdfsPartition> plannedPartitions_;

  public PaimonParquetScanNode(PlanNodeId id, TableRef tblRef, List<Expr> conjuncts,
      MultiAggregateInfo aggInfo, List<HdfsPartition> plannedPartitions) {
    super(id, tblRef.getDesc(), conjuncts, plannedPartitions, tblRef, aggInfo,
        /*partConjuncts=*/null, /*isPartitionKeyScan=*/false);
    Preconditions.checkState(tblRef.getTable() instanceof FePaimonTable);
    Preconditions.checkNotNull(plannedPartitions);
    Preconditions.checkState(!plannedPartitions.isEmpty());
    plannedPartitions_ = plannedPartitions;
  }

  @Override
  public void init(Analyzer analyzer) throws ImpalaException {
    // Stash plan-time partitions so TTableDescriptor.hdfsTable carries key values.
    FePaimonTable table = (FePaimonTable) tbl_;
    PaimonHdfsScanSupport.setPlannedPartitions(table.getFullName(), plannedPartitions_);
    // HdfsScanNode.init does not call PlanNode.init / materializeSlots. Analysis usually
    // materializes WHERE slots, but Paimon predicates pushed only for split pruning can
    // leave the Impala conjunct SlotRefs non-materialized — force them here.
    analyzer.materializeSlots(conjuncts_);
    super.init(analyzer);
  }

  @Override
  protected String getNumPartitionString(FeFsTable table) {
    return Integer.toString(plannedPartitions_.size());
  }

  @Override
  protected int getNumPartitions(FeFsTable table) {
    return plannedPartitions_.size();
  }

  @Override
  protected String getDerivedExplainString(
      String indentPrefix, TExplainLevel detailLevel) {
    if (detailLevel.ordinal() < TExplainLevel.STANDARD.ordinal()) return "";
    return indentPrefix + "paimon parquet hdfs scan: true\n";
  }

  public List<? extends FeFsPartition> getPlannedPartitions() {
    return plannedPartitions_;
  }
}
