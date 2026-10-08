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

package org.apache.impala.planner.paimon;

import com.google.common.base.Preconditions;

import org.apache.impala.analysis.DescriptorTable;
import org.apache.impala.analysis.Expr;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.planner.PlanNode;
import org.apache.impala.planner.ResourceProfile;
import org.apache.impala.planner.TableSink;
import org.apache.impala.thrift.TDataSink;
import org.apache.impala.thrift.TDataSinkType;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonTableSink;
import org.apache.impala.thrift.TPaimonTypeNodeInfo;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TTableSink;
import org.apache.impala.thrift.TTableSinkType;
import org.apache.impala.util.MathUtil;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.List;

/**
 * Sink that writes rows into a Paimon table with paimon-cpp. Every writer produces
 * Paimon commit messages that are committed by catalogd once all writers finished.
 *
 * The output exprs sent to the backend are the exprs of the non-partition columns
 * (in Impala column order) followed by the partition key exprs (in Paimon partition
 * key order). 'field_to_output_expr' maps each Paimon field to its output expr.
 */
public class PaimonTableSink extends TableSink {
  // Upper bound of concurrently open Paimon writers assumed for memory estimation.
  private static final int MAX_ESTIMATED_OPEN_WRITERS = 16;

  private final List<Expr> partitionKeyExprs_;
  private final boolean overwrite_;
  private final boolean inputIsClustered_;
  private final FileStoreTable paimonTable_;

  public PaimonTableSink(FeTable targetTable, List<Expr> partitionKeyExprs,
      List<Expr> outputExprs, boolean overwrite, boolean inputIsClustered, Op sinkOp) {
    super(targetTable, sinkOp, buildSinkOutputExprs(targetTable, partitionKeyExprs,
        outputExprs));
    Preconditions.checkState(targetTable instanceof FePaimonTable);
    partitionKeyExprs_ = partitionKeyExprs;
    overwrite_ = overwrite;
    inputIsClustered_ = inputIsClustered;
    paimonTable_ = PaimonWriteUtil.getFileStoreTable((FePaimonTable) targetTable);
    Preconditions.checkNotNull(paimonTable_);
  }

  private static List<Expr> buildSinkOutputExprs(FeTable table,
      List<Expr> partitionKeyExprs, List<Expr> resultExprs) {
    int numNonClusteringCols = table.getNonClusteringColumns().size();
    Preconditions.checkState(partitionKeyExprs.size() == table.getNumClusteringCols());
    Preconditions.checkState(resultExprs.size() >= numNonClusteringCols);
    List<Expr> result = new ArrayList<>(resultExprs.subList(0, numNonClusteringCols));
    result.addAll(partitionKeyExprs);
    return result;
  }

  /**
   * Adds the nodes of 'type' to 'nodes' in pre-order, see
   * TPaimonTableSink.field_type_nodes.
   */
  private static void addTypeNodes(DataType type, List<TPaimonTypeNodeInfo> nodes) {
    nodes.add(new TPaimonTypeNodeInfo(PaimonWriteUtil.getTimestampPrecision(type),
        type.getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE));
    if (type instanceof ArrayType) {
      addTypeNodes(((ArrayType) type).getElementType(), nodes);
    } else if (type instanceof MapType) {
      addTypeNodes(((MapType) type).getKeyType(), nodes);
      addTypeNodes(((MapType) type).getValueType(), nodes);
    } else if (type instanceof RowType) {
      for (DataField field : ((RowType) type).getFields()) {
        addTypeNodes(field.type(), nodes);
      }
    }
  }

  /**
   * Returns the index of the output expr producing the value of 'field'.
   */
  private int getOutputExprIdx(DataField field) {
    Column col = targetTable_.getColumn(field.name().toLowerCase());
    Preconditions.checkNotNull(col, "Paimon field %s not found", field.name());
    int numClusteringCols = targetTable_.getNumClusteringCols();
    int numNonClusteringCols = targetTable_.getNonClusteringColumns().size();
    if (col.getPosition() < numClusteringCols) {
      return numNonClusteringCols + col.getPosition();
    }
    return col.getPosition() - numClusteringCols;
  }

  @Override
  public void appendSinkExplainString(String prefix, String detailPrefix,
      TQueryOptions queryOptions, TExplainLevel explainLevel, StringBuilder output) {
    StringBuilder detail = new StringBuilder();
    detail.append(", OVERWRITE=").append(overwrite_);
    if (!partitionKeyExprs_.isEmpty()) {
      List<String> keys = new ArrayList<>();
      for (Expr expr : partitionKeyExprs_) keys.add(expr.toSql());
      detail.append(", PARTITION-KEYS=(").append(String.join(",", keys)).append(")");
    }
    output.append(String.format("%s%s PAIMON [%s%s]\n", prefix, sinkOp_.toExplainString(),
        targetTable_.getFullName(), detail));
    if (explainLevel.ordinal() > TExplainLevel.MINIMAL.ordinal()) {
      output.append(detailPrefix).append("bucket-mode=")
          .append(paimonTable_.bucketMode())
          .append(" write-only=").append(PaimonWriteUtil.useWriteOnly(paimonTable_))
          .append("\n");
    }
    if (explainLevel.ordinal() >= TExplainLevel.EXTENDED.ordinal()) {
      output.append(detailPrefix + "output exprs: ")
          .append(Expr.getExplainString(outputExprs_, explainLevel) + "\n");
    }
  }

  @Override
  protected String getLabel() {
    return "PAIMON WRITER";
  }

  @Override
  public void computeProcessingCost(TQueryOptions queryOptions) {
    processingCost_ = computeDefaultProcessingCost();
  }

  @Override
  public void computeResourceProfile(TQueryOptions queryOptions) {
    CoreOptions options = paimonTable_.coreOptions();
    long perWriterMem = paimonTable_.primaryKeys().isEmpty()
        ? options.targetFileSize(false) : options.writeBufferSize();
    long numOpenWriters = 1;
    if (!inputIsClustered_ && !partitionKeyExprs_.isEmpty()) {
      numOpenWriters = fragment_.getPerInstanceNdv(partitionKeyExprs_, false);
      if (numOpenWriters <= 0) numOpenWriters = MAX_ESTIMATED_OPEN_WRITERS;
    }
    if (paimonTable_.bucketMode() == BucketMode.HASH_FIXED) {
      numOpenWriters = MathUtil.multiplyCardinalities(numOpenWriters, options.bucket());
    }
    numOpenWriters = Math.min(numOpenWriters, MAX_ESTIMATED_OPEN_WRITERS);
    long perInstanceMemEstimate =
        MathUtil.multiplyCardinalities(numOpenWriters, perWriterMem);
    PlanNode inputNode = fragment_.getPlanRoot();
    if (inputNode.getCardinality() != -1 && inputNode.getAvgRowSize() != -1) {
      long perInstanceInputCardinality =
          Math.max(1L, inputNode.getCardinality() / fragment_.getNumInstances());
      long perInstanceInputBytes =
          (long) Math.ceil(perInstanceInputCardinality * inputNode.getAvgRowSize());
      perInstanceMemEstimate = Math.min(perInstanceInputBytes, perInstanceMemEstimate);
    }
    resourceProfile_ = ResourceProfile.noReservation(perInstanceMemEstimate);
  }

  @Override
  protected void toThriftImpl(TDataSink tsink) {
    TPaimonTableSink paimonSink = new TPaimonTableSink();
    paimonSink.setTable_location(paimonTable_.location().toString());
    paimonSink.setWrite_options(PaimonWriteUtil.getWriteOptions(paimonTable_));
    List<String> fieldNames = new ArrayList<>();
    List<Integer> fieldToOutputExpr = new ArrayList<>();
    List<List<TPaimonTypeNodeInfo>> fieldTypeNodes = new ArrayList<>();
    for (DataField field : paimonTable_.rowType().getFields()) {
      fieldNames.add(field.name());
      fieldToOutputExpr.add(getOutputExprIdx(field));
      List<TPaimonTypeNodeInfo> nodes = new ArrayList<>();
      addTypeNodes(field.type(), nodes);
      fieldTypeNodes.add(nodes);
    }
    paimonSink.setField_names(fieldNames);
    paimonSink.setField_to_output_expr(fieldToOutputExpr);
    paimonSink.setField_type_nodes(fieldTypeNodes);
    paimonSink.setPartition_keys(paimonTable_.partitionKeys());
    paimonSink.setNum_buckets(paimonTable_.coreOptions().bucket());
    if (paimonTable_.bucketMode() == BucketMode.HASH_FIXED) {
      List<Integer> bucketKeyPos = new ArrayList<>();
      for (String key : PaimonWriteUtil.getBucketKeys(paimonTable_)) {
        bucketKeyPos.add(paimonTable_.rowType().getFieldIndex(key));
      }
      paimonSink.setBucket_key_field_pos(bucketKeyPos);
    }
    paimonSink.setIs_pk_table(!paimonTable_.primaryKeys().isEmpty());
    paimonSink.setPartition_default_name(
        paimonTable_.coreOptions().partitionDefaultName());
    TTableSink tTableSink = new TTableSink(DescriptorTable.TABLE_SINK_ID,
        TTableSinkType.PAIMON, sinkOp_.toThrift());
    tTableSink.setPaimon_table_sink(paimonSink);
    tsink.table_sink = tTableSink;
    tsink.output_exprs = Expr.treesToThrift(outputExprs_);
  }

  @Override
  protected TDataSinkType getSinkType() {
    return TDataSinkType.TABLE_SINK;
  }

  @Override
  public void collectExprsForLineage(List<Expr> exprs) {
    exprs.addAll(outputExprs_);
  }
}
