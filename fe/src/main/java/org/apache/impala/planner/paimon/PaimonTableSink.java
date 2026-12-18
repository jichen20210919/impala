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

import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.DescriptorTable;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.LiteralExpr;
import org.apache.impala.analysis.NumericLiteral;
import org.apache.impala.analysis.PartitionKeyValue;
import org.apache.impala.analysis.SlotDescriptor;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.PaimonCrossPartitionInsertPlanner;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.FePaimonBranchSupport;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.impala.catalog.paimon.PaimonWriteUtil;
import org.apache.impala.planner.PlanNode;
import org.apache.impala.planner.ResourceProfile;
import org.apache.impala.planner.TableSink;
import org.apache.impala.thrift.TDataSink;
import org.apache.impala.thrift.TDataSinkType;
import org.apache.impala.thrift.TExplainLevel;
import org.apache.impala.thrift.TPaimonTableSink;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TPaimonWriteType;
import org.apache.impala.thrift.TPaimonWriteTypeMode;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TTableSink;
import org.apache.impala.thrift.TTableSinkType;
import org.apache.impala.util.MathUtil;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowKind;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Sink that writes rows into a Paimon table through the JNI BatchTableWrite path or the
 * native paimon-cpp FileStoreWrite path. {@link PaimonWriteRouter} selects the path from
 * {@code PAIMON_WRITE_TYPE}. Every writer produces Paimon commit messages that catalogd
 * commits once all writers finished.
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

  private TPaimonWriteType writeType_ = null;
  private String writeFallbackReason_ = null;
  private String commitUser_ = null;
  private TPaimonCrossPartitionInsertMode crossPartitionInsertMode_ =
      TPaimonCrossPartitionInsertMode.OFF;
  private int assignedBucketOutputExprIdx_ = -1;
  private int valueKindOutputExprIdx_ = -1;
  // True if the sink compacts buckets (OPTIMIZE of a primary-key table) instead of
  // writing rows. See setCompactMode().
  private boolean compactMode_ = false;
  private PaimonOverwriteSpec overwriteSpec_ = PaimonOverwriteSpec.insert();
  private boolean hasDynamicPartitionKey_ = false;

  public void setOverwriteSpec(PaimonOverwriteSpec overwriteSpec) {
    overwriteSpec_ = Preconditions.checkNotNull(overwriteSpec);
  }

  public void setHasDynamicPartitionKey(boolean hasDynamicPartitionKey) {
    hasDynamicPartitionKey_ = hasDynamicPartitionKey;
  }

  /**
   * Uses {@link #overwriteSpec_} when set in {@link org.apache.impala.analysis.InsertStmt
   * #createDataSink()}; otherwise infers scope from analyzed partition key exprs.
   */
  private PaimonOverwriteSpec resolveOverwriteSpecForThrift() {
    if (!overwrite_) return PaimonOverwriteSpec.insert();
    if (hasDynamicPartitionKey_) {
      return PaimonOverwriteSpec.fromFinalizeParams(true, null);
    }
    if (overwriteSpec_.isOverwrite()) return overwriteSpec_;
    if (paimonTable_.partitionKeys().isEmpty()) {
      return PaimonOverwriteSpec.fromFinalizeParams(true, new HashMap<>());
    }
    String defaultName = paimonTable_.coreOptions().partitionDefaultName();
    Map<String, String> staticPart = new HashMap<>();
    List<String> partitionKeys = paimonTable_.partitionKeys();
    Preconditions.checkState(partitionKeyExprs_.size() == partitionKeys.size());
    for (int i = 0; i < partitionKeyExprs_.size(); i++) {
      Expr expr = partitionKeyExprs_.get(i);
      if (!expr.isConstant()) {
        return PaimonOverwriteSpec.fromFinalizeParams(true, null);
      }
      staticPart.put(partitionKeys.get(i),
          PartitionKeyValue.getPartitionKeyValueString(
              (LiteralExpr) expr, defaultName));
    }
    return PaimonOverwriteSpec.fromFinalizeParams(true, staticPart);
  }

  public PaimonTableSink(FeTable targetTable, List<Expr> partitionKeyExprs,
      List<Expr> outputExprs, boolean overwrite, boolean inputIsClustered, Op sinkOp) {
    this(targetTable, partitionKeyExprs, outputExprs, overwrite, inputIsClustered, sinkOp,
        null);
  }

  /**
   * 'valueKindExpr' is required for MERGE and must be null otherwise. It is a TINYINT
   * expr that evaluates to the Paimon {@link RowKind#toByteValue()} of each row, because
   * a MERGE writes UPDATE_AFTER, INSERT and DELETE rows in the same statement.
   */
  public PaimonTableSink(FeTable targetTable, List<Expr> partitionKeyExprs,
      List<Expr> outputExprs, boolean overwrite, boolean inputIsClustered, Op sinkOp,
      Expr valueKindExpr) {
    super(targetTable, sinkOp, buildSinkOutputExprs(targetTable, partitionKeyExprs,
        outputExprs));
    Preconditions.checkState(targetTable instanceof FePaimonTable);
    partitionKeyExprs_ = partitionKeyExprs;
    overwrite_ = overwrite;
    inputIsClustered_ = inputIsClustered;
    paimonTable_ = PaimonWriteUtil.getFileStoreTable((FePaimonTable) targetTable);
    Preconditions.checkNotNull(paimonTable_);
    Preconditions.checkState((sinkOp == Op.MERGE) == (valueKindExpr != null));
    if (sinkOp == Op.MERGE) {
      Preconditions.checkState(Type.TINYINT.equals(valueKindExpr.getType()));
      outputExprs_.add(valueKindExpr);
      valueKindOutputExprIdx_ = outputExprs_.size() - 1;
    } else if (sinkOp != Op.INSERT) {
      Preconditions.checkState(sinkOp == Op.UPDATE || sinkOp == Op.DELETE);
      addConstantValueKindOutputExpr(
          sinkOp == Op.UPDATE ? RowKind.UPDATE_AFTER : RowKind.DELETE);
    }
  }

  /**
   * Appends a constant TINYINT output expr holding the Paimon {@link RowKind} of every
   * row written by an UPDATE statement. The JNI writer reads it as the Arrow
   * '_VALUE_KIND' column.
   */
  private void addConstantValueKindOutputExpr(RowKind rowKind) {
    outputExprs_.add(NumericLiteral.create(rowKind.toByteValue(), Type.TINYINT));
    valueKindOutputExprIdx_ = outputExprs_.size() - 1;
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
   * Resolves JNI vs native from {@code PAIMON_WRITE_TYPE}. Idempotent.
   */
  private void resolveWriteRouting(TQueryOptions queryOptions) {
    if (writeType_ != null) return;
    crossPartitionInsertMode_ = PaimonWriteUtil.getCrossPartitionInsertMode(queryOptions);
    TPaimonWriteTypeMode mode = TPaimonWriteTypeMode.AUTO;
    if (queryOptions != null && queryOptions.isSetPaimon_write_type()) {
      mode = queryOptions.getPaimon_write_type();
    }
    if (targetTable_ instanceof FePaimonBranchSupport) {
      // The native writer opens the table by location and would commit the main
      // branch. Branch writes go through the JNI writer, which receives the
      // switched FileStoreTable.
      crossPartitionInsertMode_ = TPaimonCrossPartitionInsertMode.OFF;
      writeFallbackReason_ = "branch table";
      writeType_ = TPaimonWriteType.PAIMON_WRITE_JNI;
      return;
    }
    if (sinkOp_ != Op.INSERT) {
      // Only the JNI writer writes UPDATE_AFTER and DELETE rows (UPDATE, DELETE and
      // MERGE statements), and only to fixed
      // bucket tables, so cross-partition inserts do not apply.
      crossPartitionInsertMode_ = TPaimonCrossPartitionInsertMode.OFF;
      writeFallbackReason_ = "dml:" + sinkOp_.name().toLowerCase();
      writeType_ = TPaimonWriteType.PAIMON_WRITE_JNI;
      return;
    }
    if (compactMode_) {
      // Only the JNI writer runs the full compaction of a bucket. The rows do not write
      // data, so cross-partition inserts do not apply.
      crossPartitionInsertMode_ = TPaimonCrossPartitionInsertMode.OFF;
      writeType_ = TPaimonWriteType.PAIMON_WRITE_JNI;
      return;
    }
    writeFallbackReason_ = PaimonWriteRouter.nativeFallbackReason(mode, paimonTable_);
    if (writeFallbackReason_ == null) {
      writeType_ = TPaimonWriteType.PAIMON_WRITE_NATIVE;
    } else {
      writeType_ = TPaimonWriteType.PAIMON_WRITE_JNI;
    }
  }

  /** Sets the commit user shared with catalogd finalize params. */
  public void setCommitUser(String commitUser) {
    commitUser_ = commitUser;
  }

  /**
   * Appends the hidden {@code __paimon_assigned_bucket} slot for DISTRIBUTED
   * cross-partition KEY_DYNAMIC inserts so the JNI sink can call {@code write(row, bucket)}.
   */
  public void addDistributedAssignedBucketOutputExpr(Analyzer analyzer, PlanNode planRoot)
      throws ImpalaException {
    resolveWriteRouting(analyzer.getQueryOptions());
    if (crossPartitionInsertMode_ != TPaimonCrossPartitionInsertMode.DISTRIBUTED) return;
    Preconditions.checkState(planRoot.getTupleIds().size() == 1);
    org.apache.impala.analysis.TupleDescriptor tupleDesc =
        analyzer.getDescTbl().getTupleDesc(planRoot.getTupleIds().get(0));
    SlotDescriptor valueKindSlot =
        PaimonCrossPartitionInsertPlanner.findCrossPartitionValueKindSlot(tupleDesc);
    Preconditions.checkNotNull(valueKindSlot, "missing value-kind slot on insert row");
    SlotRef valueKindRef = new SlotRef(valueKindSlot);
    valueKindRef.analyze(analyzer);
    outputExprs_.add(valueKindRef);
    valueKindOutputExprIdx_ = outputExprs_.size() - 1;
    SlotDescriptor bucketSlot =
        PaimonCrossPartitionInsertPlanner.findCrossPartitionAssignedBucketSlot(tupleDesc);
    Preconditions.checkNotNull(bucketSlot, "missing assigned-bucket slot on insert row");
    SlotRef bucketRef = new SlotRef(bucketSlot);
    bucketRef.analyze(analyzer);
    outputExprs_.add(bucketRef);
    assignedBucketOutputExprIdx_ = outputExprs_.size() - 1;
  }

  /**
   * Makes the sink compact buckets instead of writing rows, for OPTIMIZE of a
   * primary-key table. Each row names one bucket to compact: the partition comes from
   * the partition key exprs and the bucket from 'bucketExpr', which is sent as the
   * assigned bucket. The JNI writer compacts that bucket and returns its commit messages.
   */
  public void setCompactMode(Expr bucketExpr) {
    Preconditions.checkState(sinkOp_ == Op.INSERT && !compactMode_);
    compactMode_ = true;
    outputExprs_.add(bucketExpr);
    assignedBucketOutputExprIdx_ = outputExprs_.size() - 1;
  }

  public TPaimonWriteType getWriteType(TQueryOptions queryOptions) {
    resolveWriteRouting(queryOptions);
    return writeType_;
  }

  /**
   * Returns the index of the output expr producing the value of 'field'.
   */
  private int getOutputExprIdx(DataField field) {
    Column col = targetTable_.getColumn(field.name().toLowerCase());
    Preconditions.checkNotNull(col, "Paimon field %s not found", field.name());
    int numNonClustering = targetTable_.getNonClusteringColumns().size();
    if (!targetTable_.isClusteringColumn(col)) {
      List<Column> nonClustering = targetTable_.getNonClusteringColumns();
      for (int i = 0; i < nonClustering.size(); ++i) {
        if (nonClustering.get(i).getName().equalsIgnoreCase(col.getName())) return i;
      }
    } else {
      List<Column> clustering = targetTable_.getClusteringColumns();
      for (int i = 0; i < clustering.size(); ++i) {
        if (clustering.get(i).getName().equalsIgnoreCase(col.getName())) {
          return numNonClustering + i;
        }
      }
    }
    throw new IllegalStateException(String.format(
        "No sink output expr for Paimon field %s", field.name()));
  }

  @Override
  public void appendSinkExplainString(String prefix, String detailPrefix,
      TQueryOptions queryOptions, TExplainLevel explainLevel, StringBuilder output) {
    resolveWriteRouting(queryOptions);
    StringBuilder detail = new StringBuilder();
    detail.append(", OVERWRITE=").append(overwrite_);
    if (compactMode_) detail.append(", COMPACT=true");
    if (!partitionKeyExprs_.isEmpty()) {
      List<String> keys = new ArrayList<>();
      for (Expr expr : partitionKeyExprs_) keys.add(expr.toSql());
      detail.append(", PARTITION-KEYS=(").append(String.join(",", keys)).append(")");
    }
    String opLabel = sinkOp_ == Op.INSERT ?
        "WRITE TO" : sinkOp_.toExplainString();
    output.append(String.format("%s%s PAIMON [%s%s]\n", prefix, opLabel,
        targetTable_.getFullName(), detail));
    if (explainLevel.ordinal() > TExplainLevel.MINIMAL.ordinal()) {
      String writeTypeStr =
          writeType_ == TPaimonWriteType.PAIMON_WRITE_NATIVE ? "native" : "jni";
      output.append(detailPrefix).append("write-type=").append(writeTypeStr)
          .append(" bucket-mode=").append(paimonTable_.bucketMode())
          .append(" write-only=").append(PaimonWriteUtil.useWriteOnly(paimonTable_));
      if (writeType_ == TPaimonWriteType.PAIMON_WRITE_JNI
          && writeFallbackReason_ != null
          && !PaimonWriteRouter.JNI_OVERRIDE_REASON.equals(writeFallbackReason_)) {
        output.append(" write-fallback=").append(writeFallbackReason_);
      }
      if (paimonTable_.bucketMode() == BucketMode.KEY_DYNAMIC
          && queryOptions != null
          && PaimonWriteUtil.isCrossPartitionUpsert(paimonTable_)) {
        TPaimonCrossPartitionInsertMode cpMode =
            PaimonWriteUtil.getCrossPartitionInsertMode(queryOptions);
        if (cpMode == TPaimonCrossPartitionInsertMode.SINGLE
            || cpMode == TPaimonCrossPartitionInsertMode.DISTRIBUTED) {
          output.append(" cross-partition-insert-mode=").append(cpMode.name());
        }
      }
      output.append("\n");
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
    resolveWriteRouting(queryOptions);
    processingCost_ = computeDefaultProcessingCost();
  }

  @Override
  public void computeResourceProfile(TQueryOptions queryOptions) {
    resolveWriteRouting(queryOptions);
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
    // Planning always runs computeResourceProfile / explain before thrift; default AUTO.
    if (writeType_ == null) resolveWriteRouting(null);
    TPaimonTableSink paimonSink = new TPaimonTableSink();
    paimonSink.setTable_location(paimonTable_.location().toString());
    PaimonOverwriteSpec overwriteSpec = resolveOverwriteSpecForThrift();
    if (overwrite_) {
      paimonSink.setIs_overwrite(true);
      overwriteSpec.applyToTableSink(paimonSink);
    }
    paimonSink.setWrite_options(
        PaimonWriteUtil.getWriteOptions(paimonTable_, overwriteSpec));
    List<String> fieldNames = new ArrayList<>();
    List<Integer> fieldToOutputExpr = new ArrayList<>();
    List<Integer> timestampPrecisions = new ArrayList<>();
    List<Boolean> isTimestampLtz = new ArrayList<>();
    for (DataField field : paimonTable_.rowType().getFields()) {
      fieldNames.add(field.name());
      fieldToOutputExpr.add(getOutputExprIdx(field));
      timestampPrecisions.add(PaimonWriteUtil.getTimestampPrecision(field));
      isTimestampLtz.add(field.type().getTypeRoot()
          == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    }
    paimonSink.setField_names(fieldNames);
    paimonSink.setField_to_output_expr(fieldToOutputExpr);
    paimonSink.setField_timestamp_precision(timestampPrecisions);
    paimonSink.setField_is_timestamp_ltz(isTimestampLtz);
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
    paimonSink.setWrite_type(writeType_);
    if (writeType_ == TPaimonWriteType.PAIMON_WRITE_JNI) {
      paimonSink.setJni_tbl_obj(
          ByteBuffer.wrap(SerializationUtils.serialize(paimonTable_)));
      if (writeFallbackReason_ != null) {
        paimonSink.setWrite_fallback_reason(writeFallbackReason_);
      }
    }
    if (crossPartitionInsertMode_ != TPaimonCrossPartitionInsertMode.OFF) {
      paimonSink.setCross_partition_insert_mode(crossPartitionInsertMode_);
    }
    if (assignedBucketOutputExprIdx_ >= 0) {
      paimonSink.setAssigned_bucket_output_expr_idx(assignedBucketOutputExprIdx_);
    }
    if (compactMode_) paimonSink.setCompact_mode(true);
    if (valueKindOutputExprIdx_ >= 0) {
      paimonSink.setValue_kind_output_expr_idx(valueKindOutputExprIdx_);
    }
    if (commitUser_ != null) paimonSink.setCommit_user(commitUser_);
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
    int numDataCols = targetTable_.getNonClusteringColumns().size()
        + targetTable_.getNumClusteringCols();
    Preconditions.checkState(outputExprs_.size() >= numDataCols);
    // Omit DISTRIBUTED KEY_DYNAMIC metadata slots from lineage.
    exprs.addAll(outputExprs_.subList(0, numDataCols));
  }
}
