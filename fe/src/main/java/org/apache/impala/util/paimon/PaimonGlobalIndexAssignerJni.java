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

package org.apache.impala.util.paimon;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.catalog.paimon.PaimonCrossPartitionOverwriteScope;
import org.apache.impala.catalog.paimon.PaimonCrossPartitionStatementMode;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.JniUtil;
import org.apache.impala.util.JsonUtil;
import org.apache.paimon.arrow.reader.ArrowBatchReader;
import org.apache.paimon.arrow.vector.ArrowCStruct;
import org.apache.paimon.crosspartition.GlobalIndexAssigner;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * JNI bridge for per-fragment {@link GlobalIndexAssigner} on DISTRIBUTED cross-partition
 * KEY_DYNAMIC inserts.
 */
public class PaimonGlobalIndexAssignerJni implements AutoCloseable {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonGlobalIndexAssignerJni.class);

  private static final byte RECORD_KIND_ROW = 0;
  private static final byte RECORD_KIND_KEY_PART = 1;

  private static final String OUT_OF_SCOPE_OVERWRITE_MSG =
      "cross-partition INSERT OVERWRITE conflicts with an existing key in another "
          + "partition";

  private static final class EmittedRow {
    final GenericRow row;
    final int bucket;

    EmittedRow(GenericRow row, int bucket) {
      this.row = row;
      this.bucket = bucket;
    }
  }

  private final FileStoreTable table_;
  private final BufferAllocator allocator_;
  private final ArrowBatchReader inputReader_;
  private final GlobalIndexAssigner assigner_;
  private final IOManager ioManager_;
  private final PaimonArrowFormatNativeWriter outputWriter_;
  private final InternalRow.FieldGetter[] fieldGetters_;
  private final RowType bootstrapType_;
  private final InternalRow.FieldGetter[] bootstrapFieldGetters_;
  private final int bootstrapBucketFieldIdx_;
  private final int batchSize_;
  private final Deque<EmittedRow> emitQueue_ = new ArrayDeque<>();
  private boolean ingestFinished_;
  // True after a batch was exported and BE has since called drain again (imported it).
  private boolean priorExportImportedByBe_;
  private PaimonCrossPartitionStatementMode statementMode_ =
      PaimonCrossPartitionStatementMode.UPSERT_INSERT;
  private Map<String, String> staticOverwriteScope_;
  private final Map<String, Map<String, String>> existingPartitionByTrimmedPk_ =
      new HashMap<>();
  private final Set<String> dynamicOverwriteTouchedPartitions_ = new HashSet<>();

  public PaimonGlobalIndexAssignerJni(byte[] jniTblObj, int batchSize) {
    batchSize_ = batchSize;
    Table t = SerializationUtils.deserialize(jniTblObj);
    if (!(t instanceof FileStoreTable)) {
      throw new RuntimeException("Paimon assigner requires FileStoreTable");
    }
    table_ = (FileStoreTable) t;
    allocator_ = new RootAllocator(Long.MAX_VALUE);
    inputReader_ = new ArrowBatchReader(table_.rowType(), true);
    RowType rowType = table_.rowType();
    fieldGetters_ = new InternalRow.FieldGetter[rowType.getFieldCount()];
    for (int i = 0; i < fieldGetters_.length; i++) {
      fieldGetters_[i] = InternalRow.createFieldGetter(
          rowType.getFields().get(i).type(), i);
    }
    bootstrapType_ = IndexBootstrap.bootstrapType(table_.schema());
    bootstrapFieldGetters_ =
        new InternalRow.FieldGetter[bootstrapType_.getFieldCount()];
    int bucketFieldIdx = -1;
    for (int i = 0; i < bootstrapFieldGetters_.length; i++) {
      DataField field = bootstrapType_.getFields().get(i);
      bootstrapFieldGetters_[i] =
          InternalRow.createFieldGetter(field.type(), i);
      if (IndexBootstrap.BUCKET_FIELD.equals(field.name())) bucketFieldIdx = i;
    }
    bootstrapBucketFieldIdx_ = bucketFieldIdx;
    outputWriter_ = new PaimonArrowFormatNativeWriter(
        rowType, batchSize, /*caseSensitive=*/true, allocator_, /*writeRowKind=*/true);
    assigner_ = new GlobalIndexAssigner(table_);
    ioManager_ = IOManager.create(System.getProperty("java.io.tmpdir"));
  }

  public void open(int numAssigners, int assignId) throws Exception {
    open(numAssigners, assignId,
        PaimonCrossPartitionStatementMode.UPSERT_INSERT.ordinal(), null);
  }

  public void open(int numAssigners, int assignId, int statementModeOrdinal,
      String staticOverwritePartitionJson) throws Exception {
    JniUtil.setContextClassLoaderForThisThread(this.getClass().getClassLoader());
    PaimonCrossPartitionStatementMode[] modes =
        PaimonCrossPartitionStatementMode.values();
    if (statementModeOrdinal < 0 || statementModeOrdinal >= modes.length) {
      throw new ImpalaRuntimeException(
          "Invalid cross-partition statement mode: " + statementModeOrdinal);
    }
    statementMode_ = modes[statementModeOrdinal];
    staticOverwriteScope_ = null;
    if (statementMode_ == PaimonCrossPartitionStatementMode.OVERWRITE_SCOPED
        && staticOverwritePartitionJson != null
        && !staticOverwritePartitionJson.isEmpty()) {
      Map<String, String> staticPart =
          JsonUtil.convertJSONToPropertyMap(staticOverwritePartitionJson);
      if (staticPart != null && !staticPart.isEmpty()) {
        staticOverwriteScope_ = Map.copyOf(staticPart);
      }
    }
    assigner_.open(
        /*offHeapMemory=*/0,
        /*compactionExecutor=*/null,
        ioManager_,
        numAssigners,
        assignId,
        (InternalRow row, Integer bucket) -> emitQueue_.add(
            new EmittedRow(copyRow(row), bucket)));
    if (statementMode_ == PaimonCrossPartitionStatementMode.OVERWRITE_SCOPED) {
      loadConflictIndex();
    }
    LOG.info("Opened Paimon global index assigner for {} (numAssigners={}, assignId={},"
            + " mode={})",
        table_.name(), numAssigners, assignId, statementMode_);
  }

  private void loadConflictIndex() throws Exception {
    IndexBootstrap indexBootstrap = new IndexBootstrap(table_);
    try (RecordReader<InternalRow> reader = indexBootstrap.bootstrap(1, 0)) {
      reader.forEachRemaining(row -> {
        String pk = PaimonCrossPartitionOverwriteScope.trimmedPrimaryKeyString(
            table_, row, bootstrapType_);
        Map<String, String> part =
            PaimonCrossPartitionOverwriteScope.partitionValuesFromRow(
                table_, row, bootstrapType_);
        existingPartitionByTrimmedPk_.put(pk, part);
      });
    }
  }

  public void ingestBatch(long schemaAddr, long arrayAddr, byte[] recordKinds,
      int[] keyPartBuckets) throws Exception {
    if (ingestFinished_) {
      throw new IllegalStateException("Paimon assigner ingest already finished");
    }
    try (BufferAllocator ingestBatchAllocator = allocator_.newChildAllocator(
             "assigner-ingest-batch", 0, Long.MAX_VALUE);
         ArrowSchema schema = ArrowSchema.wrap(schemaAddr);
         ArrowArray array = ArrowArray.wrap(arrayAddr);
         VectorSchemaRoot root = Data.importVectorSchemaRoot(
             ingestBatchAllocator, array, schema, null)) {
      int rowIdx = 0;
      for (InternalRow row : inputReader_.readBatch(root)) {
        if (recordKinds == null || rowIdx >= recordKinds.length) {
          throw new ImpalaRuntimeException("Missing record kind for assigner batch row");
        }
        int rowIndex = rowIdx++;
        byte kind = recordKinds[rowIndex];
        if (kind == RECORD_KIND_KEY_PART) {
          if (statementMode_ != PaimonCrossPartitionStatementMode.UPSERT_INSERT) {
            throw new ImpalaRuntimeException(
                "KEY_PART rows are not supported for Paimon cross-partition "
                    + statementMode_);
          }
          int bucket = 0;
          if (keyPartBuckets != null && rowIndex < keyPartBuckets.length) {
            bucket = keyPartBuckets[rowIndex];
          }
          assigner_.bootstrapKey(toBootstrapKeyRow(row, bucket));
        } else if (kind == RECORD_KIND_ROW) {
          checkScopedOverwriteConflict(row);
          assigner_.processInput(row);
        } else {
          throw new ImpalaRuntimeException(
              "Unexpected Paimon cross-partition record kind: " + kind);
        }
      }
    }
  }

  private void checkScopedOverwriteConflict(InternalRow row) throws ImpalaRuntimeException {
    if (statementMode_ != PaimonCrossPartitionStatementMode.OVERWRITE_SCOPED) {
      return;
    }
    Map<String, String> partitionIn =
        PaimonCrossPartitionOverwriteScope.partitionValuesFromRow(
            table_, row, table_.rowType());
    String pk = PaimonCrossPartitionOverwriteScope.trimmedPrimaryKeyString(
        table_, row, table_.rowType());
    Map<String, String> existing = existingPartitionByTrimmedPk_.get(pk);
    if (staticOverwriteScope_ != null) {
      if (existing != null && !PaimonCrossPartitionOverwriteScope.partitionsMatchScope(
            existing, staticOverwriteScope_)) {
        throw new ImpalaRuntimeException(OUT_OF_SCOPE_OVERWRITE_MSG);
      }
      return;
    }
    if (existing != null
        && !PaimonCrossPartitionOverwriteScope.partitionsEqual(existing, partitionIn)) {
      String existingFp =
          PaimonCrossPartitionOverwriteScope.partitionFingerprint(table_, existing);
      if (!dynamicOverwriteTouchedPartitions_.contains(existingFp)) {
        throw new ImpalaRuntimeException(OUT_OF_SCOPE_OVERWRITE_MSG);
      }
    }
    dynamicOverwriteTouchedPartitions_.add(
        PaimonCrossPartitionOverwriteScope.partitionFingerprint(table_, partitionIn));
  }

  public void finishIngest() throws Exception {
    if (ingestFinished_) return;
    // Match SINGLE-mode {@link PaimonKeyDynamicWriter#finishAssigner()}: drain bootstrap
    // leftovers through processInput so the assigner callback emits changelog rows.
    try (CloseableIterator<BinaryRow> bootstrapEmit =
        assigner_.endBoostrapWithoutEmit(true)) {
      while (bootstrapEmit.hasNext()) {
        assigner_.processInput(bootstrapEmit.next());
      }
    }
    ingestFinished_ = true;
  }

  /**
   * Exports one Arrow batch of assigned rows. {@code buckets} is filled for each returned
   * row. {@code addresses} is [schemaAddr, arrayAddr, allocatedBytes]. Returns 0 if done.
   */
  public int drainOutputBatch(long[] addresses, int[] buckets, int maxRows)
      throws Exception {
    if (!ingestFinished_) {
      throw new IllegalStateException("finishIngest() required before drainOutputBatch");
    }
    if (maxRows <= 0) return 0;
    if (!outputWriter_.empty()) outputWriter_.reset();
    if (priorExportImportedByBe_) outputWriter_.release();
    if (outputWriter_.empty() && emitQueue_.isEmpty() && !outputWriter_.hasPending()) {
      return 0;
    }
    if (outputWriter_.empty() && outputWriter_.hasPending()) {
      if (!outputWriter_.drainPending()) return 0;
    }
    List<Integer> batchBuckets = new ArrayList<>();
    while (batchBuckets.size() < maxRows && (!emitQueue_.isEmpty()
        || outputWriter_.hasPending())) {
      if (emitQueue_.isEmpty()) {
        if (!outputWriter_.drainPending()) break;
        continue;
      }
      EmittedRow next = emitQueue_.poll();
      if (!outputWriter_.write(next.row)) {
        emitQueue_.addFirst(next);
        break;
      }
      batchBuckets.add(next.bucket);
    }
    if (batchBuckets.isEmpty()) return 0;
    if (buckets != null) {
      for (int i = 0; i < batchBuckets.size() && i < buckets.length; ++i) {
        buckets[i] = batchBuckets.get(i);
      }
    }
    ArrowCStruct cStruct = outputWriter_.flush();
    addresses[0] = cStruct.schemaAddress();
    addresses[1] = cStruct.arrayAddress();
    addresses[2] = outputWriter_.getAllocator().getAllocatedMemory();
    priorExportImportedByBe_ = true;
    return batchBuckets.size();
  }

  private InternalRow toBootstrapKeyRow(InternalRow inputRow, int bucket) {
    GenericRow out = new GenericRow(bootstrapType_.getFieldCount());
    for (int i = 0; i < bootstrapType_.getFieldCount(); i++) {
      if (i == bootstrapBucketFieldIdx_) {
        out.setField(i, bucket);
        continue;
      }
      String name = bootstrapType_.getFields().get(i).name();
      int inputIdx = table_.rowType().getFieldIndex(name);
      if (inputIdx >= 0 && !inputRow.isNullAt(inputIdx)) {
        out.setField(i, fieldGetters_[inputIdx].getFieldOrNull(inputRow));
      }
    }
    return out;
  }

  private GenericRow copyRow(InternalRow row) {
    GenericRow out = new GenericRow(fieldGetters_.length);
    out.setRowKind(row.getRowKind());
    for (int i = 0; i < fieldGetters_.length; i++) {
      if (!row.isNullAt(i)) {
        out.setField(i, fieldGetters_[i].getFieldOrNull(row));
      }
    }
    return out;
  }

  @Override
  public void close() {
    try {
      assigner_.close();
    } catch (IOException e) {
      LOG.warn("Failed to close Paimon global index assigner", e);
    }
    try {
      ioManager_.close();
    } catch (Exception e) {
      LOG.warn("Failed to close Paimon assigner IOManager", e);
    }
    if (!outputWriter_.empty()) outputWriter_.reset();
    if (priorExportImportedByBe_) outputWriter_.release();
    PaimonUtil.closeQuitely(outputWriter_);
    if (allocator_.getAllocatedMemory() > 0) {
      LOG.warn("Paimon assigner ingest allocator leaked {} bytes at close: {}",
          allocator_.getAllocatedMemory(), allocator_.toVerboseString());
    }
    PaimonUtil.closeQuitely(allocator_);
  }
}