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

import org.apache.impala.catalog.paimon.PaimonCrossPartitionOverwriteScope;
import org.apache.impala.catalog.paimon.PaimonCrossPartitionStatementMode;
import org.apache.impala.common.ImpalaRuntimeException;

import org.apache.paimon.crosspartition.GlobalIndexAssigner;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.utils.CloseableIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

import org.apache.paimon.types.RowType;

/**
 * KEY_DYNAMIC (cross-partition PK) write path using Paimon's {@link GlobalIndexAssigner}
 * on a single task. Mirrors Spark's {@code GlobalDynamicBucketProcessor} bootstrap +
 * assign + {@code BatchTableWrite.write(row, bucket)} semantics for phase-1 SINGLE
 * gather mode.
 */
public class PaimonKeyDynamicWriter implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonKeyDynamicWriter.class);

  private static final int NUM_ASSIGNERS = 1;
  private static final int ASSIGN_ID = 0;

  private static final String OUT_OF_SCOPE_OVERWRITE_MSG =
      "cross-partition INSERT OVERWRITE conflicts with an existing key in another "
          + "partition";

  private final FileStoreTable table_;
  private final GlobalIndexAssigner assigner_;
  private final BatchTableWrite tableWrite_;
  private final PaimonCrossPartitionStatementMode statementMode_;
  private final Map<String, String> staticOverwriteScope_;
  private final Map<String, Map<String, String>> existingPartitionByTrimmedPk_ =
      new HashMap<>();
  private final Set<String> dynamicOverwriteTouchedPartitions_ = new HashSet<>();

  public PaimonKeyDynamicWriter(
      FileStoreTable table, BatchTableWrite tableWrite, IOManager ioManager)
      throws Exception {
    this(table, tableWrite, ioManager, null,
        PaimonCrossPartitionStatementMode.UPSERT_INSERT);
  }

  /**
   * @param rowBucketWriter when non-null, invoked instead of {@link BatchTableWrite#write}
   *     for assigned-bucket rows (e.g. full-compaction {@code writeAndReturn} tracking).
   */
  public PaimonKeyDynamicWriter(FileStoreTable table, BatchTableWrite tableWrite,
      IOManager ioManager, BiConsumer<InternalRow, Integer> rowBucketWriter)
      throws Exception {
    this(table, tableWrite, ioManager, rowBucketWriter,
        PaimonCrossPartitionStatementMode.UPSERT_INSERT, null);
  }

  public PaimonKeyDynamicWriter(FileStoreTable table, BatchTableWrite tableWrite,
      IOManager ioManager, BiConsumer<InternalRow, Integer> rowBucketWriter,
      PaimonCrossPartitionStatementMode statementMode) throws Exception {
    this(table, tableWrite, ioManager, rowBucketWriter, statementMode, null);
  }

  public PaimonKeyDynamicWriter(FileStoreTable table, BatchTableWrite tableWrite,
      IOManager ioManager, BiConsumer<InternalRow, Integer> rowBucketWriter,
      PaimonCrossPartitionStatementMode statementMode,
      Map<String, String> staticOverwriteScope) throws Exception {
    table_ = table;
    statementMode_ = statementMode;
    staticOverwriteScope_ = staticOverwriteScope == null || staticOverwriteScope.isEmpty()
        ? null
        : Map.copyOf(staticOverwriteScope);
    tableWrite_ = tableWrite;
    BiConsumer<InternalRow, Integer> writeFn = rowBucketWriter != null
        ? rowBucketWriter
        : (row, bucket) -> {
            try {
              tableWrite_.write(row, bucket);
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
          };
    assigner_ = new GlobalIndexAssigner(table);
    assigner_.open(
        /*offHeapMemory=*/0,
        /*compactionExecutor=*/null,
        ioManager,
        NUM_ASSIGNERS,
        ASSIGN_ID,
        (InternalRow row, Integer bucket) -> {
          try {
            writeFn.accept(row, bucket);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
    if (statementMode_ != PaimonCrossPartitionStatementMode.OVERWRITE_WHOLE_TABLE) {
      RowType bootstrapType = IndexBootstrap.bootstrapType(table.schema());
      IndexBootstrap indexBootstrap = new IndexBootstrap(table);
      try (RecordReader<InternalRow> reader = indexBootstrap.bootstrap(1, 0)) {
        reader.forEachRemaining(row -> {
          try {
            if (statementMode_ == PaimonCrossPartitionStatementMode.OVERWRITE_SCOPED) {
              String pk = PaimonCrossPartitionOverwriteScope.trimmedPrimaryKeyString(
                  table, row, bootstrapType);
              Map<String, String> part =
                  PaimonCrossPartitionOverwriteScope.partitionValuesFromRow(
                      table, row, bootstrapType);
              existingPartitionByTrimmedPk_.put(pk, part);
            }
            assigner_.bootstrapKey(row);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
      }
    }
    LOG.info("Opened Paimon KEY_DYNAMIC writer for {} ({})", table.name(), statementMode_);
  }

  public void write(InternalRow row) throws Exception {
    checkScopedOverwriteConflict(row);
    assigner_.processInput(row);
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

  /** Finishes assigner bookkeeping before {@link BatchTableWrite#prepareCommit()}. */
  public void finishAssigner() throws Exception {
    try (CloseableIterator<BinaryRow> emit = assigner_.endBoostrapWithoutEmit(true)) {
      while (emit.hasNext()) {
        assigner_.processInput(emit.next());
      }
    }
  }

  @Override
  public void close() throws Exception {
    assigner_.close();
  }
}