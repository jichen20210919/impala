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

import org.apache.impala.catalog.paimon.PaimonCrossPartitionStatementMode;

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

import java.util.function.BiConsumer;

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

  private final GlobalIndexAssigner assigner_;
  private final BatchTableWrite tableWrite_;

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
        PaimonCrossPartitionStatementMode.UPSERT_INSERT);
  }

  public PaimonKeyDynamicWriter(FileStoreTable table, BatchTableWrite tableWrite,
      IOManager ioManager, BiConsumer<InternalRow, Integer> rowBucketWriter,
      PaimonCrossPartitionStatementMode statementMode) throws Exception {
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
    if (statementMode != PaimonCrossPartitionStatementMode.OVERWRITE_WHOLE_TABLE) {
      IndexBootstrap indexBootstrap = new IndexBootstrap(table);
      try (RecordReader<InternalRow> reader = indexBootstrap.bootstrap(1, 0)) {
        reader.forEachRemaining(row -> {
          try {
            assigner_.bootstrapKey(row);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
      }
    }
    LOG.info("Opened Paimon KEY_DYNAMIC writer for {} ({})", table.name(), statementMode);
  }

  public void write(InternalRow row) throws Exception {
    assigner_.processInput(row);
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