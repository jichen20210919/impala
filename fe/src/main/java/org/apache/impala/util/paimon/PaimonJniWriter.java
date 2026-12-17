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
import org.apache.impala.catalog.paimon.PaimonCrossPartitionStatementMode;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.JniUtil;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TPaimonTableSink;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.arrow.reader.ArrowBatchReader;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.index.BucketAssigner;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.RowPartitionKeyExtractor;
import org.apache.paimon.table.sink.SinkRecord;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.thrift.protocol.TBinaryProtocol;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;

/**
 * FE Paimon JNI writer used by backend {@code PaimonJniTableSink}. Accepts Arrow batches
 * exported from C++ via the C Data Interface and writes them with Java
 * {@link BatchTableWrite}.
 */
public class PaimonJniWriter implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(PaimonJniWriter.class);

  private static final TBinaryProtocol.Factory PROTOCOL_FACTORY =
      new TBinaryProtocol.Factory();

  private final BufferAllocator allocator_;
  private final ArrowBatchReader arrowReader_;
  private final BatchTableWrite tableWrite_;
  private final IOManager ioManager_;
  // Non-null for HASH_DYNAMIC tables; assigns buckets before write(row, bucket).
  private final BucketAssigner bucketAssigner_;
  private final RowPartitionKeyExtractor partitionKeyExtractor_;
  // Non-null for KEY_DYNAMIC cross-partition PK tables (SINGLE gather mode).
  private final PaimonKeyDynamicWriter keyDynamicWriter_;
  // DISTRIBUTED cross-partition: parallel sinks use write(row, assignedBucket).
  private final boolean distributedKeyDynamicCrossPartition_;
  // OPTIMIZE of a primary-key table: each row names a bucket to fully compact, see
  // WriteBatch() and PrepareCommit(). No row is written.
  private final boolean compactMode_;
  private final Set<WrittenBucket> compactBuckets_;
  private final InternalRow.FieldGetter[] rowFieldGetters_;
  // Non-null if the Arrow batches start with a '_VALUE_KIND' column that must be turned
  // into the row kind of plain (fixed bucket) writes, e.g. for UPDATE and DELETE. The
  // getters read the table fields that follow the '_VALUE_KIND' column.
  private final InternalRow.FieldGetter[] valueKindStrippedGetters_;
  private final CommitMessageSerializer serializer_ = new CommitMessageSerializer();
  private final TableWriteImpl<?> tableWriteImpl_;
  private final boolean needFullCompaction_;
  private final Set<WrittenBucket> writtenBuckets_;
  private long totalRows_ = 0;

  /** Partition value and bucket id for pre-commit full compaction (Spark-aligned). */
  private static final class WrittenBucket {
    private final BinaryRow partition_;
    private final int bucket_;

    WrittenBucket(BinaryRow partition, int bucket) {
      partition_ = partition;
      bucket_ = bucket;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof WrittenBucket)) return false;
      WrittenBucket other = (WrittenBucket) o;
      return bucket_ == other.bucket_ && partition_.equals(other.partition_);
    }

    @Override
    public int hashCode() {
      return 31 * partition_.hashCode() + bucket_;
    }
  }

  public PaimonJniWriter(byte[] sinkParamThrift) throws ImpalaException {
    TPaimonTableSink sink = new TPaimonTableSink();
    JniUtil.deserializeThrift(PROTOCOL_FACTORY, sink, sinkParamThrift);
    if (!sink.isSetJni_tbl_obj()) {
      throw new ImpalaRuntimeException("Paimon JNI writer missing jni_tbl_obj");
    }
    distributedKeyDynamicCrossPartition_ =
        sink.isSetCross_partition_insert_mode()
            && sink.getCross_partition_insert_mode()
                == TPaimonCrossPartitionInsertMode.DISTRIBUTED;
    compactMode_ = sink.isSetCompact_mode() && sink.isCompact_mode();
    compactBuckets_ = compactMode_ ? new LinkedHashSet<>() : null;
    Table table = SerializationUtils.deserialize(sink.getJni_tbl_obj());
    if (!(table instanceof FileStoreTable)) {
      throw new ImpalaRuntimeException("Paimon JNI writer requires a FileStoreTable");
    }
    Map<String, String> writeOptions = sink.getWrite_options();
    if (compactMode_) {
      // Paimon's compaction of one bucket needs the compaction manager, which a
      // write-only table does not install.
      writeOptions = new HashMap<>(writeOptions);
      writeOptions.put(CoreOptions.WRITE_ONLY.key(), "false");
    }
    FileStoreTable writeTable = ((FileStoreTable) table).copy(writeOptions);
    allocator_ = new RootAllocator(Long.MAX_VALUE);
    // DISTRIBUTED cross-partition passes assigned buckets out-of-band; row kinds are not
    // prefixed as an Arrow _VALUE_KIND column (that misaligns PK projections in TableWrite).
    if (!distributedKeyDynamicCrossPartition_ && sink.isSetValue_kind_output_expr_idx()) {
      List<DataField> readFields = new ArrayList<>();
      readFields.add(SpecialFields.VALUE_KIND);
      readFields.addAll(writeTable.rowType().getFields());
      arrowReader_ = new ArrowBatchReader(new RowType(readFields), true);
      RowType rowType = writeTable.rowType();
      valueKindStrippedGetters_ = new InternalRow.FieldGetter[rowType.getFieldCount()];
      for (int i = 0; i < valueKindStrippedGetters_.length; i++) {
        valueKindStrippedGetters_[i] = InternalRow.createFieldGetter(
            rowType.getFields().get(i).type(), i + 1);
      }
    } else {
      arrowReader_ = new ArrowBatchReader(writeTable.rowType(), true);
      valueKindStrippedGetters_ = null;
    }
    // Lookup/compaction spill may need a temp directory even for write-only tables.
    ioManager_ = IOManager.create(System.getProperty("java.io.tmpdir"));
    PaimonOverwriteSpec overwriteSpec = PaimonOverwriteSpec.fromTableSink(sink);
    BatchWriteBuilder writeBuilder = writeTable.newBatchWriteBuilder();
    if (overwriteSpec.isOverwrite()) {
      switch (overwriteSpec.getScope()) {
        case WHOLE_TABLE:
          writeBuilder = writeBuilder.withOverwrite();
          break;
        case STATIC_PARTITION:
          writeBuilder = writeBuilder.withOverwrite(overwriteSpec.getStaticPartition());
          break;
        case DYNAMIC_PARTITION:
          // Leave BatchWriteBuilder.staticPartition unset so Paimon keeps previous files
          // outside the partitions present in this write (plan 01 / dynamic overwrite).
          break;
        default:
          break;
      }
    }
    BatchTableWrite tableWrite = writeBuilder.newWrite().withIOManager(ioManager_);
    if (overwriteSpec.isOverwrite()
        && overwriteSpec.getScope() != PaimonOverwriteSpec.Scope.DYNAMIC_PARTITION
        && tableWrite instanceof TableWriteImpl) {
      tableWrite = ((TableWriteImpl<?>) tableWrite).withIgnorePreviousFiles(true);
    }
    tableWrite_ = tableWrite;
    tableWriteImpl_ = tableWrite instanceof TableWriteImpl
        ? (TableWriteImpl<?>) tableWrite
        : null;
    CoreOptions coreOptions = writeTable.coreOptions();
    Integer fullCompactionDeltaCommits = coreOptions.fullCompactionDeltaCommits();
    // A compaction task compacts its bucket itself, see PrepareCommit().
    needFullCompaction_ = !overwriteSpec.isOverwrite() && !compactMode_
        && coreOptions.changelogProducer() == ChangelogProducer.FULL_COMPACTION
        && fullCompactionDeltaCommits != null && fullCompactionDeltaCommits > 0;
    if (needFullCompaction_ && tableWriteImpl_ == null) {
      throw new ImpalaRuntimeException(
          "full-compaction INSERT requires Paimon TableWriteImpl");
    }
    writtenBuckets_ = needFullCompaction_ ? new HashSet<>() : null;
    BiConsumer<InternalRow, Integer> rowBucketWriter = null;
    if (needFullCompaction_) {
      rowBucketWriter = (row, bucket) -> {
        try {
          writeRowWithBucket(row, bucket);
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      };
    }
    if (compactMode_) {
      // The rows only name a partition and a bucket, see WriteBatch().
      partitionKeyExtractor_ = new RowPartitionKeyExtractor(writeTable.schema());
      bucketAssigner_ = null;
      keyDynamicWriter_ = null;
      rowFieldGetters_ = null;
    } else if (writeTable.bucketMode() == BucketMode.HASH_DYNAMIC) {
      // Dynamic-bucket tables require an explicit bucket; Impala runs a single assigner.
      CoreOptions options = writeTable.coreOptions();
      partitionKeyExtractor_ = new RowPartitionKeyExtractor(writeTable.schema());
      bucketAssigner_ = new HashBucketAssigner(
          writeTable.snapshotManager(), UUID.randomUUID().toString(),
          writeTable.store().newIndexFileHandler(), /*numChannels=*/1,
          /*numAssigners=*/1, /*assignId=*/0, options.dynamicBucketTargetRowNum(),
          options.dynamicBucketMaxBuckets());
      keyDynamicWriter_ = null;
      rowFieldGetters_ = null;
    } else if (writeTable.bucketMode() == BucketMode.KEY_DYNAMIC) {
      partitionKeyExtractor_ = null;
      bucketAssigner_ = null;
      if (distributedKeyDynamicCrossPartition_) {
        if (!sink.isSetAssigned_bucket_output_expr_idx()) {
          throw new ImpalaRuntimeException(
              "DISTRIBUTED KEY_DYNAMIC sink missing assigned_bucket_output_expr_idx");
        }
        if (!sink.isSetValue_kind_output_expr_idx()) {
          throw new ImpalaRuntimeException(
              "DISTRIBUTED KEY_DYNAMIC sink missing value_kind_output_expr_idx");
        }
        keyDynamicWriter_ = null;
        RowType rowType = writeTable.rowType();
        rowFieldGetters_ = new InternalRow.FieldGetter[rowType.getFieldCount()];
        for (int i = 0; i < rowFieldGetters_.length; i++) {
          rowFieldGetters_[i] = InternalRow.createFieldGetter(
              rowType.getFields().get(i).type(), i);
        }
      } else {
        rowFieldGetters_ = null;
        try {
          PaimonCrossPartitionStatementMode cpMode =
              PaimonCrossPartitionStatementMode.fromOverwriteSpec(overwriteSpec);
          Map<String, String> staticOwScope =
              overwriteSpec.getScope() == PaimonOverwriteSpec.Scope.STATIC_PARTITION
                  ? overwriteSpec.getStaticPartition()
                  : null;
          keyDynamicWriter_ = new PaimonKeyDynamicWriter(
              writeTable, tableWrite_, ioManager_, rowBucketWriter, cpMode, staticOwScope);
        } catch (Exception e) {
          throw new ImpalaRuntimeException("Failed to open Paimon KEY_DYNAMIC writer", e);
        }
      }
    } else {
      partitionKeyExtractor_ = null;
      bucketAssigner_ = null;
      keyDynamicWriter_ = null;
      rowFieldGetters_ = null;
    }
    LOG.info("Opened Paimon JNI writer for {} (bucketMode={})", writeTable.name(),
        writeTable.bucketMode());
  }

  /**
   * Imports an Arrow struct batch from C++ ({@code schemaAddr}/{@code arrayAddr} are
   * Arrow C Data Interface pointers) and writes each row.
   */
  public void WriteBatch(long schemaAddr, long arrayAddr) throws Exception {
    WriteBatch(schemaAddr, arrayAddr, null);
  }

  /**
   * @param buckets parallel to Arrow batch rows; required for DISTRIBUTED KEY_DYNAMIC.
   */
  public void WriteBatch(long schemaAddr, long arrayAddr, int[] buckets) throws Exception {
    WriteBatch(schemaAddr, arrayAddr, buckets, null);
  }

  /**
   * @param valueKinds Paimon {@link RowKind} bytes ({@code toByteValue()}), parallel to
   *     rows; required for DISTRIBUTED KEY_DYNAMIC cross-partition writes.
   */
  public void WriteBatch(long schemaAddr, long arrayAddr, int[] buckets, byte[] valueKinds)
      throws Exception {
    try (ArrowSchema schema = ArrowSchema.wrap(schemaAddr);
         ArrowArray array = ArrowArray.wrap(arrayAddr);
         VectorSchemaRoot root =
             Data.importVectorSchemaRoot(allocator_, array, schema, null)) {
      int rowIdx = 0;
      for (InternalRow row : arrowReader_.readBatch(root)) {
        if (compactMode_) {
          if (buckets == null || rowIdx >= buckets.length) {
            throw new ImpalaRuntimeException(
                "Paimon compaction WriteBatch requires per-row buckets");
          }
          BinaryRow partition = partitionKeyExtractor_.partition(row).copy();
          compactBuckets_.add(new WrittenBucket(partition, buckets[rowIdx]));
        } else if (bucketAssigner_ != null) {
          // UPDATE, DELETE and MERGE rows start with the '_VALUE_KIND' column. The
          // stripped row has the table fields and the row kind.
          InternalRow tableRow =
              valueKindStrippedGetters_ != null ? stripValueKind(row) : row;
          BinaryRow partition = partitionKeyExtractor_.partition(tableRow);
          int hash = partitionKeyExtractor_.trimmedPrimaryKey(tableRow).hashCode();
          writeRowWithBucket(tableRow, bucketAssigner_.assign(partition, hash));
        } else if (keyDynamicWriter_ != null) {
          keyDynamicWriter_.write(row);
        } else if (distributedKeyDynamicCrossPartition_) {
          if (buckets == null || rowIdx >= buckets.length) {
            throw new ImpalaRuntimeException(
                "DISTRIBUTED KEY_DYNAMIC WriteBatch requires per-row buckets");
          }
          if (valueKinds == null || rowIdx >= valueKinds.length) {
            throw new ImpalaRuntimeException(
                "DISTRIBUTED KEY_DYNAMIC WriteBatch requires per-row value kinds");
          }
          byte kindByte = valueKinds[rowIdx];
          writeRowWithBucket(rowWithKind(row, kindByte), buckets[rowIdx]);
        } else if (valueKindStrippedGetters_ != null) {
          writeRow(stripValueKind(row));
        } else {
          writeRow(row);
        }
        ++rowIdx;
        ++totalRows_;
      }
    }
  }

  private void writeRow(InternalRow row) throws Exception {
    if (needFullCompaction_) {
      trackSinkRecord(tableWriteImpl_.writeAndReturn(row));
    } else {
      tableWrite_.write(row);
    }
  }

  private void writeRowWithBucket(InternalRow row, int bucket) throws Exception {
    if (needFullCompaction_) {
      trackSinkRecord(tableWriteImpl_.writeAndReturn(row, bucket));
    } else {
      tableWrite_.write(row, bucket);
    }
  }

  private void trackSinkRecord(SinkRecord record) {
    if (record == null) return;
    writtenBuckets_.add(new WrittenBucket(record.partition().copy(), record.bucket()));
  }

  /**
   * Converts a row whose first field is the '_VALUE_KIND' column to a row of the table
   * fields that has the row kind of that column.
   */
  private InternalRow stripValueKind(InternalRow row) {
    GenericRow out = new GenericRow(valueKindStrippedGetters_.length);
    out.setRowKind(RowKind.fromByteValue(row.getByte(0)));
    for (int i = 0; i < valueKindStrippedGetters_.length; i++) {
      if (row.isNullAt(i + 1)) continue;
      out.setField(i, valueKindStrippedGetters_[i].getFieldOrNull(row));
    }
    return out;
  }

  private InternalRow rowWithKind(InternalRow row, byte valueKindByte) {
    GenericRow out = new GenericRow(rowFieldGetters_.length);
    out.setRowKind(RowKind.fromByteValue(valueKindByte));
    for (int i = 0; i < rowFieldGetters_.length; i++) {
      if (row.isNullAt(i)) continue;
      out.setField(i, rowFieldGetters_[i].getFieldOrNull(row));
    }
    return out;
  }

  /**
   * Returns serialized commit messages as a flat byte array: a 4-byte big-endian
   * version, a 4-byte big-endian count N, then N times (4-byte length + message bytes).
   */
  public byte[] PrepareCommit() throws Exception {
    if (keyDynamicWriter_ != null) {
      keyDynamicWriter_.finishAssigner();
    }
    if (bucketAssigner_ != null) {
      bucketAssigner_.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
    }
    if (needFullCompaction_) {
      for (WrittenBucket key : writtenBuckets_) {
        tableWrite_.compact(key.partition_, key.bucket_, true);
      }
    }
    if (compactMode_) {
      // A bucket with nothing to merge gives no compact increment, so its message is
      // empty.
      for (WrittenBucket key : compactBuckets_) {
        tableWrite_.compact(key.partition_, key.bucket_, true);
      }
    }
    List<CommitMessage> messages = tableWrite_.prepareCommit();
    List<byte[]> serialized = CommitMessageSerializer.serializeAll(messages);
    int total = 8;
    for (byte[] bytes : serialized) total += 4 + bytes.length;
    byte[] out = new byte[total];
    int pos = 0;
    pos = writeInt(out, pos, CommitMessageSerializer.CURRENT_VERSION);
    pos = writeInt(out, pos, serialized.size());
    for (byte[] bytes : serialized) {
      pos = writeInt(out, pos, bytes.length);
      System.arraycopy(bytes, 0, out, pos, bytes.length);
      pos += bytes.length;
    }
    return out;
  }

  public long GetTotalRows() { return totalRows_; }

  @Override
  public void close() {
    try {
      if (keyDynamicWriter_ != null) keyDynamicWriter_.close();
    } catch (Exception e) {
      LOG.warn("Failed to close Paimon KEY_DYNAMIC writer", e);
    }
    try {
      tableWrite_.close();
    } catch (Exception e) {
      LOG.warn("Failed to close Paimon JNI writer", e);
    }
    try {
      ioManager_.close();
    } catch (Exception e) {
      LOG.warn("Failed to close Paimon JNI IOManager", e);
    }
    allocator_.close();
  }

  private static int writeInt(byte[] out, int pos, int value) {
    out[pos] = (byte) (value >>> 24);
    out[pos + 1] = (byte) (value >>> 16);
    out[pos + 2] = (byte) (value >>> 8);
    out[pos + 3] = (byte) value;
    return pos + 4;
  }
}
