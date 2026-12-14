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

package org.apache.impala.util.paimon;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.OversizedAllocationException;
import org.apache.paimon.arrow.ArrowFieldTypeConversion;
import org.apache.paimon.arrow.writer.ArrowFieldWriter;
import org.apache.paimon.arrow.writer.ArrowFieldWriterFactoryVisitor;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Write paimon Internal rows to arrow RecordBatch batch in Java side.
 * TODO: this class is based on ${@link ArrowFormatWriter} to allow the customization
 *       of Field writer. will remove if relevant PR is accepted by paimon
 *       community. Refer to
 *       ${@link <a href="https://github.com/apache/paimon/pull/6695">...</a>}
 *       for more detail.
 */
public class PaimonArrowFormatWriter implements AutoCloseable {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonArrowFormatWriter.class);
  // writer factory
  private static final ArrowFieldWriterFactoryVisitor FIELD_WRITER_FACTORY =
      ArrowFieldWriterFactoryVisitor.INSTANCE;
  // field type factory
  private static final ArrowFieldTypeConversion.ArrowFieldTypeVisitor FIELD_TYPE_FACTORY =
      new ArrowFieldTypeConversion.ArrowFieldTypeVisitor();
  // arrow vector schema root
  private final VectorSchemaRoot vectorSchemaRoot_;
  // arrow field writers
  private final ArrowFieldWriter[] fieldWriters_;
  // vector of the '_VALUE_KIND' column, null if row kinds are not written.
  private final TinyIntVector rowKindVector_;
  // arrow RecordBatch batch size
  private final int batchSize_;
  // buffer allocator.
  private final BufferAllocator allocator_;
  private final boolean ownsAllocator_;
  // rowid for current batch.
  private int rowId_;
  // Row that could not fit in the current batch due to Arrow overflow. Survives
  // reset() so GetNextBatch can drain it into the next batch. Never dropped.
  private InternalRow pendingRow_;

  public PaimonArrowFormatWriter(
      RowType rowType, int writeBatchSize, boolean caseSensitive) {
    this(rowType, writeBatchSize, caseSensitive, new RootAllocator(),
        FIELD_WRITER_FACTORY, false, true);
  }

  public PaimonArrowFormatWriter(RowType rowType, int writeBatchSize,
      boolean caseSensitive, BufferAllocator allocator) {
    this(rowType, writeBatchSize, caseSensitive, allocator, FIELD_WRITER_FACTORY);
  }

  public PaimonArrowFormatWriter(RowType rowType, int writeBatchSize,
      boolean caseSensitive, boolean writeRowKind) {
    this(rowType, writeBatchSize, caseSensitive, new RootAllocator(),
        FIELD_WRITER_FACTORY, writeRowKind, true);
  }

  public PaimonArrowFormatWriter(RowType rowType, int writeBatchSize,
      boolean caseSensitive, BufferAllocator allocator, boolean writeRowKind) {
    this(rowType, writeBatchSize, caseSensitive, allocator, FIELD_WRITER_FACTORY,
        writeRowKind);
  }

  public PaimonArrowFormatWriter(RowType rowType, int writeBatchSize,
      boolean caseSensitive, BufferAllocator allocator,
      ArrowFieldWriterFactoryVisitor fieldWriterFactory) {
    this(rowType, writeBatchSize, caseSensitive, allocator, fieldWriterFactory, false);
  }

  /**
   * If 'writeRowKind' is true, the batches start with a '_VALUE_KIND' TINYINT column
   * holding the row kind of each row, followed by the fields of 'rowType'.
   */
  public PaimonArrowFormatWriter(RowType rowType, int writeBatchSize,
      boolean caseSensitive, BufferAllocator allocator,
      ArrowFieldWriterFactoryVisitor fieldWriterFactory, boolean writeRowKind) {
    this(rowType, writeBatchSize, caseSensitive, allocator, fieldWriterFactory,
        writeRowKind, false);
  }

  public PaimonArrowFormatWriter(RowType rowType, int writeBatchSize,
      boolean caseSensitive, BufferAllocator allocator,
      ArrowFieldWriterFactoryVisitor fieldWriterFactory, boolean writeRowKind,
      boolean ownsAllocator) {
    this.allocator_ = allocator;
    this.ownsAllocator_ = ownsAllocator;

    RowType schemaType = rowType;
    if (writeRowKind) {
      List<DataField> fields = new ArrayList<>();
      fields.add(SpecialFields.VALUE_KIND);
      fields.addAll(rowType.getFields());
      schemaType = new RowType(fields);
    }
    vectorSchemaRoot_ = PaimonArrowUtils.createVectorSchemaRoot(
        schemaType, allocator, caseSensitive, FIELD_TYPE_FACTORY);

    int firstFieldVector = 0;
    if (writeRowKind) {
      rowKindVector_ = (TinyIntVector) vectorSchemaRoot_.getVector(0);
      firstFieldVector = 1;
    } else {
      rowKindVector_ = null;
    }

    fieldWriters_ = new ArrowFieldWriter[rowType.getFieldCount()];

    for (int i = 0; i < fieldWriters_.length; i++) {
      DataType type = rowType.getFields().get(i).type();
      fieldWriters_[i] = type.accept(fieldWriterFactory).create(
          vectorSchemaRoot_.getVector(i + firstFieldVector), type.isNullable());
    }

    this.batchSize_ = writeBatchSize;
  }

  public void flush() { vectorSchemaRoot_.setRowCount(rowId_); }

  /**
   * Appends {@code currentRow} to the current batch. Returns false when the row
   * could not fit because the batch already has rows and Arrow ran out of space;
   * the row is stashed in {@link #pendingRow_} for {@link #drainPending()}. Throws
   * if the batch is empty and the row alone cannot fit.
   */
  public boolean write(InternalRow currentRow) {
    if (rowId_ >= batchSize_) { return false; }
    for (int i = 0; i < currentRow.getFieldCount(); i++) {
      try {
        fieldWriters_[i].write(rowId_, currentRow, i);
      } catch (OversizedAllocationException | IndexOutOfBoundsException
          | OutOfMemoryException e) {
        return handleWriteOverflow(currentRow, e);
      }
    }
    if (rowKindVector_ != null) {
      try {
        rowKindVector_.setSafe(rowId_, currentRow.getRowKind().toByteValue());
      } catch (OversizedAllocationException | IndexOutOfBoundsException
          | OutOfMemoryException e) {
        return handleWriteOverflow(currentRow, e);
      }
    }

    rowId_++;
    return true;
  }

  private boolean handleWriteOverflow(InternalRow currentRow, RuntimeException e) {
    LOG.warn("Arrow field writer failed while writing", e);
    if (rowId_ == 0) {
      throw new IllegalStateException(
          "Paimon row exceeds Arrow batch / allocator limit and cannot be written", e);
    }
    pendingRow_ = currentRow;
    return false;
  }

  public boolean hasPending() { return pendingRow_ != null; }

  /**
   * Writes a previously stashed overflow row into a fresh batch. Throws if the
   * row still cannot fit in an empty batch.
   */
  public boolean drainPending() {
    if (pendingRow_ == null) return true;
    InternalRow pending = pendingRow_;
    pendingRow_ = null;
    return write(pending);
  }

  public boolean empty() { return rowId_ == 0; }

  /** Clears vectors for the next batch. Does not drop {@link #pendingRow_}. */
  public void reset() {
    for (ArrowFieldWriter fieldWriter : fieldWriters_) { fieldWriter.reset(); }
    if (rowKindVector_ != null) { rowKindVector_.reset(); }
    rowId_ = 0;
  }

  @Override
  public void close() {
    pendingRow_ = null;
    vectorSchemaRoot_.close();
    if (ownsAllocator_) allocator_.close();
  }

  public VectorSchemaRoot getVectorSchemaRoot() { return vectorSchemaRoot_; }

  public BufferAllocator getAllocator() { return allocator_; }
}
