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
import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.JniUtil;
import org.apache.paimon.arrow.vector.ArrowCStruct;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.types.DataField;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * JNI {@link IndexBootstrap} scan for DISTRIBUTED KEY_DYNAMIC inserts. Exports bootstrap
 * rows ({@link IndexBootstrap#bootstrapType(TableSchema)}) for the union KEY_PART branch.
 */
public class PaimonIndexBootstrapJniScanner implements AutoCloseable {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonIndexBootstrapJniScanner.class);

  private final FileStoreTable table_;
  private final int batchSize_;
  private final RowType bootstrapType_;
  /** Bootstrap row type without {@link IndexBootstrap#BUCKET_FIELD} for BE Arrow export. */
  private final RowType exportType_;
  private final InternalRow.FieldGetter[] bootstrapBucketGetters_;
  private final int bootstrapBucketFieldIdx_;
  private final PaimonArrowFormatNativeWriter writer_;

  private RecordReader<InternalRow> reader_;
  private CloseableIterator<InternalRow> iterator_;
  private boolean priorExportImportedByBe_;

  public PaimonIndexBootstrapJniScanner(byte[] jniTblObj, int batchSize) {
    batchSize_ = batchSize;
    Table t = SerializationUtils.deserialize(jniTblObj);
    if (!(t instanceof FileStoreTable)) {
      throw new RuntimeException("Paimon index bootstrap scan requires FileStoreTable");
    }
    table_ = (FileStoreTable) t;
    bootstrapType_ = IndexBootstrap.bootstrapType(table_.schema());
    exportType_ = bootstrapTypeWithoutBucket(bootstrapType_);
    bootstrapBucketFieldIdx_ = findBucketFieldIndex(bootstrapType_);
    bootstrapBucketGetters_ = new InternalRow.FieldGetter[bootstrapType_.getFieldCount()];
    for (int i = 0; i < bootstrapBucketGetters_.length; i++) {
      bootstrapBucketGetters_[i] = InternalRow.createFieldGetter(
          bootstrapType_.getFields().get(i).type(), i);
    }
    writer_ = new PaimonArrowFormatNativeWriter(
        exportType_, batchSize, /*caseSensitive=*/true);
  }

  public void open(int numAssigners, int assignId) throws Exception {
    JniUtil.setContextClassLoaderForThisThread(this.getClass().getClassLoader());
    IndexBootstrap bootstrap = new IndexBootstrap(table_);
    reader_ = bootstrap.bootstrap(numAssigners, assignId);
    iterator_ = reader_.toCloseableIterator();
    LOG.info("Opened Paimon index bootstrap scan for {} (numAssigners={}, assignId={})",
        table_.name(), numAssigners, assignId);
  }

  /**
   * @param addresses [schemaAddr, arrayAddr, allocatedBytes]
   * @param buckets per-row bucket from bootstrap (for {@code __paimon_assigned_bucket})
   * @return row count or 0 at EOS
   */
  public int getNextBatch(long[] addresses, int[] buckets, int maxRows) throws Exception {
    if (maxRows <= 0) return 0;
    if (iterator_ == null) return 0;
    if (!writer_.empty()) writer_.reset();
    if (priorExportImportedByBe_) writer_.release();
    int rows = 0;
    while (rows < maxRows && iterator_.hasNext()) {
      InternalRow boot = iterator_.next();
      if (!writer_.write(projectForExport(boot))) break;
      if (buckets != null && rows < buckets.length) {
        buckets[rows] = readBootstrapBucket(boot);
      }
      ++rows;
    }
    if (rows == 0) return 0;
    ArrowCStruct cStruct = writer_.flush();
    addresses[0] = cStruct.schemaAddress();
    addresses[1] = cStruct.arrayAddress();
    addresses[2] = writer_.getAllocator().getAllocatedMemory();
    priorExportImportedByBe_ = true;
    return rows;
  }

  private InternalRow projectForExport(InternalRow bootstrapRow) {
    GenericRow out = new GenericRow(exportType_.getFieldCount());
    for (int i = 0; i < exportType_.getFieldCount(); i++) {
      String name = exportType_.getFields().get(i).name();
      int bootIdx = bootstrapType_.getFieldIndex(name);
      if (bootIdx >= 0) {
        out.setField(i, bootstrapBucketGetters_[bootIdx].getFieldOrNull(bootstrapRow));
      }
    }
    return out;
  }

  private static RowType bootstrapTypeWithoutBucket(RowType bootstrapType) {
    java.util.List<DataField> fields = new java.util.ArrayList<>();
    for (DataField field : bootstrapType.getFields()) {
      if (IndexBootstrap.BUCKET_FIELD.equals(field.name())) continue;
      fields.add(field);
    }
    return new RowType(fields);
  }

  private int readBootstrapBucket(InternalRow bootstrapRow) {
    if (bootstrapBucketFieldIdx_ < 0) return 0;
    Object val = bootstrapBucketGetters_[bootstrapBucketFieldIdx_].getFieldOrNull(
        bootstrapRow);
    if (val == null) return 0;
    return ((Number) val).intValue();
  }

  private static int findBucketFieldIndex(RowType bootstrapType) {
    for (int i = 0; i < bootstrapType.getFieldCount(); i++) {
      if (IndexBootstrap.BUCKET_FIELD.equals(bootstrapType.getFields().get(i).name())) {
        return i;
      }
    }
    return -1;
  }

  @Override
  public void close() throws IOException {
    try {
      if (iterator_ != null) iterator_.close();
      if (reader_ != null) reader_.close();
      if (!writer_.empty()) writer_.reset();
      if (priorExportImportedByBe_) writer_.release();
      PaimonUtil.closeQuitely(writer_);
    } catch (Exception e) {
      throw new IOException(e);
    }
  }
}