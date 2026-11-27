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

import com.google.common.collect.Lists;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.catalog.paimon.PaimonUtil;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.JniUtil;
import org.apache.impala.planner.paimon.PaimonJniReadFilter;
import org.apache.impala.planner.paimon.PaimonSplit;
import org.apache.impala.thrift.TPaimonJniScanParam;
import org.apache.impala.thrift.TPaimonTopN;
import org.apache.paimon.arrow.vector.ArrowCStruct;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.SortValue;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.thrift.protocol.TBinaryProtocol;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * The Fe Paimon Jni Scanner, used by backend PaimonJniScanner.
 */
public class PaimonJniScanner implements AutoCloseable {
  private final static Logger LOG = LoggerFactory.getLogger(PaimonJniScanner.class);

  public final static int DEFAULT_ROWBATCH_SIZE = 1024;
  public final static long DEFAULT_INITIAL_RESERVATION = 32 * 1024;

  private final static TBinaryProtocol.Factory protocolFactory_ =
      new TBinaryProtocol.Factory();
  // Paimon api table.
  private Table table_ = null;
  // Paimon splits assigned to the scanner.
  private List<PaimonSplit> splits_ = null;
  // Read filters sent once per scan fragment.
  private PaimonJniReadFilter readFilters_;
  // Paimon schema after projection.
  private RowType projectedSchema_;
  // Whether the batches start with the row kind of each row.
  private boolean readRowKind_ = false;
  // Paimon data record iterator for the current split.
  private RecordReaderIterator<InternalRow> iterator_;
  // Index of the PaimonSplit that is currently being read.
  private int currentSplitIndex_ = 0;
  // batch size;
  int batchSize_;
  // paimon to arrow RecordBatch writer.
  private PaimonArrowFormatNativeWriter writer_;
  // arrow off heap allocator.
  private BufferAllocator bufferAllocator_;
  // total rows metrics.
  private long totalRows_ = 0;
  // upper bound mem limit.
  // -1 means no limit.
  private long allocator_mem_limit_ = -1;
  // Row limit from FE LIMIT pushdown. -1 means no reader-side limit.
  private int limit_ = -1;
  // TopN from FE ORDER BY ... LIMIT pushdown. Null when unset.
  private TopN topN_ = null;

  /**
   * Constructor for PaimonJniScanner, will be called in Open
   * method of BE PaimonScanNode.
   * @param jni_scan_param_thrift: thrift form of paimon scan param.
   * */
  public PaimonJniScanner(byte[] jni_scan_param_thrift) {
    TPaimonJniScanParam paimonJniScanParam = new TPaimonJniScanParam();
    try {
      JniUtil.deserializeThrift(
          protocolFactory_, paimonJniScanParam, jni_scan_param_thrift);
    } catch (ImpalaException ex) {
      throw new RuntimeException("failed to deserialize paimon jni scan param", ex);
    }
    // table
    table_ = SerializationUtils.deserialize(paimonJniScanParam.getPaimon_table_obj());
    // splits
    splits_ = Lists.newArrayList();
    for (ByteBuffer split_data : paimonJniScanParam.getSplits()) {
      ByteBuffer split_data_serialized = split_data.compact();
      splits_.add(PaimonSplit.deserialize(split_data_serialized.array()));
    }
    // projection field ids
    int[] projectionFieldIds =
        paimonJniScanParam.getProjection().stream().mapToInt(Integer::intValue).toArray();
    // projected fields and schema. The row tracking fields _ROW_ID and _SEQUENCE_NUMBER
    // are not part of the table's row type.
    final RowType tableRowType = table_.rowType();
    final RowType readRowType =
        Arrays.stream(projectionFieldIds).allMatch(tableRowType::containsField) ?
        tableRowType : SpecialFields.rowTypeWithRowTracking(tableRowType);
    DataField[] projectedFields =
        Arrays.stream(projectionFieldIds)
            .mapToObj(readRowType::getField)
            .toArray(DataField[] ::new);
    projectedSchema_ = RowType.of(projectedFields);
    if (paimonJniScanParam.isSetPaimon_read_filters()) {
      readFilters_ = PaimonJniReadFilter.deserialize(
          paimonJniScanParam.getPaimon_read_filters());
    } else {
      readFilters_ = PaimonJniReadFilter.empty();
    }
    readRowKind_ = paimonJniScanParam.isRead_row_kind();
    if (paimonJniScanParam.isSetLimit()) {
      limit_ = paimonJniScanParam.getLimit();
    }
    if (paimonJniScanParam.isSetTopn()) {
      TPaimonTopN tTopN = paimonJniScanParam.getTopn();
      DataField field = table_.rowType().getFields().get(tTopN.getField_index());
      FieldRef fieldRef =
          new FieldRef(tTopN.getField_index(), tTopN.getField_name(), field.type());
      SortValue.SortDirection direction = tTopN.isAscending() ?
          SortValue.SortDirection.ASCENDING : SortValue.SortDirection.DESCENDING;
      SortValue.NullOrdering nullOrdering = tTopN.isNulls_first() ?
          SortValue.NullOrdering.NULLS_FIRST : SortValue.NullOrdering.NULLS_LAST;
      topN_ = new TopN(fieldRef, direction, nullOrdering, tTopN.getLimit());
    }
    // get batch size
    batchSize_ = paimonJniScanParam.getBatch_size();
    if (batchSize_ <= 0) { batchSize_ = DEFAULT_ROWBATCH_SIZE; }
    // get mem limit
    allocator_mem_limit_ = paimonJniScanParam.getMem_limit_bytes();
    String allocatorName =
        "paimonscan_" + table_.uuid() + paimonJniScanParam.getFragment_id().toString();
    // create allocator
    if (allocator_mem_limit_ > 0) {
      bufferAllocator_ = ArrowRootAllocation.rootAllocator().newChildAllocator(
          allocatorName, DEFAULT_INITIAL_RESERVATION, allocator_mem_limit_);
    } else {
      bufferAllocator_ = ArrowRootAllocation.rootAllocator().newChildAllocator(
          allocatorName, DEFAULT_INITIAL_RESERVATION, Long.MAX_VALUE);
    }
    LOG.info(String.format("Open with mem_limit: %d bytes, batch_size:%d rows, "
            + "Projection field ids:%s",
        allocator_mem_limit_, batchSize_, Arrays.toString(projectionFieldIds)));
  }

  /**
   * Perform table splits scanning, will be called in Open
   * method of BE PaimonScanNode.
   * */
  public void ScanTable() {
    // If we are on a stack frame that was created through JNI we need to set the context
    // class loader as Paimon might use reflection to dynamically load classes and
    // methods.
    JniUtil.setContextClassLoaderForThisThread(this.getClass().getClassLoader());
    writer_ = new PaimonArrowFormatNativeWriter(
        projectedSchema_, batchSize_, false, bufferAllocator_, readRowKind_);
  }

  /**
   * Get the next arrow batch, will be called in GetNext
   * method of BE PaimonScanNode.
   * @param address: return three long values to BE
   *        address[0]: schema address of arrow batch.
   *        address[1]: vector address of arrow batch.
   *        address[2]: offheap memory consumption for current batch.
   * */
  public long GetNextBatch(long[] address) {
    if (!writer_.empty()) { writer_.reset(); }
    int rows = 0;
    // Row that overflowed the previous batch must be written before new rows.
    if (writer_.hasPending()) {
      // Empty-batch overflow throws inside write(); false should not occur here.
      if (!writer_.drainPending()) {
        throw new IllegalStateException(
            "pending Paimon row could not be written into an empty Arrow batch");
      }
      rows++;
    }
    while (rows < batchSize_) {
      if (iterator_ == null || !iterator_.hasNext()) {
        advanceToNextSplitReader();
        if (iterator_ == null) break;
      }
      while (rows < batchSize_ && iterator_.hasNext()) {
        InternalRow row = iterator_.next();
        if (!writer_.write(row)) {
          // Overflow with rows already in the batch; pending is stashed for next call.
          return flushBatch(address, rows);
        }
        rows++;
      }
      if (rows > 0 && (iterator_ == null || !iterator_.hasNext())
          && currentSplitIndex_ >= splits_.size()) {
        break;
      }
      if (rows > 0 && writer_.hasPending()) break;
    }
    if (rows > 0) return flushBatch(address, rows);
    return 0;
  }

  private long flushBatch(long[] address, int rows) {
    totalRows_ += rows;
    ArrowCStruct cStruct = writer_.flush();
    address[0] = cStruct.schemaAddress();
    address[1] = cStruct.arrayAddress();
    address[2] = bufferAllocator_.getAllocatedMemory();
    return rows;
  }

  private void advanceToNextSplitReader() {
    PaimonUtil.closeQuitely(iterator_);
    iterator_ = null;
    if (currentSplitIndex_ >= splits_.size()) {
      return;
    }
    initReader(currentSplitIndex_);
    currentSplitIndex_++;
  }

  protected void initReader(int splitIndex) {
    try {
      ReadBuilder readBuilder = table_.newReadBuilder().withReadType(projectedSchema_);
      // Data filters stay in logical-row index space. Paimon projects them onto
      // the read schema. Remapping them here filters the wrong column.
      readFilters_.applyTo(table_, readBuilder);
      if (topN_ != null) {
        readBuilder.withTopN(topN_);
      } else if (limit_ >= 0) {
        readBuilder.withLimit(limit_);
      }
      // Create Iterator for one assigned split at a time.
      List<Split> splits =
          splits_.get(splitIndex).getSplit().stream()
              .collect(Collectors.toList());
      RecordReader<InternalRow> reader = readBuilder.newRead().createReader(splits);
      iterator_ = new RecordReaderIterator<>(reader);
      String pushdown = topN_ != null ? " with topn " + topN_ :
          (limit_ >= 0 ? " with limit " + limit_ : "");
      LOG.info(String.format(
          "Reading split %d (%d files) for %s%s",
          splitIndex, splits.size(), table_.fullName(), pushdown));
    } catch (Exception ex) {
      throw new RuntimeException(
          "failed to init reader for " + table_.fullName(), ex);
    }
  }

  /**
   * Returns profile counters for the backend to copy before {@link #close()}.
   * result[0] is the number of rows read. result[1] is the peak Arrow off-heap
   * bytes of this scanner's allocator.
   */
  public long[] GetProfileStats() {
    long peakBytes = 0;
    if (bufferAllocator_ != null) {
      peakBytes = bufferAllocator_.getPeakMemoryAllocation();
    }
    return new long[] {totalRows_, peakBytes};
  }

  /**
   * Perform clean up operation , will be called in Close
   * method of BE PaimonScanNode.
   * */
  @Override
  public void close() throws Exception {
    // release writer resources.
    PaimonUtil.closeQuitely(writer_);

    // release arrow allocator resources owned by current scanner.
    PaimonUtil.closeQuitely(bufferAllocator_);
    // used to check mem leak in more detail if arrow allocation
    // debug is turned on.
    if (bufferAllocator_.getAllocatedMemory() > 0) {
      LOG.error(
          String.format("Leaked memory for %s is %d bytes, dump:%s", table_.fullName(),
              bufferAllocator_.getAllocatedMemory(), bufferAllocator_.toVerboseString()));
    }
    LOG.info(String.format("Peak memory for %s is %d bytes, total rows: %d",
        table_.fullName(), bufferAllocator_.getPeakMemoryAllocation(), totalRows_));

    // release iterator resources
    PaimonUtil.closeQuitely(iterator_);
  }
}
