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

package org.apache.impala.planner.paimon;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.impala.common.JniUtil;
import org.apache.impala.thrift.TColumnValue;
import org.apache.impala.thrift.TPaimonSplit;
import org.apache.impala.thrift.TPaimonSplitKind;
import org.apache.impala.util.paimon.PaimonSplitMetadata;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.table.Table;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.stream.Collectors;

/**
 * One scan range for a Paimon table. Holds the {@link Split}s assigned to a single
 * executor. Both the JNI scanner and the native scanner read these bytes.
 *
 * The on-wire form is a 4-byte length followed by a Thrift {@link TPaimonSplit}.
 * A {@link DataSplit} and an {@link IndexedSplit} over a plain data split are stored
 * with Paimon's own binary format so the native scanner can call
 * {@code Split::Deserialize}. Any other split is Java-serialized and is read only by
 * the JNI scanner. The kind of each split is recorded in
 * {@link TPaimonSplit#split_kind}.
 */
public class PaimonSplit implements Serializable {
  /** Thrift protocol used to encode {@link TPaimonSplit}. */
  private final static TBinaryProtocol.Factory protocolFactory_ =
      new TBinaryProtocol.Factory();

  /** Splits scanned by this range. Never null. */
  private List<Split> split_;

  /** True when every entry of {@link #split_} is a {@link DataSplit}. */
  private boolean isDataSplit_;

  /**
   * Exact merged row count for this range when count(*) uses the metadata fast path.
   * Null when unset.
   */
  private Long mergedRowCount_;

  /**
   * Partition-key values for runtime filter pruning. Null/empty when unset.
   */
  private List<TColumnValue> partitionValues_;

  /** DataSplit.bucket() for runtime bucket pruning. Null when unset. */
  private Integer bucketId_;

  /** Absolute path of the sole data file for INPUT__FILE__NAME. Null when unset. */
  private String inputFileName_;

  /** Wraps a single split. */
  public PaimonSplit(Split split) {
    this(Lists.newArrayList(split));
  }

  /**
   * Stores {@code splits} and records whether every split is a {@link DataSplit}.
   */
  public PaimonSplit(List<Split> splits) {
    Preconditions.checkNotNull(splits);
    split_ = splits;
    isDataSplit_ = split_.stream().allMatch(s->s instanceof DataSplit);
  }

  /** Splits scanned by this range. */
  public List<Split> getSplit() { return split_; }

  /** Sets the merged row count stamped into thrift for the count(*) metadata path. */
  public void setMergedRowCount(long mergedRowCount) {
    mergedRowCount_ = mergedRowCount;
  }

  /** Merged row count for the count(*) metadata path, or null when unset. */
  public Long getMergedRowCount() { return mergedRowCount_; }

  /**
   * Stamps partition values and bucket id from the first underlying DataSplit for
   * runtime filter pruning. No-op when the range is empty or not a DataSplit.
   */
  public void stampRuntimeFilterMetadata(Table table) {
    Preconditions.checkNotNull(table);
    if (split_ == null || split_.isEmpty()) return;
    Split first = split_.get(0);
    List<TColumnValue> partVals = PaimonSplitMetadata.partitionValues(table, first);
    if (!partVals.isEmpty()) partitionValues_ = partVals;
    bucketId_ = PaimonSplitMetadata.bucketId(first);
    inputFileName_ = PaimonSplitMetadata.inputFileName(first);
  }

  /** True when every entry of this range is a {@link DataSplit}. */
  public boolean isDataSplit() { return isDataSplit_; }

  /**
   * True when every split can be read by paimon-cpp, meaning each split is a
   * {@link DataSplit} or an {@link IndexedSplit}. Fallback splits are checked
   * separately with {@link #hasFallbackDataSplit()}.
   */
  public boolean isNativeReadable() {
    return split_.stream().allMatch(
        s -> s instanceof DataSplit || s instanceof IndexedSplit);
  }

  /** True when at least one split is an {@link IndexedSplit}. */
  public boolean hasIndexedSplit() {
    return split_.stream().anyMatch(s -> s instanceof IndexedSplit);
  }

  /**
   * Returns true if any underlying split is a FallbackDataSplit, including one wrapped
   * by an {@link IndexedSplit}. Those use a different serialization format that
   * paimon-cpp cannot deserialize.
   */
  public boolean hasFallbackDataSplit() {
    return split_.stream().anyMatch(PaimonSplit::isFallbackSplit);
  }

  /**
   * Returns true if {@code split} is a FallbackDataSplit or an IndexedSplit wrapping
   * one.
   */
  private static boolean isFallbackSplit(Split split) {
    Split inner = split;
    if (split instanceof IndexedSplit) {
      inner = ((IndexedSplit) split).dataSplit();
    }
    return inner instanceof FallbackReadFileStoreTable.FallbackDataSplit;
  }

  /**
   * Returns true if any {@link IndexedSplit} in this range carries scores. paimon-cpp
   * scores are not wired into Impala yet.
   */
  public boolean hasScoredIndexedSplit() {
    return split_.stream().anyMatch(s -> s instanceof IndexedSplit
        && ((IndexedSplit) s).scores() != null
        && ((IndexedSplit) s).scores().length > 0);
  }

  /** Encodes a data split with Paimon's {@link DataSplit#serialize}. */
  protected static byte [] serializeDataSplit(DataSplit split)  {
    Preconditions.checkNotNull(split);
    byte [] data = null;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream(512)) {
      DataSplit dataSplit = split;
      dataSplit.serialize(new DataOutputViewStreamWrapper(baos));
      data = baos.toByteArray();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return data;
  }

  /** Encodes an indexed split with Paimon's {@link IndexedSplit#serialize}. */
  protected static byte [] serializeIndexedSplit(IndexedSplit split)  {
    Preconditions.checkNotNull(split);
    byte [] data = null;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream(512)) {
      split.serialize(new DataOutputViewStreamWrapper(baos));
      data = baos.toByteArray();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return data;
  }

  /**
   * Returns the wire kind of {@code split}. Data splits and indexed splits over a
   * plain data split use Paimon's binary format. Everything else, including an
   * indexed split over a fallback split, is Java-serialized and read only by the JNI
   * scanner.
   */
  protected static TPaimonSplitKind kindOf(Split split) {
    if (split instanceof DataSplit) return TPaimonSplitKind.DATA_SPLIT;
    if (split instanceof IndexedSplit && !isFallbackSplit(split)) {
      return TPaimonSplitKind.INDEXED_SPLIT;
    }
    return TPaimonSplitKind.JAVA_SERIALIZED;
  }

  /**
   * Encodes {@code split} according to {@link #kindOf(Split)}.
   */
  protected static byte [] serializeSplit(Split split) {
    Preconditions.checkNotNull(split);
    switch (kindOf(split)) {
      case DATA_SPLIT:
        return serializeDataSplit((DataSplit) split);
      case INDEXED_SPLIT:
        return serializeIndexedSplit((IndexedSplit) split);
      default:
        return SerializationUtils.serialize(split);
    }
  }

  /**
   * Decodes a data split. Fallback-branch tables use a different layout, so
   * {@link FallbackReadFileStoreTable.FallbackDataSplit} is tried first and a plain
   * {@link DataSplit} is used when that read fails.
   */
  protected static DataSplit deserializeDataSplit(byte[] data) throws IOException {
    Preconditions.checkNotNull(data);
    DataSplit dataSplit;
      try {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
          dataSplit = FallbackReadFileStoreTable.FallbackDataSplit.deserialize(
              new DataInputViewStreamWrapper(bais));
        }
      } catch (IOException ioe) {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
          dataSplit = DataSplit.deserialize(new DataInputViewStreamWrapper(bais));
        }
      }
    return dataSplit;
  }

  /** Decodes an indexed split written by {@link IndexedSplit#serialize}. */
  protected static IndexedSplit deserializeIndexedSplit(byte[] data) throws IOException {
    Preconditions.checkNotNull(data);
    try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
      return IndexedSplit.deserialize(new DataInputViewStreamWrapper(bais));
    }
  }

  /** Decodes one split of the given {@code kind}. */
  protected static Split deserializeSplit(byte[] data, TPaimonSplitKind kind)
      throws IOException {
    switch (kind) {
      case DATA_SPLIT:
        return deserializeDataSplit(data);
      case INDEXED_SPLIT:
        return deserializeIndexedSplit(data);
      default:
        return SerializationUtils.deserialize(data);
    }
  }

  /**
   * Returns the kind of the split at {@code index}. Thrift messages written before
   * {@link TPaimonSplit#split_kind} existed fall back to {@code is_data_split}.
   */
  private static TPaimonSplitKind splitKind(TPaimonSplit tPaimonSplit, int index) {
    if (tPaimonSplit.isSetSplit_kind()) {
      return tPaimonSplit.getSplit_kind().get(index);
    }
    return tPaimonSplit.isIs_data_split()
        ? TPaimonSplitKind.DATA_SPLIT : TPaimonSplitKind.JAVA_SERIALIZED;
  }

  /**
   * Serializes {@code split} to the bytes stored in a scan range: a 4-byte length
   * followed by a Thrift {@link TPaimonSplit}.
   */
  public static byte[] serialize(PaimonSplit split) {
    Preconditions.checkNotNull(split);
    byte [] data = null;
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream(512)) {
      split.serialize(new DataOutputViewStreamWrapper(baos));
      data = baos.toByteArray();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return data;
  }

  /** Inverse of {@link #serialize(PaimonSplit)}. */
  public static PaimonSplit deserialize(byte [] data) {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
      return PaimonSplit.deserialize(new DataInputViewStreamWrapper(bais));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Java serialization entry point. Writes the same payload as
   * {@link #serialize(DataOutputView)}.
   */
  private void writeObject(ObjectOutputStream out) throws IOException {
    this.serialize(new DataOutputViewStreamWrapper(out));
  }

  /**
   * Java serialization entry point. Restores this object from
   * {@link #deserialize(DataInputView)}.
   */
  private void readObject(ObjectInputStream in)
      throws IOException, ClassNotFoundException {
    this.assign(deserialize(new DataInputViewStreamWrapper(in)));
  }

  /** Copies the decoded fields of {@code other} into this object. */
  protected void assign(PaimonSplit other) {
    this.isDataSplit_ = other.isDataSplit_;
    this.split_ = other.split_;
    this.mergedRowCount_ = other.mergedRowCount_;
    this.partitionValues_ = other.partitionValues_;
    this.bucketId_ = other.bucketId_;
  }

  /**
   * Writes a 4-byte length and the Thrift {@link TPaimonSplit} for this range.
   * The backend skips those 4 bytes and deserializes the Thrift message.
   */
  public void serialize(DataOutputView out) throws IOException {
    try {
      TPaimonSplit paimonSplit = new TPaimonSplit();
      if (split_ != null) {
        List<ByteBuffer> splits_data = split_.stream()
            .map(split -> ByteBuffer.wrap(serializeSplit(split)))
            .collect(Collectors.toList());
        List<TPaimonSplitKind> kinds = split_.stream()
            .map(PaimonSplit::kindOf)
            .collect(Collectors.toList());
        paimonSplit.setData_split(splits_data);
        paimonSplit.setSplit_kind(kinds);
        paimonSplit.setIs_data_split(isDataSplit_);
      }
      if (mergedRowCount_ != null) {
        paimonSplit.setMerged_row_count(mergedRowCount_);
      }
      if (partitionValues_ != null && !partitionValues_.isEmpty()) {
        paimonSplit.setPartition_values(partitionValues_);
      }
      if (bucketId_ != null) paimonSplit.setBucket_id(bucketId_);
      if (inputFileName_ != null) paimonSplit.setInput_file_name(inputFileName_);
      byte[] thriftData = JniUtil.serializeToThrift(paimonSplit, protocolFactory_);
      out.writeInt(thriftData.length);
      out.write(thriftData);
    } catch (Exception e) {
      throw new IOException("Error while serializing PaimonSplit", e);
    }
  }

  /** Inverse of {@link #serialize(DataOutputView)}. */
  public static PaimonSplit deserialize(DataInputView in) throws IOException {
    try {
      TPaimonSplit tPaimonSplit = new TPaimonSplit();
      int len = in.readInt();
      byte[] thriftData = new byte[len];
      in.readFully(thriftData, 0, len);
      JniUtil.deserializeThrift(protocolFactory_,tPaimonSplit, thriftData);
      List<Split> splits = Lists.newArrayList();
      if (tPaimonSplit.isSetData_split()) {
        int index = 0;
        for (ByteBuffer byteBuffer : tPaimonSplit.getData_split()) {
          byte [] data = new byte[byteBuffer.remaining()];
          byteBuffer.get(data);
          splits.add(deserializeSplit(data, splitKind(tPaimonSplit, index++)));
        }
      }
      PaimonSplit result = new PaimonSplit(splits);
      if (tPaimonSplit.isSetMerged_row_count()) {
        result.setMergedRowCount(tPaimonSplit.getMerged_row_count());
      }
      if (tPaimonSplit.isSetPartition_values()) {
        result.partitionValues_ = tPaimonSplit.getPartition_values();
      }
      if (tPaimonSplit.isSetBucket_id()) {
        result.bucketId_ = tPaimonSplit.getBucket_id();
      }
      return result;
    } catch (Exception e) {
      throw new IOException("Error while serializing PaimonSplit", e);
    }

  }
}
