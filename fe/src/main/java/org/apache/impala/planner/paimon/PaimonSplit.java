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
import org.apache.impala.thrift.TPaimonSplit;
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
 * A {@link DataSplit} is stored with Paimon's own binary format so the native scanner
 * can call {@code Split::Deserialize}. Any other split is Java-serialized and is read
 * only by the JNI scanner.
 */
public class PaimonSplit implements Serializable {
  /** Thrift protocol used to encode {@link TPaimonSplit}. */
  private final static TBinaryProtocol.Factory protocolFactory_ =
      new TBinaryProtocol.Factory();

  /** Splits scanned by this range. Never null. */
  private List<Split> split_;

  /** True when every entry of {@link #split_} is a {@link DataSplit}. */
  private boolean isDataSplit_;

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

  /** True when the native scanner can read every split in this range. */
  public boolean isDataSplit() { return isDataSplit_; }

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

  /**
   * Encodes {@code split}. Data splits use Paimon's binary format. Other splits use
   * Java serialization and are read only by the JNI scanner.
   */
  protected static byte [] serializeSplit(Split split) {
    Preconditions.checkNotNull(split);
    if (split instanceof DataSplit) {
      return serializeDataSplit((DataSplit) split);
    } else {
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
        paimonSplit.setData_split(splits_data);
        paimonSplit.setIs_data_split(isDataSplit_);
      }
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
        for(ByteBuffer byteBuffer: tPaimonSplit.getData_split()) {
          byte [] data = new byte[byteBuffer.remaining()];
          byteBuffer.get(data);
          Split split ;
          if (tPaimonSplit.isIs_data_split()) {
            split = deserializeDataSplit(data);
          } else {
            split = SerializationUtils.deserialize(data);
          }
          splits.add(split);
        }
      }
      return new PaimonSplit(splits);
    } catch (Exception e) {
      throw new IOException("Error while serializing PaimonSplit", e);
    }

  }
}
