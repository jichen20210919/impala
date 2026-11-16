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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.FunctionWithIOException;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Paimon split entity used by paimon jni scanner.
 * */
public class PaimonSplit implements Serializable {
  private final static TBinaryProtocol.Factory protocolFactory_ =
      new TBinaryProtocol.Factory();

  // Paimon split instance to perform scan.
  private List<Split> split_;
  // check if it is data splits.
  private boolean isDataSplit_;

  public PaimonSplit(Split split) {
    this(Lists.newArrayList(split));
  }

  public PaimonSplit(List<Split> splits) {
    Preconditions.checkNotNull(splits);
    split_ = splits;
    isDataSplit_ = split_.stream().allMatch(s->s instanceof DataSplit);
  }

  public List<Split> getSplit() { return split_; }

  public boolean isDataSplit() { return isDataSplit_; }

  /**
   * Returns true if any underlying split is a FallbackDataSplit. Those use a different
   * serialization format that paimon-cpp cannot deserialize.
   */
  public boolean hasFallbackDataSplit() {
    return split_.stream().anyMatch(
        s -> s instanceof FallbackReadFileStoreTable.FallbackDataSplit);
  }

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

  protected static byte [] serializeSplit(Split split) {
    Preconditions.checkNotNull(split);
    if (split instanceof DataSplit) {
      return serializeDataSplit((DataSplit) split);
    } else {
      return SerializationUtils.serialize(split);
    }
  }

  protected static DataSplit deserializeDataSplit(byte[] data) throws IOException {
    Preconditions.checkNotNull(data);
    DataSplit dataSplit;
      try {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
          dataSplit = FallbackReadFileStoreTable.FallbackDataSplit.deserialize(new DataInputViewStreamWrapper(bais));
        }
      } catch (IOException ioe) {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
          dataSplit = DataSplit.deserialize(new DataInputViewStreamWrapper(bais));
        }
      }
    return dataSplit;
  }
  /*
  * Override serialization method to write to thrift TPaimonSplit.
  * */

  /*
  * Override serialization method to read from thrift TPaimonSplit.
  * */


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

  public static PaimonSplit deserialize(byte [] data) {
    try (ByteArrayInputStream bais = new ByteArrayInputStream(data)) {
      return PaimonSplit.deserialize(new DataInputViewStreamWrapper(bais));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void writeObject(ObjectOutputStream out) throws IOException {
    this.serialize(new DataOutputViewStreamWrapper(out));
  }

  private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
    this.assign(deserialize(new DataInputViewStreamWrapper(in)));
  }

  protected void assign(PaimonSplit other) {
    this.isDataSplit_ = other.isDataSplit_;
    this.split_ = other.split_;
  }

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
