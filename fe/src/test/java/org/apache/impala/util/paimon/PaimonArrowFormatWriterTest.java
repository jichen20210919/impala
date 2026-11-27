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
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Unit tests for Arrow overflow handling in {@link PaimonArrowFormatWriter}:
 * pending rows across batches and hard failure when a single row cannot fit.
 */
public class PaimonArrowFormatWriterTest {
  private static final RowType ROW_TYPE = RowType.of(
      DataTypes.INT().notNull(), DataTypes.STRING().notNull());

  private BufferAllocator allocator_;
  private PaimonArrowFormatWriter writer_;

  @After
  public void tearDown() {
    // Writer closes the allocator it was given.
    if (writer_ != null) {
      writer_.close();
      writer_ = null;
      allocator_ = null;
    } else if (allocator_ != null) {
      allocator_.close();
      allocator_ = null;
    }
  }

  private void openWriter(long allocatorLimit, int batchSize) {
    allocator_ = new RootAllocator(allocatorLimit);
    writer_ = new PaimonArrowFormatWriter(ROW_TYPE, batchSize, false, allocator_);
  }

  private static GenericRow row(int id, String value) {
    return GenericRow.of(id, BinaryString.fromString(value));
  }

  private static String hugeString(int bytes) {
    byte[] data = new byte[bytes];
    Arrays.fill(data, (byte) 'x');
    return new String(data, StandardCharsets.US_ASCII);
  }

  @Test
  public void testPendingRowSurvivesAcrossBatches() {
    // Allocator large enough for the pending row alone after reset(), but not
    // with several medium strings already in the batch (Arrow grows buffers
    // in power-of-two steps).
    openWriter(256 * 1024, 16);
    String medium = hugeString(40 * 1024);
    Assert.assertTrue(writer_.write(row(1, medium)));
    Assert.assertTrue(writer_.write(row(2, medium)));
    Assert.assertFalse(writer_.empty());

    String pendingValue = hugeString(80 * 1024);
    Assert.assertFalse(
        "overflow should stash pending", writer_.write(row(3, pendingValue)));
    Assert.assertTrue(writer_.hasPending());
    Assert.assertFalse(writer_.empty());
    writer_.flush();
    VectorSchemaRoot first = writer_.getVectorSchemaRoot();
    Assert.assertEquals(2, first.getRowCount());
    Assert.assertEquals(1, ((IntVector) first.getVector(0)).get(0));
    Assert.assertEquals(2, ((IntVector) first.getVector(0)).get(1));

    writer_.reset();
    Assert.assertTrue("pending must survive reset", writer_.hasPending());
    Assert.assertTrue(writer_.drainPending());
    Assert.assertFalse(writer_.hasPending());
    writer_.flush();
    VectorSchemaRoot second = writer_.getVectorSchemaRoot();
    Assert.assertEquals(1, second.getRowCount());
    Assert.assertEquals(3, ((IntVector) second.getVector(0)).get(0));
    VarCharVector str = (VarCharVector) second.getVector(1);
    Assert.assertEquals(
        pendingValue, new String(str.get(0), StandardCharsets.US_ASCII));
  }

  @Test
  public void testEmptyBatchOverflowThrows() {
    openWriter(8 * 1024, 16);
    String huge = hugeString(64 * 1024);
    try {
      writer_.write(row(1, huge));
      Assert.fail("expected IllegalStateException for row that cannot fit alone");
    } catch (IllegalStateException e) {
      Assert.assertTrue(e.getMessage().contains("exceeds Arrow batch"));
      Assert.assertFalse(writer_.hasPending());
    }
  }

  @Test
  public void testCtorDeserializeFailurePropagates() {
    try {
      new PaimonJniScanner(new byte[] {0x01, 0x02, 0x03});
      Assert.fail("expected RuntimeException for bad thrift bytes");
    } catch (RuntimeException e) {
      Assert.assertTrue(e.getMessage().contains("deserialize paimon jni scan param"));
    }
  }
}
