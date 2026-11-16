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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.apache.impala.thrift.TPaimonSplitKind;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.Range;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Wire round-trip coverage for {@link PaimonSplit} with indexed splits. */
public class PaimonSplitTest {

  @Test
  public void testIndexedSplitRoundTrip() throws Exception {
    DataSplit data = dataSplit("data-1.parquet");
    List<Range> ranges = Collections.singletonList(new Range(0L, 4L));
    IndexedSplit indexed = new IndexedSplit(data, ranges, null);
    PaimonSplit original = new PaimonSplit(Arrays.<Split>asList(indexed, data));

    assertEquals(TPaimonSplitKind.INDEXED_SPLIT, PaimonSplit.kindOf(indexed));
    assertEquals(TPaimonSplitKind.DATA_SPLIT, PaimonSplit.kindOf(data));
    assertTrue(original.isNativeReadable());
    assertTrue(original.hasIndexedSplit());
    assertFalse(original.isDataSplit());

    PaimonSplit decoded = PaimonSplit.deserialize(PaimonSplit.serialize(original));
    assertEquals(2, decoded.getSplit().size());
    assertTrue(decoded.getSplit().get(0) instanceof IndexedSplit);
    assertTrue(decoded.getSplit().get(1) instanceof DataSplit);

    IndexedSplit decodedIndexed = (IndexedSplit) decoded.getSplit().get(0);
    assertEquals(ranges, decodedIndexed.rowRanges());
    assertEquals(data, decodedIndexed.dataSplit());
    assertTrue(decoded.isNativeReadable());
    assertTrue(decoded.hasIndexedSplit());
  }

  /** A DataSplit over one data file named {@code fileName}. */
  private static DataSplit dataSplit(String fileName) {
    DataFileMeta meta = DataFileMeta.forAppend(fileName, 1L, 1L,
        SimpleStats.EMPTY_STATS, 0L, 0L, 0L, Collections.emptyList(), null,
        FileSource.APPEND, null, null, null, null);
    return DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Collections.singletonList(meta))
        .build();
  }
}
