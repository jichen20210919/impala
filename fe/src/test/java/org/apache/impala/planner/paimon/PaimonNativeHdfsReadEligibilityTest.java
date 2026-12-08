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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;

/**
 * Coverage for {@link PaimonNativeHdfsReadEligibility}. Builds temporary filesystem tables
 * and checks the ineligibility reason, or null when the Impala HDFS path is
 * allowed.
 */
public class PaimonNativeHdfsReadEligibilityTest {
  private static final String DB = "db";

  @Test
  public void testAppendParquetEligible() throws Exception {
    assertNull(check(appendSchema(CoreOptions.FILE_FORMAT_PARQUET)));
  }

  @Test
  public void testAppendOrcEligible() throws Exception {
    assertNull(check(appendSchema(CoreOptions.FILE_FORMAT_ORC)));
  }

  @Test
  public void testAppendAvroIneligible() throws Exception {
    assertEquals("UNSUPPORTED_FILE_FORMAT:avro", check(appendSchema(CoreOptions.FILE_FORMAT_AVRO)));
  }

  @Test
  public void testCsvIneligible() throws Exception {
    assertEquals("UNSUPPORTED_FILE_FORMAT:csv", check(appendSchema(CoreOptions.FILE_FORMAT_CSV)));
  }

  @Test
  public void testPartitionedEligibleByDefault() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("p", DataTypes.STRING())
        .partitionKeys("p")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertNull(check(schema));
  }

  @Test
  public void testDataEvolutionIneligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
        .build();
    assertEquals("UNSUPPORTED_FILE_SCHEMA:data-evolution", check(schema));
  }

  @Test
  public void testIndexedSplitIneligible() throws Exception {
    assertEquals("UNKNOWN_SPLIT_TYPE:index-split", checkWithSplits(
        appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        indexedSplit(dataSplit("data-1.parquet"), null)));
  }

  @Test
  public void testIndexedSplitScoresIneligible() throws Exception {
    assertEquals("UNKNOWN_SPLIT_TYPE:index-split:scores", checkWithSplits(
        appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        indexedSplit(dataSplit("data-1.parquet"), new float[] {0.5f})));
  }

  @Test
  public void testRawParquetSplitEligible() throws Exception {
    assertNull(checkWithSplits(appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(rawDataSplit("data-1.parquet"))));
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(rawDataSplit("data-1.parquet"))));
      assertTrue(result.isEligible());
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_RAW_NO_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testStreamingSplitIneligible() throws Exception {
    DataSplit streaming = dataSplitBuilder("data-1.parquet")
        .rawConvertible(true)
        .isStreaming(true)
        .build();
    assertEquals("STREAMING_SPLIT", checkWithSplits(
        appendSchema(CoreOptions.FILE_FORMAT_PARQUET), new PaimonSplit(streaming)));
  }

  @Test
  public void testNotRawConvertibleIneligible() throws Exception {
    assertEquals("REQUIRES_LSM_MERGE", checkWithSplits(
        appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(dataSplit("data-1.parquet"))));
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.parquet"))));
      assertFalse(result.isEligible());
      assertEquals(
          PaimonNativeHdfsReadEligibility.Outcome.NOT_NATIVE_HDFS_ELIGIBLE,
          result.getOutcome());
    }
  }

  @Test
  public void testRawAvroFileIneligible() throws Exception {
    assertEquals("UNSUPPORTED_FILE_FORMAT:avro", checkWithSplits(
        appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(rawDataSplit("data-1.avro"))));
  }

  private static String check(Schema schema) throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonNativeHdfsReadEligibility.ineligibleReason(table, null);
    }
  }

  private static String checkWithSplits(Schema schema, PaimonSplit split)
      throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonNativeHdfsReadEligibility.ineligibleReason(
          table, Collections.singletonList(split));
    }
  }

  private static DataSplit dataSplit(String fileName) {
    return dataSplitBuilder(fileName).build();
  }

  /** Like {@link #dataSplit} but marked raw-convertible for Impala HDFS eligibility. */
  private static DataSplit rawDataSplit(String fileName) {
    return dataSplitBuilder(fileName).rawConvertible(true).build();
  }

  private static DataSplit.Builder dataSplitBuilder(String fileName) {
    DataFileMeta meta = DataFileMeta.forAppend(fileName, 1L, 1L,
        SimpleStats.EMPTY_STATS, 0L, 0L, 0L, Collections.emptyList(), null,
        FileSource.APPEND, null, null, null, null);
    return DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Collections.singletonList(meta));
  }

  private static PaimonSplit indexedSplit(DataSplit data, float[] scores) {
    return new PaimonSplit(new IndexedSplit(data,
        Collections.singletonList(new Range(0L, 4L)), scores));
  }

  private static Schema appendSchema(String format) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .build();
  }

  private static final class Env implements AutoCloseable {
    final File warehouse;
    final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-hdfs-elig-").toFile();
      Options options = new Options();
      options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase(DB, true);
      return new Env(warehouse, catalog);
    }

    DataTable create(Schema schema, String name) throws Exception {
      Identifier id = Identifier.create(DB, name);
      catalog.createTable(id, schema, false);
      return (DataTable) catalog.getTable(id);
    }

    @Override
    public void close() throws Exception {
      catalog.close();
      delete(warehouse);
    }

    private static void delete(File file) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) {
          delete(child);
        }
      }
      file.delete();
    }
  }
}
