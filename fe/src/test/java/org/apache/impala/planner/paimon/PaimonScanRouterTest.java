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
import static org.junit.Assert.assertNull;

import org.apache.impala.thrift.TPaimonScanTypeMode;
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
 * Table-gate coverage for {@link PaimonScanRouter}. Each case builds a temporary
 * filesystem table and checks the JNI reason, or null when native is allowed.
 */
public class PaimonScanRouterTest {
  private static final String DB = "db";

  @Test
  public void testAppendParquetNative() throws Exception {
    assertNull(route(appendSchema(CoreOptions.FILE_FORMAT_PARQUET)));
  }

  @Test
  public void testPkFixedBucketNative() throws Exception {
    assertNull(route(pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "1")));
  }

  @Test
  public void testPkPostponeBucketNative() throws Exception {
    assertNull(route(pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "-2")));
  }

  @Test
  public void testPkFirstRowNative() throws Exception {
    assertNull(route(pkSchema(CoreOptions.MergeEngine.FIRST_ROW, "1")));
  }

  @Test
  public void testDeletionVectorsNative() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
        .build();
    assertNull(route(schema));
  }

  @Test
  public void testRowTrackingNative() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
        .build();
    assertNull(route(schema));
  }

  @Test
  public void testDynamicBucketJni() throws Exception {
    assertEquals("bucket:dynamic",
        route(pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "-1")));
  }

  @Test
  public void testMetastorePartitionedJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("p", DataTypes.STRING())
        .partitionKeys("p")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.METASTORE_PARTITIONED_TABLE.key(), "true")
        .build();
    assertEquals("metastore-partitioned", route(schema));
  }

  @Test
  public void testPostponeMapShreddingJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("attrs", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "-2")
        .option(CoreOptions.MAP_SHARED_SHREDDING_MAX_COLUMNS, "16")
        .build();
    assertEquals("map-shredding:postpone", route(schema));
  }

  @Test
  public void testTimeColumnJni() throws Exception {
    // TIME maps to STRING; native TIME materialization is not wired.
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("t", DataTypes.TIME())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "1")
        .build();
    assertEquals("type:time", route(schema));
  }

  @Test
  public void testAppendTimeJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("t", DataTypes.TIME())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertEquals("type:time", route(schema));
  }

  @Test
  public void testVariantAndBlobJni() throws Exception {
    Schema variantSchema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.VARIANT())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertEquals("type:variant", route(variantSchema));
    Schema blobSchema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("b", DataTypes.BLOB())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
        .build();
    assertEquals("type:blob", route(blobSchema));
  }

  @Test
  public void testTimestampLtzJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertEquals("type:timestamp-ltz", route(schema));
  }

  @Test
  public void testVectorColumnJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.VECTOR(4, DataTypes.FLOAT()))
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertEquals("type:vector", route(schema));
  }

  @Test
  public void testUnsupportedFileFormatJni() throws Exception {
    // csv loads through the Java reader and is outside the native allowlist.
    // lance is not a Java FileFormatFactory in this build, so a table with
    // file.format=lance cannot be opened. testDataFileFormatJni covers that
    // reason from a data file named *.lance.
    assertEquals("format:csv", route(appendSchema(CoreOptions.FILE_FORMAT_CSV)));
  }

  @Test
  public void testDataFileFormatJni() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      DataFileMeta meta = DataFileMeta.forAppend("data-1.lance", 1L, 1L,
          SimpleStats.EMPTY_STATS, 0L, 0L, 0L, Collections.emptyList(), null,
          FileSource.APPEND, null, null, null, null);
      DataSplit split = DataSplit.builder()
          .withSnapshot(1L)
          .withPartition(BinaryRow.EMPTY_ROW)
          .withBucket(0)
          .withBucketPath("bucket-0")
          .withDataFiles(Collections.singletonList(meta))
          .build();
      String reason = PaimonScanRouter.nativeFallbackReason(
          table, Collections.singletonList(new PaimonSplit(split)));
      assertEquals("format:lance", reason);
    }
  }

  @Test
  public void testJindoFileSystemJni() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      String reason = PaimonScanRouter.nativeFallbackReason(
          table, null, "jindo://bucket/warehouse/db/t");
      assertEquals("fs:jindo", reason);
    }
  }

  @Test
  public void testJniModeShortCircuits() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(
          pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "-1"), "t");
      String reason = PaimonScanRouter.nativeFallbackReason(
          TPaimonScanTypeMode.JNI, table, null);
      assertEquals(PaimonScanRouter.JNI_OVERRIDE_REASON, reason);
    }
  }

  @Test
  public void testIndexedSplitDataEvolutionNative() throws Exception {
    assertNull(routeWithSplits(dataEvolutionSchema(CoreOptions.FILE_FORMAT_PARQUET),
        indexedSplit(dataSplit("data-1.parquet"), null)));
  }

  @Test
  public void testIndexedSplitWithoutDataEvolutionJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
        .build();
    assertEquals("index-split:not-data-evolution", routeWithSplits(schema,
        indexedSplit(dataSplit("data-1.parquet"), null)));
  }

  @Test
  public void testIndexedSplitPrimaryKeyJni() throws Exception {
    assertEquals("index-split:primary-key", routeWithSplits(
        pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "1"),
        indexedSplit(dataSplit("data-1.parquet"), null)));
  }

  @Test
  public void testIndexedSplitScoresJni() throws Exception {
    assertEquals("index-split:scores", routeWithSplits(
        dataEvolutionSchema(CoreOptions.FILE_FORMAT_PARQUET),
        indexedSplit(dataSplit("data-1.parquet"), new float[] {0.5f})));
  }

  @Test
  public void testIndexedSplitDataFileFormatJni() throws Exception {
    assertEquals("format:lance", routeWithSplits(
        dataEvolutionSchema(CoreOptions.FILE_FORMAT_PARQUET),
        indexedSplit(dataSplit("data-1.lance"), null)));
  }

  /** Data-evolution append table with row tracking, the shape of a global index. */
  private static Schema dataEvolutionSchema(String format) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
        .build();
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

  /** An IndexedSplit over {@code data} for rows 0..4, with optional scores. */
  private static PaimonSplit indexedSplit(DataSplit data, float[] scores) {
    return new PaimonSplit(new IndexedSplit(data,
        Collections.singletonList(new Range(0L, 4L)), scores));
  }

  private static String routeWithSplits(Schema schema, PaimonSplit split)
      throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonScanRouter.nativeFallbackReason(
          table, Collections.singletonList(split));
    }
  }

  private static String route(Schema schema) throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonScanRouter.nativeFallbackReason(table, null);
    }
  }

  private static Schema appendSchema(String format) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .build();
  }

  private static Schema pkSchema(CoreOptions.MergeEngine mergeEngine, String bucket) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), bucket)
        .option(CoreOptions.MERGE_ENGINE.key(), mergeEngine.toString())
        .build();
  }

  /** Local filesystem catalog in a temp warehouse. */
  private static final class Env implements AutoCloseable {
    final File warehouse;
    final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-scan-router-").toFile();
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
