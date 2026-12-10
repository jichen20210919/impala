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
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

/**
 * Dedup, thin-aggregation, first-row, and thin partial-update MOR gates.
 * Sequence-group partial-update stays parked. Forced execution covers
 * Parquet/ORC dedup, the sum/last_non_null/last_value/primary_key matrix,
 * first-row, and thin partial-update, including deletion vectors. AUTO
 * selects aggregation, first-row, and thin partial-update through their
 * own planner flags. INT/BIGINT sequence-group is forced; AUTO waits for
 * its own flag.
 */
public class PaimonMorEligibilityTest {
  private static final String DB = "db";

  @Test
  public void testExecutionEnabledForDedup() {
    assertTrue(PaimonMorEligibility.EXECUTION_ENABLED);
    assertTrue(PaimonMorEligibility.DV_ORC_EXECUTION_ENABLED);
  }

  @Test
  public void testAppendNotPrimaryKey() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertEquals("not-primary-key", check(schema, nonRawSplit()));
  }

  @Test
  public void testDedupNonRawParquetEligible() throws Exception {
    assertNull(check(dedupSchema(), nonRawSplit()));
  }

  @Test
  public void testLevelZeroFilesStaySeparate() throws Exception {
    DataFileMeta l0a = meta("a.parquet", 0L, 0);
    DataFileMeta l0b = meta("b.parquet", 0L, 0);
    DataFileMeta l1 = meta("c.parquet", 0L, 1);
    PaimonSplit split = new PaimonSplit(DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Arrays.asList(l0a, l0b, l1))
        .build());
    assertNull(check(dedupSchema(), split));
    assertEquals(3, PaimonMorSemantics.runCount(Arrays.asList(0, 0, 1)));
    assertFalse(PaimonMorSemantics.concatenatesLevel(0));
    assertFalse(PaimonMorSemantics.concatenatesLevel(1));
  }

  @Test
  public void testPartialUpdateEligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.PARTIAL_UPDATE.toString())
        .option("partial-update.remove-record-on-delete", "true")
        .build();
    assertNull(check(schema, nonRawSplit()));
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      assertTrue(PaimonMorEligibility.partialUpdateRemoveRecordOnDelete(table));
    }
  }

  @Test
  public void testPartialUpdateSequenceGroupEligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .column("sg", DataTypes.INT())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.PARTIAL_UPDATE.toString())
        .option("fields.sg.sequence-group", "v")
        .build();
    assertNull(check(schema, nonRawSplit()));
  }

  @Test
  public void testPartialUpdateSequenceGroupBadType() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .column("sg", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.PARTIAL_UPDATE.toString())
        .option("fields.sg.sequence-group", "v")
        .build();
    assertEquals("sequence-group-type:sg", check(schema, nonRawSplit()));
  }

  @Test
  public void testFirstRowEligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.FIRST_ROW.toString())
        .option("first-row.ignore-delete", "true")
        .build();
    assertNull(check(schema, nonRawSplit()));
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      assertTrue(PaimonMorEligibility.ignoreDelete(table));
    }
  }

  @Test
  public void testAggregationDefaultLastNonNullEligible() throws Exception {
    assertNull(check(pkSchema(CoreOptions.MergeEngine.AGGREGATE.toString()),
        nonRawSplit()));
  }

  @Test
  public void testAggregationSumBigintEligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("amount", DataTypes.BIGINT())
        .column("seq", DataTypes.BIGINT())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.AGGREGATE.toString())
        .option("fields.amount.aggregate-function", "sum")
        .option("sequence.field", "seq")
        .option("aggregation.remove-record-on-delete", "true")
        .build();
    assertNull(check(schema, nonRawSplit()));
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      Map<String, String> cols = PaimonMorEligibility.resolveAggColumns(table);
      assertEquals("primary_key", cols.get("id"));
      assertEquals("sum", cols.get("amount"));
      assertEquals("last_value", cols.get("seq"));
      assertTrue(PaimonMorEligibility.aggregationRemoveRecordOnDelete(table));
    }
  }

  @Test
  public void testAggregationSumNonBigintIneligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("amount", DataTypes.INT())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.AGGREGATE.toString())
        .option("fields.amount.aggregate-function", "sum")
        .build();
    assertEquals("agg-sum-type:amount", check(schema, nonRawSplit()));
  }

  @Test
  public void testAggregationUnsupportedFuncIneligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.AGGREGATE.toString())
        .option("fields.v.aggregate-function", "listagg")
        .build();
    assertEquals("agg-function:v=listagg", check(schema, nonRawSplit()));
  }

  @Test
  public void testAllRawConvertibleIneligible() throws Exception {
    assertEquals("all-raw-convertible", check(dedupSchema(), rawSplit()));
  }

  @Test
  public void testOrcFileEligibleWhenDvOrcEnabled() throws Exception {
    assertNull(check(dedupSchema(), nonRawSplit("data-1.orc")));
  }

  @Test
  public void testAvroFileStillIneligible() throws Exception {
    assertEquals("format:avro", check(dedupSchema(), nonRawSplit("data-1.avro")));
  }

  @Test
  public void testDeletionVectorEligibleWhenDvOrcEnabled() throws Exception {
    DataSplit split = dataSplitBuilder("data-1.parquet")
        .withDataDeletionFiles(Collections.singletonList(
            new DeletionFile("bucket-0/data-1.parquet.dv", 0L, 8L, 1L)))
        .build();
    assertNull(check(dedupSchema(), new PaimonSplit(split)));
    try (Env env = Env.open()) {
      DataTable table = env.create(dedupSchema(), "t");
      assertTrue(PaimonMorEligibility.hasDeletionVector(
          Collections.singletonList(new PaimonSplit(split))));
      assertFalse(PaimonMorEligibility.usesOrc(table,
          Collections.singletonList(new PaimonSplit(split))));
    }
  }

  @Test
  public void testMixedSchemaIdIneligible() throws Exception {
    DataFileMeta a = meta("data-1.parquet", 0L, 0);
    DataFileMeta b = meta("data-2.parquet", 1L, 0);
    PaimonSplit split = new PaimonSplit(DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Arrays.asList(a, b))
        .build());
    assertEquals("mixed-schema-id", check(dedupSchema(), split));
  }

  @Test
  public void testThinPrimaryKeyOnlyEligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
        .build();
    assertNull(check(schema, nonRawSplit()));
  }

  private static String check(Schema schema, PaimonSplit split) throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonMorEligibility.ineligibleReason(
          table, Collections.singletonList(split));
    }
  }

  private static Schema dedupSchema() {
    return pkSchema(CoreOptions.MergeEngine.DEDUPLICATE.toString());
  }

  private static Schema pkSchema(String engine) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(), engine)
        .build();
  }

  private static PaimonSplit nonRawSplit() {
    return nonRawSplit("data-1.parquet");
  }

  private static PaimonSplit nonRawSplit(String fileName) {
    return new PaimonSplit(dataSplitBuilder(fileName).build());
  }

  private static PaimonSplit rawSplit() {
    return new PaimonSplit(
        dataSplitBuilder("data-1.parquet").rawConvertible(true).build());
  }

  private static DataSplit.Builder dataSplitBuilder(String fileName) {
    return DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Collections.singletonList(meta(fileName, 0L, 0)));
  }

  private static DataFileMeta meta(String fileName, long schemaId, int level) {
    return DataFileMeta.create(fileName, 1L, 1L, BinaryRow.EMPTY_ROW,
        BinaryRow.EMPTY_ROW, SimpleStats.EMPTY_STATS, SimpleStats.EMPTY_STATS,
        /* minSequenceNumber */ 0L, /* maxSequenceNumber */ 0L, schemaId,
        level, Collections.emptyList(), /* deleteRowCount */ null,
        /* embeddedIndex */ null, FileSource.APPEND, /* valueStatsCols */ null,
        /* externalPath */ null, /* firstRowId */ null, /* writeCols */ null);
  }

  private static final class Env implements AutoCloseable {
    private final File warehouse;
    private final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-mor-elig").toFile();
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
      deleteRecursively(warehouse);
    }

    private static void deleteRecursively(File file) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) deleteRecursively(child);
      }
      file.delete();
    }
  }
}
