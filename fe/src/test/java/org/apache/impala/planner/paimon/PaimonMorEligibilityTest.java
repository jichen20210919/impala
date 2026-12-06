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
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;

/**
 * Coverage for {@link PaimonMorEligibility} dedup/aggregation Parquet/ORC gates.
 */
public class PaimonMorEligibilityTest {
  private static final String DB = "db";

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
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
        .build();
    assertNull(check(schema, nonRawSplit()));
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
        .option("deletion-vectors.enabled", "false")
        .build();
    assertNull(check(schema, nonRawSplit()));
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
        .build();
    assertNull(check(schema, nonRawSplit()));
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
  public void testPartialUpdateSequenceGroupBadTypeIneligible() throws Exception {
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
  public void testAggregationSumBigintEligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("amount", DataTypes.BIGINT())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.AGGREGATE.toString())
        .option("fields.amount.aggregate-function", "sum")
        .build();
    assertNull(check(schema, nonRawSplit()));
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
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
        .build();
    assertEquals("all-raw-convertible", check(schema, rawSplit()));
  }

  @Test
  public void testOrcFileEligible() throws Exception {
    Schema schema = dedupSchema();
    assertNull(check(schema, nonRawSplit("data-1.orc")));
  }

  @Test
  public void testAvroFileIneligible() throws Exception {
    Schema schema = dedupSchema();
    assertEquals("format:avro", check(schema, nonRawSplit("data-1.avro")));
  }

  @Test
  public void testMixedSchemaIdEligible() throws Exception {
    // Field-id projection onto the current scan tuple covers thin evolution.
    Schema schema = dedupSchema();
    DataFileMeta a = metaWithSchema("data-1.parquet", /* schemaId */ 0L);
    DataFileMeta b = metaWithSchema("data-2.parquet", /* schemaId */ 1L);
    PaimonSplit split = new PaimonSplit(DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(java.util.Arrays.asList(a, b))
        .build());
    assertNull(check(schema, split));
  }

  private static String check(Schema schema, PaimonSplit split) throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonMorEligibility.ineligibleReason(
          table, Collections.singletonList(split));
    }
  }

  private static Schema dedupSchema() {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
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
        .withDataFiles(Collections.singletonList(metaWithSchema(fileName, 0L)));
  }

  private static DataFileMeta metaWithSchema(String fileName, long schemaId) {
    return DataFileMeta.create(fileName, 1L, 1L, BinaryRow.EMPTY_ROW,
        BinaryRow.EMPTY_ROW, SimpleStats.EMPTY_STATS, SimpleStats.EMPTY_STATS,
        /* minSequenceNumber */ 0L, /* maxSequenceNumber */ 0L, schemaId,
        /* level */ 0, Collections.emptyList(), /* deleteRowCount */ null,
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

    private static void deleteRecursively(File f) {
      File[] children = f.listFiles();
      if (children != null) {
        for (File c : children) deleteRecursively(c);
      }
      f.delete();
    }
  }
}
