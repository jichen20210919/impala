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

import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.paimon.PaimonAvroSchemas;
import org.apache.impala.planner.PaimonScanPlanner;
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
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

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
  public void testAppendAvroEligible() throws Exception {
    // No functional_parquet Avro Paimon table exists, so this is the planner-level
    // coverage for a raw Avro append schema.
    assertNull(check(appendSchema(CoreOptions.FILE_FORMAT_AVRO)));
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

  /**
   * The row lineage columns of a row-tracking table (row_id and sequence_number) are
   * not read by the native scan, even without data evolution.
   */
  @Test
  public void testRowTrackingIneligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
        .build();
    assertEquals("UNSUPPORTED_ROW_TRACKING:row-tracking", check(schema));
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
  public void testDedupNonRawIsMorNoDv() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
        .build();
    assertNull(checkWithSplits(schema, new PaimonSplit(dataSplit("data-1.parquet"))));
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.parquet"))));
      assertEquals(
          PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_NO_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testDedupNonRawWithDvIsMorWithDv() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
        .build();
    DataSplit split = dataSplitBuilder("data-1.parquet")
        .withDataDeletionFiles(Collections.singletonList(
            new DeletionFile("bucket-0/data-1.parquet.dv", 0L, 8L, 1L)))
        .build();
    assertNull(checkWithSplits(schema, new PaimonSplit(split)));
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(split)));
      assertEquals(
          PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_WITH_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testDedupOrcNonRawIsMorNoDv() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_ORC)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.DEDUPLICATE.toString())
        .build();
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.orc"))));
      assertEquals(
          PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_NO_DV,
          result.getOutcome());
      assertTrue(PaimonMorEligibility.usesOrc(table,
          Collections.singletonList(new PaimonSplit(dataSplit("data-1.orc")))));
    }
  }

  @Test
  public void testAutoSelectsOrcAndMorDv() {
    // Forced mode never consults the AUTO gate.
    assertNull(PaimonScanPlanner.morAutoBlock(false, true, true));
    // Parquet dedup with no DV remains eligible under AUTO.
    assertNull(PaimonScanPlanner.morAutoBlock(true, false, false));
    // C28: ORC and any deletion vector may select NATIVE_HDFS under AUTO.
    assertNull(PaimonScanPlanner.morAutoBlock(true, true, false));
    assertNull(PaimonScanPlanner.morAutoBlock(true, false, true));
    assertNull(PaimonScanPlanner.morAutoBlock(true, true, true));
    // C31b: AUTO selects thin aggregation. ORC and deletion vectors still
    // follow AUTO_PARQUET_ORC_MOR_DV.
    assertNull(PaimonScanPlanner.morAutoBlock(false, false, false, "aggregation"));
    assertNull(PaimonScanPlanner.morAutoBlock(true, false, false, "aggregation"));
    assertNull(PaimonScanPlanner.morAutoBlock(true, true, true, "aggregation"));
    // C31d: AUTO selects first-row. ORC and deletion vectors still follow
    // AUTO_PARQUET_ORC_MOR_DV.
    assertNull(PaimonScanPlanner.morAutoBlock(false, false, false, "first-row"));
    assertNull(PaimonScanPlanner.morAutoBlock(true, false, false, "first-row"));
    // C31f: AUTO selects thin partial-update. Sequence-group is a separate
    // eligibility gate, not this flag.
    assertNull(PaimonScanPlanner.morAutoBlock(
        false, false, false, "partial-update"));
    assertNull(PaimonScanPlanner.morAutoBlock(
        true, false, false, "partial-update"));
    // C31h: AUTO selects sequence-group partial-update.
    assertNull(PaimonScanPlanner.morAutoBlock(
        false, false, false, "partial-update", true));
    assertNull(PaimonScanPlanner.morAutoBlock(
        true, false, false, "partial-update", true));
  }

  @Test
  public void testAggregationNonRawIsMor() throws Exception {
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
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.parquet"))));
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_NO_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testUnsupportedAggregationFunction() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.AGGREGATE.toString())
        .option("fields.v.aggregate-function", "min")
        .build();
    assertEquals("UNSUPPORTED_MERGE_ENGINE:agg-function:v=min", checkWithSplits(schema,
        new PaimonSplit(dataSplit("data-1.parquet"))));
  }

  @Test
  public void testPartialUpdateNonRawIsMor() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.PARTIAL_UPDATE.toString())
        .build();
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.parquet"))));
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_NO_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testPartialUpdateSequenceGroupIsMor() throws Exception {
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
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.parquet"))));
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_NO_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testPartialUpdateSequenceGroupBadTypeUnsupported() throws Exception {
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
    assertEquals("UNSUPPORTED_MERGE_ENGINE:sequence-group-type:sg",
        checkWithSplits(schema, new PaimonSplit(dataSplit("data-1.parquet"))));
  }

  @Test
  public void testFirstRowNonRawIsMor() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.FIRST_ROW.toString())
        .build();
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(dataSplit("data-1.parquet"))));
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_MOR_NO_DV,
          result.getOutcome());
    }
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
  public void testRawAvroFileEligible() throws Exception {
    assertNull(checkWithSplits(appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(rawDataSplit("data-1.avro"))));
  }

  @Test
  public void testRawAvroWithDvFullFileEligible() throws Exception {
    DataSplit avroDv = avroDvSplit("data-1.avro");
    assertNull(checkWithSplits(appendSchema(CoreOptions.FILE_FORMAT_AVRO),
        new PaimonSplit(avroDv)));
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_AVRO), "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(avroDv)));
      assertTrue(result.isEligible());
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_RAW_WITH_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testMixedParquetDvAndAvroNoDvEligible() throws Exception {
    assertNull(checkWithSplits(appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(mixedSplit(true, false))));
  }

  @Test
  public void testMixedParquetAndAvroIndependentDvsEligible() throws Exception {
    DataSplit mixed = mixedSplit(true, true);
    assertNull(checkWithSplits(appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(mixed)));
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table,
              Collections.singletonList(new PaimonSplit(mixed)));
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_RAW_WITH_DV,
          result.getOutcome());
    }
  }

  @Test
  public void testAvroDvPartialAndMultiRangeIneligible() {
    PaimonAvroDvRangePolicy.Range full =
        new PaimonAvroDvRangePolicy.Range("f.avro", 0L, 100L, 100L);
    PaimonAvroDvRangePolicy.Range partial =
        new PaimonAvroDvRangePolicy.Range("f.avro", 10L, 90L, 100L);
    PaimonAvroDvRangePolicy.Range prefix =
        new PaimonAvroDvRangePolicy.Range("f.avro", 0L, 40L, 100L);
    assertNull(PaimonAvroDvRangePolicy.rejectionForFile(
        Collections.singletonList(full)));
    assertEquals(PaimonAvroDvRangePolicy.PARTIAL_RANGE,
        PaimonAvroDvRangePolicy.rejectionForFile(Collections.singletonList(partial)));
    assertEquals(PaimonAvroDvRangePolicy.PARTIAL_RANGE,
        PaimonAvroDvRangePolicy.rejectionForFile(Collections.singletonList(prefix)));
    assertEquals(PaimonAvroDvRangePolicy.MULTI_RANGE,
        PaimonAvroDvRangePolicy.rejectionForFile(Arrays.asList(prefix, partial)));
    assertTrue(PaimonAvroDvRangePolicy.requiresFullFileScanRange(true, true));
    assertFalse(PaimonAvroDvRangePolicy.requiresFullFileScanRange(true, false));
    assertFalse(PaimonAvroDvRangePolicy.requiresFullFileScanRange(false, true));
    assertFalse(PaimonAvroDvRangePolicy.isFullFile(0L, 10L, 11L));
    assertTrue(PaimonAvroDvRangePolicy.isFullFile(0L, 0L, 0L));
  }

  @Test
  public void testAutoSelectsFullFileAvroDv() {
    // Forced NATIVE_HDFS does not consult the AUTO flag.
    assertNull(PaimonScanPlanner.autoAvroDeletionVectorBlock(false, true, true));
    // Parquet/ORC deletion vectors, and Avro with no deletion vector, stay
    // selected. Partial and multi-range Avro+DV never reach this helper.
    assertNull(PaimonScanPlanner.autoAvroDeletionVectorBlock(true, false, true));
    assertNull(PaimonScanPlanner.autoAvroDeletionVectorBlock(true, true, false));
    assertNull(PaimonScanPlanner.autoAvroDeletionVectorBlock(true, true, true));
  }

  @Test
  public void testRawParquetWithDvStillEligible() throws Exception {
    DataSplit parquetDv = dataSplitBuilder("data-1.parquet")
        .rawConvertible(true)
        .withDataDeletionFiles(Collections.singletonList(
            new DeletionFile("bucket-0/data-1.parquet.dv", 0L, 8L, 1L)))
        .build();
    assertNull(checkWithSplits(appendSchema(CoreOptions.FILE_FORMAT_PARQUET),
        new PaimonSplit(parquetDv)));
  }

  @Test
  public void testAvroTimestampAndTinyintIneligible() throws Exception {
    Schema timestamp = Schema.newBuilder()
        .column("ts", DataTypes.TIMESTAMP())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO)
        .build();
    assertEquals("UNSUPPORTED_PHYSICAL_TYPE:avro:timestamp_without_time_zone:ts",
        check(timestamp));
    Schema tiny = Schema.newBuilder()
        .column("c", DataTypes.TINYINT())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO)
        .build();
    assertEquals("UNSUPPORTED_PHYSICAL_TYPE:avro:tinyint:c", check(tiny));
  }

  @Test
  public void testAvroRenameAndPromotion() {
    TableSchema file = TableSchema.create(0L, Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .build());
    TableSchema renamed = TableSchema.create(1L, Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("title", DataTypes.STRING())
        .build());
    assertEquals("UNSUPPORTED_FILE_SCHEMA:avro-rename:name",
        PaimonAvroSchemas.evolutionReason(renamed, file));
    TableSchema wider = TableSchema.create(1L, Schema.newBuilder()
        .column("id", DataTypes.BIGINT())
        .column("name", DataTypes.STRING())
        .build());
    assertNull(PaimonAvroSchemas.evolutionReason(wider, file));
    assertEquals("UNSUPPORTED_FILE_SCHEMA:avro-promotion:id",
        PaimonAvroSchemas.evolutionReason(file, wider));
  }

  @Test
  public void testAvroAmbiguousName() {
    TableSchema current = new TableSchema(1L,
        Collections.singletonList(new DataField(2, "a", DataTypes.INT())),
        2, Collections.emptyList(), Collections.emptyList(),
        Collections.emptyMap(), null);
    TableSchema file = new TableSchema(0L,
        Collections.singletonList(new DataField(0, "a", DataTypes.INT())),
        0, Collections.emptyList(), Collections.emptyList(),
        Collections.emptyMap(), null);
    assertEquals("UNSUPPORTED_FILE_SCHEMA:avro-ambiguous-name:a",
        PaimonAvroSchemas.evolutionReason(current, file));
  }

  @Test
  public void testReaderSchemaOmitsFieldIds() {
    String json = PaimonAvroSchemas.recordJson(
        Arrays.asList("ID"), Collections.singletonList(Type.INT));
    assertTrue(json.contains("\"ID\""));
    assertFalse(json.contains("field-id"));
    assertFalse(json.contains("iceberg"));
  }

  @Test
  public void testAutoSelectsRawAvroNoDv() {
    assertNull(PaimonScanPlanner.rawFormatBlock("avro", true));
    assertNull(PaimonScanPlanner.rawFormatBlock("avro", false));
    assertNull(PaimonScanPlanner.rawFormatBlock("parquet", true));
    assertNull(PaimonScanPlanner.rawFormatBlock("orc", true));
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

  private static DataSplit avroDvSplit(String fileName) {
    return dataSplitBuilder(fileName)
        .rawConvertible(true)
        .withDataDeletionFiles(Collections.singletonList(
            new DeletionFile("bucket-0/" + fileName + ".dv", 0L, 8L, 1L)))
        .build();
  }

  /** Parquet plus Avro in one raw split. Each file's DV is independent. */
  private static DataSplit mixedSplit(boolean parquetDv, boolean avroDv) {
    DataFileMeta parquet = DataFileMeta.forAppend("data-1.parquet", 1L, 1L,
        SimpleStats.EMPTY_STATS, 0L, 0L, 0L, Collections.emptyList(), null,
        FileSource.APPEND, null, null, null, null);
    DataFileMeta avro = DataFileMeta.forAppend("data-2.avro", 1L, 1L,
        SimpleStats.EMPTY_STATS, 0L, 0L, 0L, Collections.emptyList(), null,
        FileSource.APPEND, null, null, null, null);
    List<DeletionFile> deletionFiles = new ArrayList<>();
    deletionFiles.add(parquetDv
        ? new DeletionFile("bucket-0/data-1.parquet.dv", 0L, 8L, 1L) : null);
    deletionFiles.add(avroDv
        ? new DeletionFile("bucket-0/data-2.avro.dv", 0L, 8L, 1L) : null);
    return DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Arrays.asList(parquet, avro))
        .rawConvertible(true)
        .withDataDeletionFiles(deletionFiles)
        .build();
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
