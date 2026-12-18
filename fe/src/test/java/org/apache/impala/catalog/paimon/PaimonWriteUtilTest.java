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

package org.apache.impala.catalog.paimon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.catalog.paimon.PaimonOverwriteSpec;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;

public class PaimonWriteUtilTest {
  private static final String DB = "db";

  @Test
  public void testKeyDynamicJniRejectedWhenModeOff() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    assertNotNull(PaimonWriteUtil.getUnsupportedJniWriteReason(
        table, TPaimonCrossPartitionInsertMode.OFF));
  }

  @Test
  public void testKeyDynamicJniAllowedWhenModeSingle() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    assertNull(PaimonWriteUtil.getUnsupportedJniWriteReason(
        table, TPaimonCrossPartitionInsertMode.SINGLE));
    assertFalse(PaimonWriteUtil.requiresSingleWriter(
        table, TPaimonCrossPartitionInsertMode.OFF));
    assertTrue(PaimonWriteUtil.requiresSingleWriter(
        table, TPaimonCrossPartitionInsertMode.SINGLE));
  }

  @Test
  public void testCrossPartitionOverwriteRejected() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true,
            java.util.Collections.singletonMap("dt", "2024-01-01")),
        TPaimonCrossPartitionInsertMode.SINGLE));
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true, null),
        TPaimonCrossPartitionInsertMode.SINGLE));
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true, null),
        TPaimonCrossPartitionInsertMode.DISTRIBUTED));
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true,
            java.util.Collections.singletonMap("dt", "p1")),
        TPaimonCrossPartitionInsertMode.DISTRIBUTED));
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true, new java.util.HashMap<>()),
        TPaimonCrossPartitionInsertMode.DISTRIBUTED));
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true, new java.util.HashMap<>()),
        TPaimonCrossPartitionInsertMode.SINGLE));
    FileStoreTable pkPartTable = createPartitionInPkTable();
    assertNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        pkPartTable, PaimonOverwriteSpec.fromFinalizeParams(true, new java.util.HashMap<>()),
        TPaimonCrossPartitionInsertMode.SINGLE));
  }

  @Test
  public void testCrossPartitionInsertRejectsNonDeduplicateMerge() throws Exception {
    FileStoreTable table = createKeyDynamicTableWithOptions(
        Schema.newBuilder()
            .column("id", DataTypes.INT().notNull())
            .column("amount", DataTypes.BIGINT())
            .column("dt", DataTypes.STRING())
            .primaryKey("id")
            .partitionKeys("dt")
            .option(CoreOptions.MERGE_ENGINE.key(), "aggregation")
            .option("fields.amount.aggregate-function", "sum")
            .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
            .build());
    assertNotNull(PaimonWriteUtil.getUnsupportedCrossPartitionInsertReason(table));
  }

  @Test
  public void testCrossPartitionInsertRejectsIndexTtl() throws Exception {
    FileStoreTable table = createKeyDynamicTableWithOptions(
        Schema.newBuilder()
            .column("id", DataTypes.INT().notNull())
            .column("name", DataTypes.STRING())
            .column("dt", DataTypes.STRING())
            .primaryKey("id")
            .partitionKeys("dt")
            .option(CoreOptions.CROSS_PARTITION_UPSERT_INDEX_TTL.key(), "1h")
            .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
            .build());
    assertNotNull(PaimonWriteUtil.getUnsupportedCrossPartitionInsertReason(table));
  }

  @Test
  public void testCrossPartitionOverwriteRejectsNonDeduplicateMerge() throws Exception {
    FileStoreTable table = createKeyDynamicTableWithOptions(
        Schema.newBuilder()
            .column("id", DataTypes.INT().notNull())
            .column("amount", DataTypes.BIGINT())
            .column("dt", DataTypes.STRING())
            .primaryKey("id")
            .partitionKeys("dt")
            .option(CoreOptions.MERGE_ENGINE.key(), "aggregation")
            .option("fields.amount.aggregate-function", "sum")
            .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
            .build());
    assertNotNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true, null),
        TPaimonCrossPartitionInsertMode.SINGLE));
  }

  @Test
  public void testCrossPartitionOverwriteRejectsIndexTtl() throws Exception {
    FileStoreTable table = createKeyDynamicTableWithOptions(
        Schema.newBuilder()
            .column("id", DataTypes.INT().notNull())
            .column("name", DataTypes.STRING())
            .column("dt", DataTypes.STRING())
            .primaryKey("id")
            .partitionKeys("dt")
            .option(CoreOptions.CROSS_PARTITION_UPSERT_INDEX_TTL.key(), "1h")
            .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
            .build());
    assertNotNull(PaimonWriteUtil.getUnsupportedCrossPartitionOverwriteReason(
        table, PaimonOverwriteSpec.fromFinalizeParams(true,
            java.util.Collections.singletonMap("dt", "p1")),
        TPaimonCrossPartitionInsertMode.SINGLE));
  }

  @Test
  public void testDistributedModeAllowedAtJniGate() throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    assertNull(PaimonWriteUtil.getUnsupportedJniWriteReason(
        table, TPaimonCrossPartitionInsertMode.DISTRIBUTED));
    assertTrue(PaimonWriteUtil.usesDistributedCrossPartitionInsert(
        table, TPaimonCrossPartitionInsertMode.DISTRIBUTED));
    assertFalse(PaimonWriteUtil.requiresSingleWriter(
        table, TPaimonCrossPartitionInsertMode.DISTRIBUTED));
  }

  @Test
  public void testChangelogInputInsertAllowedDmlRejected() throws Exception {
    FileStoreTable table = createKeyDynamicTableWithOptions(Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.CHANGELOG_PRODUCER.key(),
            CoreOptions.ChangelogProducer.INPUT.toString())
        .build());
    // INSERT writes the input changelog with +I records.
    assertNull(PaimonWriteUtil.getUnsupportedJniWriteReason(table));
    assertNull(PaimonWriteUtil.getUnsupportedWriteReason(table));
    // Row-level DML would have to write -U/+U pairs.
    assertEquals("'changelog-producer' = 'input' is not supported",
        PaimonWriteUtil.getUnsupportedChangelogProducerForRewriteReason(table));
  }

  @Test
  public void testChangelogProducerNoneAllowsRewrite() throws Exception {
    FileStoreTable table = createKeyDynamicTableWithOptions(Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build());
    assertNull(PaimonWriteUtil.getUnsupportedChangelogProducerForRewriteReason(table));
  }

  private static FileStoreTable createKeyDynamicTable() throws Exception {
  return createKeyDynamicTableWithOptions(Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("dt")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build());
  }

  private static FileStoreTable createKeyDynamicTableWithOptions(Schema schema)
      throws Exception {
    File warehouse = Files.createTempDirectory("paimon-key-dynamic").toFile();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase(DB, true);
    catalog.createTable(Identifier.create(DB, "t"), schema, false);
    return (FileStoreTable) catalog.getTable(Identifier.create(DB, "t"));
  }

  private static FileStoreTable createPartitionInPkTable() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING().notNull())
        .primaryKey("id", "dt")
        .partitionKeys("dt")
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    File warehouse = Files.createTempDirectory("paimon-pk-part").toFile();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase(DB + "_pk", true);
    catalog.createTable(Identifier.create(DB + "_pk", "t"), schema, false);
    return (FileStoreTable) catalog.getTable(Identifier.create(DB + "_pk", "t"));
  }
}