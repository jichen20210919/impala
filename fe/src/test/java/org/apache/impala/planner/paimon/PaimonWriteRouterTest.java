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

import org.apache.impala.thrift.TPaimonWriteTypeMode;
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

/**
 * WM/TG gate coverage for {@link PaimonWriteRouter}. Null means native-eligible.
 */
public class PaimonWriteRouterTest {
  private static final String DB = "db";

  @Test
  public void testAppendUnawareNative() throws Exception {
    assertNull(route(appendSchema(CoreOptions.FILE_FORMAT_PARQUET, "-1")));
  }

  @Test
  public void testAppendFixedBucketNative() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.BUCKET_KEY.key(), "id")
        .build();
    assertNull(route(schema));
  }

  @Test
  public void testPkFixedBucketNative() throws Exception {
    assertNull(route(pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "2")));
  }

  @Test
  public void testPkDeletionVectorsNative() throws Exception {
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
  public void testDynamicBucketJni() throws Exception {
    assertEquals("bucket:dynamic",
        route(pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "-1")));
  }

  @Test
  public void testPostponeBucketJni() throws Exception {
    assertEquals("bucket:postpone",
        route(pkSchema(CoreOptions.MergeEngine.DEDUPLICATE, "-2")));
  }

  @Test
  public void testChangelogFullCompactionAutoJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.CHANGELOG_PRODUCER.key(),
            CoreOptions.ChangelogProducer.FULL_COMPACTION.toString())
        .option(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "1")
        .build();
    assertEquals("changelog:full-compaction", route(schema));
  }

  @Test
  public void testChangelogFullCompactionWithoutDeltaStillNative() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.CHANGELOG_PRODUCER.key(),
            CoreOptions.ChangelogProducer.FULL_COMPACTION.toString())
        .build();
    assertNull(route(schema));
  }

  @Test
  public void testChangelogInputJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "2")
        .option(CoreOptions.CHANGELOG_PRODUCER.key(),
            CoreOptions.ChangelogProducer.INPUT.toString())
        .build();
    assertEquals("changelog:input", route(schema));
  }

  @Test
  public void testCrossPartitionJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("p", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("p")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "2")
        .build();
    assertEquals("cross-partition", route(schema));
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
  public void testTimeColumnJni() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("t", DataTypes.TIME())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    assertEquals("type:time", route(schema));
  }

  @Test
  public void testUnsupportedFormatJni() throws Exception {
    assertEquals("format:csv",
        route(appendSchema("csv", "-1")));
  }

  @Test
  public void testUnsupportedFsSchemeJni() throws Exception {
    try (Env env = Env.open()) {
      FileStoreTable table = env.create(
          appendSchema(CoreOptions.FILE_FORMAT_PARQUET, "-1"), "t");
      assertEquals("fs:foo",
          PaimonWriteRouter.nativeFallbackReason(table, "foo://bucket/path"));
    }
  }

  @Test
  public void testJniModeOverride() throws Exception {
    try (Env env = Env.open()) {
      FileStoreTable table = env.create(
          appendSchema(CoreOptions.FILE_FORMAT_PARQUET, "-1"), "t");
      assertEquals(PaimonWriteRouter.JNI_OVERRIDE_REASON,
          PaimonWriteRouter.nativeFallbackReason(TPaimonWriteTypeMode.JNI, table));
    }
  }

  @Test
  public void testMustRejectNative() throws Exception {
    assertTrue(PaimonWriteRouter.mustRejectNative(
        TPaimonWriteTypeMode.NATIVE, "bucket:dynamic"));
    assertFalse(PaimonWriteRouter.mustRejectNative(
        TPaimonWriteTypeMode.AUTO, "bucket:dynamic"));
    assertFalse(PaimonWriteRouter.mustRejectNative(
        TPaimonWriteTypeMode.NATIVE, null));
    assertFalse(PaimonWriteRouter.mustRejectNative(
        TPaimonWriteTypeMode.NATIVE, PaimonWriteRouter.JNI_OVERRIDE_REASON));
    assertTrue(PaimonWriteRouter.mustRejectNative(
        TPaimonWriteTypeMode.NATIVE, "changelog:full-compaction"));
  }

  private static String route(Schema schema) throws Exception {
    try (Env env = Env.open()) {
      FileStoreTable table = env.create(schema, "t");
      return PaimonWriteRouter.nativeFallbackReason(table);
    }
  }

  private static Schema appendSchema(String format, String bucket) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .option(CoreOptions.BUCKET.key(), bucket)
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

  private static final class Env implements AutoCloseable {
    final File warehouse;
    final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-write-router-").toFile();
      Options options = new Options();
      options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase(DB, true);
      return new Env(warehouse, catalog);
    }

    FileStoreTable create(Schema schema, String name) throws Exception {
      Identifier id = Identifier.create(DB, name);
      catalog.createTable(id, schema, false);
      return (FileStoreTable) catalog.getTable(id);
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
