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
 * Coverage for {@link PaimonMorEligibility} dedup-only gates (Phase M1).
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
  public void testPartialUpdateIneligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.MERGE_ENGINE.key(),
            CoreOptions.MergeEngine.PARTIAL_UPDATE.toString())
        .build();
    assertEquals("merge-engine:partial-update", check(schema, nonRawSplit()));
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

  private static String check(Schema schema, PaimonSplit split) throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(schema, "t");
      return PaimonMorEligibility.ineligibleReason(
          table, Collections.singletonList(split));
    }
  }

  private static PaimonSplit nonRawSplit() {
    return new PaimonSplit(dataSplitBuilder("data-1.parquet").build());
  }

  private static PaimonSplit rawSplit() {
    return new PaimonSplit(
        dataSplitBuilder("data-1.parquet").rawConvertible(true).build());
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
