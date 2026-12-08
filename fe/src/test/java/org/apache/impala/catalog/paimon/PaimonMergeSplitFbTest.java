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
import static org.junit.Assert.assertNull;

import org.apache.impala.fb.FbPaimonMergeFile;
import org.apache.impala.fb.FbPaimonMergeSplit;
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
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;

/** Merge-split FlatBuffer keeps file order, level, and engine. */
public class PaimonMergeSplitFbTest {
  private static final String DB = "db";

  @Test
  public void testLevelZeroFilesStayDistinct() throws Exception {
    try (Env env = Env.open()) {
      Table table = env.create(dedupSchema(), "t");
      DataFileMeta l0a = meta("a.parquet", 0);
      DataFileMeta l0b = meta("b.parquet", 0);
      DataFileMeta l1 = meta("c.parquet", 1);
      DataSplit split = DataSplit.builder()
          .withSnapshot(1L)
          .withPartition(BinaryRow.EMPTY_ROW)
          .withBucket(3)
          .withBucketPath("bucket-3")
          .withDataFiles(Arrays.asList(l0a, l0b, l1))
          .build();
      ByteBuffer encoded = PaimonUtil.createFbPaimonMergeSplit(table, split, 7L);
      FbPaimonMergeSplit root = FbPaimonMergeSplit.getRootAsFbPaimonMergeSplit(encoded);
      assertEquals(7L, root.splitId());
      assertEquals(3, root.bucket());
      assertEquals("deduplicate", root.mergeEngine());
      assertEquals(3, root.filesLength());
      assertFile(root.files(0), "bucket-3/a.parquet", 0, 0);
      assertFile(root.files(1), "bucket-3/b.parquet", 0, 1);
      assertFile(root.files(2), "bucket-3/c.parquet", 1, 2);
      assertNull(root.files(0).deletionVector());
    }
  }

  private static void assertFile(FbPaimonMergeFile file, String path, int level,
      int index) {
    assertEquals(path, file.path());
    assertEquals("parquet", file.fileFormat());
    assertEquals(level, file.level());
    assertEquals(index, file.fileIndex());
    assertEquals(1L, file.fileSize());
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

  private static DataFileMeta meta(String fileName, int level) {
    return DataFileMeta.create(fileName, 1L, 1L, BinaryRow.EMPTY_ROW,
        BinaryRow.EMPTY_ROW, SimpleStats.EMPTY_STATS, SimpleStats.EMPTY_STATS,
        0L, 0L, 0L, level, Collections.emptyList(), null, null,
        FileSource.APPEND, null, null, null, null);
  }

  private static final class Env implements AutoCloseable {
    private final File warehouse;
    private final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-merge-fb").toFile();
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
