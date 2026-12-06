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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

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
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Collections;

/**
 * Coverage for {@link PaimonUtil#createFbPaimonMergeSplit}.
 */
public class PaimonMergeSplitFbTest {
  @Test
  public void testEncodeDedupSplitWithDv() throws Exception {
    File warehouse = Files.createTempDirectory("paimon-merge-fb").toFile();
    try {
      Options options = new Options();
      options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase("db", true);
      Schema schema = Schema.newBuilder()
          .column("id", DataTypes.INT())
          .column("v", DataTypes.STRING())
          .primaryKey("id")
          .option(CoreOptions.BUCKET.key(), "1")
          .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
          .option(CoreOptions.MERGE_ENGINE.key(),
              CoreOptions.MergeEngine.DEDUPLICATE.toString())
          .build();
      Identifier id = Identifier.create("db", "t");
      catalog.createTable(id, schema, false);
      Table table = catalog.getTable(id);

      DataFileMeta meta = DataFileMeta.forAppend("data-1.parquet", 128L, 10L,
          SimpleStats.EMPTY_STATS, 0L, 0L, 0L, Collections.emptyList(), null,
          FileSource.APPEND, null, null, null, null);
      DeletionFile del = new DeletionFile("dv.bin", 8L, 16L, 2L);
      DataSplit split = DataSplit.builder()
          .withSnapshot(1L)
          .withPartition(BinaryRow.EMPTY_ROW)
          .withBucket(0)
          .withBucketPath("bucket-0")
          .withDataFiles(Collections.singletonList(meta))
          .withDataDeletionFiles(Collections.singletonList(del))
          .build();

      ByteBuffer buf = PaimonUtil.createFbPaimonMergeSplit(table, split, 7L);
      assertNotNull(buf);
      FbPaimonMergeSplit decoded = FbPaimonMergeSplit.getRootAsFbPaimonMergeSplit(buf);
      assertEquals(7L, decoded.splitId());
      assertEquals(0, decoded.bucket());
      assertEquals("deduplicate", decoded.mergeEngine());
      assertEquals(1, decoded.filesLength());
      FbPaimonMergeFile file = decoded.files(0);
      assertTrue(file.path().endsWith("data-1.parquet"));
      assertEquals(128L, file.fileSize());
      assertEquals("parquet", file.fileFormat());
      assertNotNull(file.deletionVector());
      assertEquals("dv.bin", file.deletionVector().path());
      catalog.close();
    } finally {
      deleteRecursively(warehouse);
    }
  }

  private static void deleteRecursively(File f) {
    File[] children = f.listFiles();
    if (children != null) {
      for (File c : children) deleteRecursively(c);
    }
    f.delete();
  }
}
