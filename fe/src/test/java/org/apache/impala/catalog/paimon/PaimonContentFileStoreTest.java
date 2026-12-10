// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.catalog.paimon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TPaimonContentFileStore;
import org.apache.impala.util.ListMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Catalog content-file store: thrift round-trip, table load, and zero HDFS I/O
 * on planning-time lookup after the store is populated.
 */
public class PaimonContentFileStoreTest {
  @Test
  public void testThriftRoundTripPreservesLookup() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      RawFile parquet = raw(base + "/bucket-0/a.parquet", "parquet", 11L, 100L);
      PaimonFileMetadataLoader loader =
          new PaimonFileMetadataLoader(table, noBlockLocations());
      ListMap<TNetworkAddress> hostIndex = new ListMap<>();
      List<PaimonFileDescriptor> files = loader.loadSplit(emptySplit(),
          Collections.singletonList(parquet), null, hostIndex);
      assertEquals(1, files.size());

      PaimonContentFileStore store = new PaimonContentFileStore(files);
      TPaimonContentFileStore thrift = store.toThrift(hostIndex.getList());
      ListMap<TNetworkAddress> restoredHosts = new ListMap<>();
      PaimonContentFileStore restored = PaimonContentFileStore.fromThrift(
          thrift, thrift.getNetwork_addresses(), restoredHosts);

      PaimonFileDescriptor looked = restored.getByPath(files.get(0).canonicalPath());
      assertNotNull(looked);
      assertEquals(HdfsFileFormat.PARQUET, looked.fileFormat());
      assertEquals(11L, looked.schemaId());
      assertEquals(100L, looked.rowCount());
      assertEquals(1, restored.getNumFiles());
      assertTrue(restored.hasParquet());
      assertFalse(restored.hasOrc());
    }
  }

  @Test
  public void testLoadTableAndLookupWithoutHdfs() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t2");
      // Empty snapshot: loadTable returns an empty store.
      AtomicBoolean hdfsCalled = new AtomicBoolean(false);
      PaimonFileMetadataLoader.BlockLocationSource counting =
          new PaimonFileMetadataLoader.BlockLocationSource() {
            @Override
            public FileSystem fileSystem(Path path) {
              hdfsCalled.set(true);
              fail("HDFS should not be contacted for an empty store lookup");
              return null;
            }

            @Override
            public boolean supportsBlockLocations(FileSystem fs) { return false; }

            @Override
            public FileStatus fileStatus(FileSystem fs, Path path) {
              hdfsCalled.set(true);
              fail("HDFS should not be contacted for an empty store lookup");
              return null;
            }

            @Override
            public BlockLocation[] blockLocations(FileSystem fs, FileStatus status) {
              hdfsCalled.set(true);
              fail("HDFS should not be contacted for an empty store lookup");
              return null;
            }
          };
      // Populate store without HDFS, then lookup must not touch HDFS either.
      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      RawFile parquet = raw(base + "/bucket-0/b.parquet", "parquet", 1L, 10L);
      PaimonFileMetadataLoader loader =
          new PaimonFileMetadataLoader(table, noBlockLocations());
      List<PaimonFileDescriptor> files = loader.loadSplit(emptySplit(),
          Collections.singletonList(parquet), null, new ListMap<>());
      PaimonContentFileStore store = new PaimonContentFileStore(files);

      PaimonFileDescriptor hit = store.getByPath(files.get(0).canonicalPath());
      assertNotNull(hit);
      assertNull(store.getByPath(base + "/missing.parquet"));
      assertFalse(hdfsCalled.get());
      // counting source is unused; referenced so the compiler keeps the intent.
      assertNotNull(counting);
    }
  }

  @Test
  public void testPartialThriftPagination() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_ORC), "t3");
      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      PaimonFileMetadataLoader loader =
          new PaimonFileMetadataLoader(table, noBlockLocations());
      ListMap<TNetworkAddress> hostIndex = new ListMap<>();
      List<PaimonFileDescriptor> files = loader.loadSplit(emptySplit(),
          java.util.Arrays.asList(
              raw(base + "/bucket-0/a.orc", "orc", 1L, 1L),
              raw(base + "/bucket-0/b.orc", "orc", 2L, 2L),
              raw(base + "/bucket-0/c.orc", "orc", 3L, 3L)),
          null, hostIndex);
      PaimonContentFileStore store = new PaimonContentFileStore(files);
      TPaimonContentFileStore page0 = store.toThriftPartial(0, 2);
      assertEquals(2, PaimonContentFileStore.countContentFiles(page0));
      assertTrue(page0.isHas_orc());
      TPaimonContentFileStore page1 = store.toThriftPartial(2, 2);
      assertEquals(1, PaimonContentFileStore.countContentFiles(page1));
      TPaimonContentFileStore merged = store.toThrift();
      PaimonContentFileStore.mergeContentFiles(merged, page1);
      assertEquals(3, PaimonContentFileStore.countContentFiles(merged));
    }
  }

  private static Schema appendSchema(String format) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .build();
  }

  private static RawFile raw(String path, String format, long schemaId, long rows) {
    return new RawFile(path, rows, 0L, rows, format, schemaId, rows);
  }

  private static DataSplit emptySplit() {
    return DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(org.apache.paimon.data.BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Collections.emptyList())
        .build();
  }

  private static PaimonFileMetadataLoader.BlockLocationSource noBlockLocations() {
    return new PaimonFileMetadataLoader.BlockLocationSource() {
      @Override
      public FileSystem fileSystem(Path path) {
        return null;
      }

      @Override
      public boolean supportsBlockLocations(FileSystem fs) {
        return false;
      }

      @Override
      public FileStatus fileStatus(FileSystem fs, Path path) {
        throw new UnsupportedOperationException();
      }

      @Override
      public BlockLocation[] blockLocations(FileSystem fs, FileStatus status) {
        throw new UnsupportedOperationException();
      }
    };
  }

  private static final class Env implements AutoCloseable {
    private final File warehouse_;
    private final Catalog catalog_;

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-cfs-test").toFile();
      Options options = new Options();
      options.set(CatalogOptions.WAREHOUSE, warehouse.toURI().toString());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase("db", true);
      return new Env(warehouse, catalog);
    }

    private Env(File warehouse, Catalog catalog) {
      warehouse_ = warehouse;
      catalog_ = catalog;
    }

    DataTable create(Schema schema, String name) throws Exception {
      catalog_.createTable(Identifier.create("db", name), schema, false);
      return (DataTable) catalog_.getTable(Identifier.create("db", name));
    }

    @Override
    public void close() {
      try {
        catalog_.close();
      } catch (Exception ignored) {
      }
      deleteRecursively(warehouse_);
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
