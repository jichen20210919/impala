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

package org.apache.impala.planner.paimon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.planner.PaimonNativeHdfsScanNode;
import org.apache.impala.planner.PaimonScanPlanner;
import org.apache.impala.catalog.paimon.PaimonFileDescriptor;
import org.apache.impala.catalog.paimon.PaimonFileMetadataLoader;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.impala.catalog.paimon.PaimonFileMetadataLoader.BlockLocationSource;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.util.ListMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

/**
 * One append snapshot that contains both a Parquet file and an ORC file.
 * Eligibility stays raw-no-DV, and each file keeps its own HDFS format.
 */
public class PaimonNativeHdfsMixedFormatTest {
  private static final String DB = "db";

  @Test
  public void testMixedParquetOrcRawNoDv() throws Exception {
    try (Env env = Env.open()) {
      Identifier id = Identifier.create(DB, "mixed");
      Schema schema = Schema.newBuilder()
          .column("id", DataTypes.INT())
          .column("name", DataTypes.STRING())
          .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
          .build();
      FileStoreTable table = env.create(schema, id);
      write(table, GenericRow.of(1, BinaryString.fromString("parquet")));
      table = (FileStoreTable) env.catalog.getTable(id);
      FileStoreTable orc = table.copy(Collections.singletonMap(
          CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_ORC));
      write(orc, GenericRow.of(2, BinaryString.fromString("orc")));
      table = (FileStoreTable) env.catalog.getTable(id);

      List<Split> splits = table.newReadBuilder().newScan().plan().splits();
      List<PaimonSplit> wrapped = new ArrayList<>();
      Set<String> rawFormats = new TreeSet<>();
      for (Split split : splits) {
        wrapped.add(new PaimonSplit(split));
        assertTrue(split instanceof DataSplit);
        DataSplit dataSplit = (DataSplit) split;
        assertTrue(dataSplit.rawConvertible());
        for (RawFile raw : dataSplit.convertToRawFiles().get()) {
          rawFormats.add(raw.format().toLowerCase(Locale.ROOT));
        }
      }
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table, wrapped);
      assertTrue(result.isEligible());
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_RAW_NO_DV,
          result.getOutcome());
      assertEquals(Arrays.asList("orc", "parquet"), new ArrayList<>(rawFormats));

      // Warehouse paths are qualified onto the test HDFS default. Format stamping
      // does not need those blocks.
      PaimonFileMetadataLoader loader =
          new PaimonFileMetadataLoader(table, noBlockLocations());
      ListMap<TNetworkAddress> hosts = new ListMap<>();
      Set<HdfsFileFormat> loaded = EnumSet.noneOf(HdfsFileFormat.class);
      for (Split split : splits) {
        DataSplit dataSplit = (DataSplit) split;
        List<PaimonFileDescriptor> files = loader.loadSplit(dataSplit,
            dataSplit.convertToRawFiles().get(),
            dataSplit.deletionFiles().orElse(null), hosts);
        for (PaimonFileDescriptor file : files) {
          assertNull(file.deletionVector());
          loaded.add(file.fileFormat());
        }
      }
      assertEquals(EnumSet.of(HdfsFileFormat.PARQUET, HdfsFileFormat.ORC), loaded);
      assertTrue(PaimonNativeHdfsScanNode.allColumnarFormats(loaded));
    }
  }

  /**
   * Parquet, ORC, and Avro in one append snapshot stay raw-no-DV. Avro keeps
   * the scan from being all-columnar. AUTO still refuses Avro; forced does
   * not. ALTER TABLE cannot change file.format, so there is no SQL fixture
   * for this mix.
   */
  @Test
  public void testMixedParquetOrcAvroRawNoDv() throws Exception {
    try (Env env = Env.open()) {
      Identifier id = Identifier.create(DB, "mixed_avro");
      Schema schema = Schema.newBuilder()
          .column("id", DataTypes.INT())
          .column("name", DataTypes.STRING())
          .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
          .build();
      FileStoreTable table = env.create(schema, id);
      write(table, GenericRow.of(1, BinaryString.fromString("parquet")));
      table = (FileStoreTable) env.catalog.getTable(id);
      FileStoreTable orc = table.copy(Collections.singletonMap(
          CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_ORC));
      write(orc, GenericRow.of(2, BinaryString.fromString("orc")));
      table = (FileStoreTable) env.catalog.getTable(id);
      FileStoreTable avro = table.copy(Collections.singletonMap(
          CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_AVRO));
      write(avro, GenericRow.of(3, BinaryString.fromString("avro")));
      table = (FileStoreTable) env.catalog.getTable(id);

      List<Split> splits = table.newReadBuilder().newScan().plan().splits();
      List<PaimonSplit> wrapped = new ArrayList<>();
      Set<String> rawFormats = new TreeSet<>();
      for (Split split : splits) {
        wrapped.add(new PaimonSplit(split));
        DataSplit dataSplit = (DataSplit) split;
        assertTrue(dataSplit.rawConvertible());
        for (RawFile raw : dataSplit.convertToRawFiles().get()) {
          rawFormats.add(raw.format().toLowerCase(Locale.ROOT));
        }
      }
      PaimonNativeHdfsReadEligibility.Result result =
          PaimonNativeHdfsReadEligibility.evaluate(table, wrapped);
      assertTrue(result.isEligible());
      assertEquals(PaimonNativeHdfsReadEligibility.Outcome.NATIVE_HDFS_RAW_NO_DV,
          result.getOutcome());
      assertEquals(Arrays.asList("avro", "orc", "parquet"), new ArrayList<>(rawFormats));

      Set<HdfsFileFormat> formats = EnumSet.of(HdfsFileFormat.PARQUET,
          HdfsFileFormat.ORC, HdfsFileFormat.AVRO);
      assertFalse(PaimonNativeHdfsScanNode.allColumnarFormats(formats));
      assertTrue(PaimonNativeHdfsScanNode.allColumnarFormats(
          EnumSet.of(HdfsFileFormat.PARQUET, HdfsFileFormat.ORC)));
      // Per-file routing. Parquet and ORC stay selected under AUTO.
      assertNull(PaimonScanPlanner.rawFormatBlock("parquet", true));
      assertNull(PaimonScanPlanner.rawFormatBlock("orc", true));
      assertEquals("UNSUPPORTED_FILE_FORMAT:avro:not-wired",
          PaimonScanPlanner.rawFormatBlock("avro", true));
      assertNull(PaimonScanPlanner.rawFormatBlock("avro", false));
    }
  }

  private static BlockLocationSource noBlockLocations() {
    return new BlockLocationSource() {
      @Override
      public FileSystem fileSystem(Path path) { return null; }

      @Override
      public boolean supportsBlockLocations(FileSystem fs) { return false; }

      @Override
      public FileStatus fileStatus(FileSystem fs, Path path) { return null; }

      @Override
      public BlockLocation[] blockLocations(FileSystem fs, FileStatus status) {
        return null;
      }
    };
  }

  private static void write(FileStoreTable table, GenericRow row) throws Exception {
    File temp = Files.createTempDirectory("paimon-mixed-io-").toFile();
    IOManager ioManager = IOManager.create(temp.getAbsolutePath());
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    BatchTableWrite write = builder.newWrite().withIOManager(ioManager);
    BatchTableCommit commit = builder.newCommit();
    try {
      write.write(row);
      commit.commit(write.prepareCommit());
    } finally {
      write.close();
      commit.close();
      ioManager.close();
      Env.delete(temp);
    }
  }

  private static final class Env implements AutoCloseable {
    final File warehouse;
    final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-mixed-").toFile();
      Options options = new Options();
      options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase(DB, true);
      return new Env(warehouse, catalog);
    }

    FileStoreTable create(Schema schema, Identifier id) throws Exception {
      catalog.createTable(id, schema, false);
      return (FileStoreTable) catalog.getTable(id);
    }

    @Override
    public void close() throws Exception {
      catalog.close();
      delete(warehouse);
    }

    static void delete(File file) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) delete(child);
      }
      file.delete();
    }
  }
}
