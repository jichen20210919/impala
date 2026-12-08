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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.fb.FbPaimonDataFileFormat;
import org.apache.impala.fb.FbPaimonDeletionVector;
import org.apache.impala.fb.FbPaimonPartitionValue;
import org.apache.impala.fb.FbPaimonSplitMetadata;
import org.apache.impala.fb.FbSplitFileMetadata;
import org.apache.impala.planner.PaimonScanPlanner;
import org.apache.impala.planner.paimon.PaimonFsTableAdapter;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.THdfsTable;
import org.apache.impala.thrift.TNetworkAddress;
import org.apache.impala.thrift.TTableDescriptor;
import org.apache.impala.util.ListMap;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.junit.Test;

import java.io.File;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Metadata-only coverage for NATIVE_HDFS file descriptors. Does not select an
 * HDFS scan node; {@link PaimonScanPlanner} still fails closed.
 */
public class PaimonFileMetadataTest {
  @Test
  public void testMixedFormatIdentityAndNullDv() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      RawFile parquet = raw(base + "/bucket-0/a.parquet", "parquet", 11L, 100L);
      RawFile orc = raw(base + "/bucket-0/b.orc", "orc", 22L, 200L);
      RawFile avro = raw(base + "/bucket-0/c.avro", "avro", 33L, 300L);
      DeletionFile dv = new DeletionFile(base + "/bucket-0/a.dv", 4L, 32L, 2L);
      // Null slot between two files must stay null, not stop the list.
      List<DeletionFile> dels = Arrays.asList(dv, null, null);
      PaimonFileMetadataLoader loader = new PaimonFileMetadataLoader(table);
      List<PaimonFileDescriptor> files = loader.loadSplit(emptySplit(),
          Arrays.asList(parquet, orc, avro), dels, new ListMap<>());

      assertEquals(3, files.size());
      assertFormat(files.get(0), HdfsFileFormat.PARQUET,
          FbPaimonDataFileFormat.PARQUET, 11L, 100L);
      assertFormat(files.get(1), HdfsFileFormat.ORC,
          FbPaimonDataFileFormat.ORC, 22L, 200L);
      assertFormat(files.get(2), HdfsFileFormat.AVRO,
          FbPaimonDataFileFormat.AVRO, 33L, 300L);

      FbPaimonSplitMetadata parquetMeta = paimonMeta(files.get(0));
      assertNotNull(parquetMeta.deletionVector());
      assertEquals(base + "/bucket-0/a.dv", parquetMeta.deletionVector().path());
      assertEquals(4L, parquetMeta.deletionVector().offset());
      assertEquals(32L, parquetMeta.deletionVector().length());
      assertEquals(2L, parquetMeta.deletionVector().cardinality());
      assertDvPath(files.get(0), base + "/bucket-0/a.dv");
      assertNull(paimonMeta(files.get(1)).deletionVector());
      assertNull(files.get(1).deletionVector());
      assertNull(paimonMeta(files.get(2)).deletionVector());

      Map<HdfsFileFormat, List<PaimonFileDescriptor>> grouped =
          PaimonFileMetadataLoader.groupByActualFormat(files);
      assertEquals(1, grouped.get(HdfsFileFormat.PARQUET).size());
      assertEquals(1, grouped.get(HdfsFileFormat.ORC).size());
      assertEquals(1, grouped.get(HdfsFileFormat.AVRO).size());
      // Last file is Avro. The shell must not adopt that format for every file.
      FePaimonTable fe = mock(FePaimonTable.class);
      when(fe.getPaimonApiTable()).thenReturn(table);
      PaimonFsTableAdapter adapter = new PaimonFsTableAdapter(fe,
          EnumSet.of(HdfsFileFormat.PARQUET, HdfsFileFormat.ORC,
              HdfsFileFormat.AVRO));
      assertEquals(HdfsFileFormat.PARQUET,
          adapter.getSyntheticPartition().getFileFormat());
      assertEquals(EnumSet.of(HdfsFileFormat.PARQUET, HdfsFileFormat.ORC,
          HdfsFileFormat.AVRO), adapter.getFileFormats());
      assertEquals("bucket-0/a.parquet",
          files.get(0).fileDescriptor().getRelativePath());
    }
  }

  @Test
  public void testCanonicalPaths() throws Exception {
    String straight = "file:/tmp/paimon-c05/t/bucket-0/f.parquet";
    String dotted = "file:/tmp/paimon-c05/t/./bucket-0/f.parquet";
    String parent = "file:/tmp/paimon-c05/t/bucket-0/../bucket-0/f.parquet";
    assertEquals(PaimonFileMetadataLoader.canonicalPath(straight),
        PaimonFileMetadataLoader.canonicalPath(dotted));
    assertEquals(PaimonFileMetadataLoader.canonicalPath(straight),
        PaimonFileMetadataLoader.canonicalPath(parent));

    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      RawFile dottedFile = raw(base + "/./bucket-0/f.parquet", "parquet", 1L, 8L);
      PaimonFileDescriptor fd = new PaimonFileMetadataLoader(table).loadSplit(
          emptySplit(), Collections.singletonList(dottedFile), null,
          new ListMap<>()).get(0);
      assertEquals(base + "/bucket-0/f.parquet", fd.canonicalPath());
      assertEquals("bucket-0/f.parquet", fd.fileDescriptor().getRelativePath());

      RawFile external = raw("file:/outside/paimon-c05/f.orc", "orc", 2L, 9L);
      PaimonFileDescriptor ext = new PaimonFileMetadataLoader(table).loadSplit(
          emptySplit(), Collections.singletonList(external), null,
          new ListMap<>()).get(0);
      String extCanon = PaimonFileMetadataLoader.canonicalPath(external.path());
      assertEquals(extCanon, ext.canonicalPath());
      assertEquals(extCanon, ext.fileDescriptor().getAbsolutePath());
      assertEquals(ext.fileDescriptor().getAbsolutePath(),
          ext.fileDescriptor().getRelativePath());
    }
  }

  @Test
  public void testPartitionValues() throws Exception {
    try (Env env = Env.open()) {
      Schema schema = Schema.newBuilder()
          .column("id", DataTypes.INT())
          .column("dt", DataTypes.STRING())
          .column("amt", DataTypes.DECIMAL(10, 2))
          .column("d", DataTypes.DATE())
          .column("ts", DataTypes.TIMESTAMP(3))
          .column("note", DataTypes.STRING())
          .column("extra", DataTypes.STRING())
          .partitionKeys("dt", "amt", "d", "ts", "note", "extra")
          .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
          .build();
      DataTable table = env.create(schema, "part");
      int dateDays = (int) LocalDate.of(2024, 1, 2).toEpochDay();
      long millis = 1_700_000_000_000L;
      BinaryRow row = new BinaryRow(6);
      BinaryRowWriter writer = new BinaryRowWriter(row);
      writer.reset();
      writer.writeString(0, BinaryString.fromString("2024-01-02"));
      writer.writeDecimal(1, Decimal.fromBigDecimal(new BigDecimal("12.50"), 10, 2),
          10);
      writer.writeInt(2, dateDays);
      writer.writeTimestamp(3, Timestamp.fromEpochMillis(millis), 3);
      writer.writeString(4, BinaryString.fromString("a/b café 東京"));
      writer.setNullAt(5);
      writer.complete();

      Options options = Options.fromMap(table.options());
      List<String> partKeys = table.partitionKeys();
      InternalRowPartitionComputer computer = new InternalRowPartitionComputer(
          options.get(CoreOptions.PARTITION_DEFAULT_NAME),
          table.rowType().project(partKeys),
          partKeys.toArray(new String[0]),
          options.get(CoreOptions.PARTITION_GENERATE_LEGACY_NAME));
      LinkedHashMap<String, String> expected = computer.generatePartValues(row);

      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      RawFile raw = raw(base + "/dt=2024-01-02/f.parquet", "parquet", 4L, 16L);
      DataSplit split = DataSplit.builder()
          .withSnapshot(1L)
          .withPartition(row)
          .withBucket(0)
          .withBucketPath("bucket-0")
          .withDataFiles(Collections.emptyList())
          .build();
      PaimonFileDescriptor fd = new PaimonFileMetadataLoader(table).loadSplit(
          split, Collections.singletonList(raw), Collections.singletonList(null),
          new ListMap<>()).get(0);
      FbPaimonSplitMetadata meta = paimonMeta(fd);
      assertEquals(partKeys.size(), meta.partitionValuesLength());
      assertNull(meta.deletionVector());
      String defaultName = options.get(CoreOptions.PARTITION_DEFAULT_NAME);
      for (int i = 0; i < partKeys.size(); ++i) {
        String key = partKeys.get(i);
        FbPaimonPartitionValue value = meta.partitionValues(i);
        assertEquals(table.rowType().getField(key).id(), value.fieldId());
        String lit = expected.get(key);
        boolean isNull = lit == null || lit.equals(defaultName);
        assertEquals(isNull, value.isNull());
        if (!isNull) assertEquals(lit, utf8(value));
      }
      assertTrue(meta.partitionValues(5).isNull());
      assertFalse(meta.partitionValues(4).isNull());
      String note = utf8(meta.partitionValues(4));
      assertTrue(note.contains("東京") || note.contains("%"));
      assertTrue(utf8(meta.partitionValues(1)).contains("12.5"));
    }
  }

  @Test
  public void testUnsupportedFsFallback() throws Exception {
    Path probe = new Path("file:/tmp/paimon-c05-missing/f.parquet");
    FileSystem fs = probe.getFileSystem(FileSystemUtil.getConfiguration());
    assertFalse("file scheme should use the no-blocks fallback",
        FileSystemUtil.supportsStorageIds(fs));
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_ORC), "t");
      RawFile raw = raw("file:/tmp/paimon-c05-missing/f.parquet", "orc", 7L, 64L);
      PaimonFileDescriptor fd = new PaimonFileMetadataLoader(table).loadSplit(
          emptySplit(), Collections.singletonList(raw), null, new ListMap<>()).get(0);
      assertEquals(0, fd.fileDescriptor().getNumFileBlocks());
      assertEquals(64L, fd.fileDescriptor().getFileLength());
      assertTrue(fd.fileDescriptor().getModificationTime() > 0);
      assertEquals(HdfsFileFormat.ORC, fd.fileFormat());
    }
  }

  @Test
  public void testBlockLocations() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), "t");
      String base = PaimonFileMetadataLoader.canonicalPath(table.location().toString());
      RawFile raw = raw(base + "/bucket-0/f.parquet", "parquet", 1L, 128L);
      ListMap<TNetworkAddress> hosts = new ListMap<>();
      PaimonFileDescriptor fd = new PaimonFileMetadataLoader(table, fixedBlocks())
          .loadSplit(emptySplit(), Collections.singletonList(raw), null, hosts).get(0);
      assertEquals(1, fd.fileDescriptor().getNumFileBlocks());
      assertEquals(5L, fd.fileDescriptor().getModificationTime());
      boolean found = false;
      for (TNetworkAddress addr : hosts.getList()) {
        if ("127.0.0.1".equals(addr.getHostname()) && addr.getPort() == 50010) {
          found = true;
        }
      }
      assertTrue(found);
    }
  }

  @Test
  public void testSyntheticDescriptorDoesNotChangeExecutionRoute() throws Exception {
    try (Env env = Env.open()) {
      DataTable orc = env.create(appendSchema(CoreOptions.FILE_FORMAT_ORC), "orc_t");
      DataTable avro = env.create(appendSchema(CoreOptions.FILE_FORMAT_AVRO), "avro_t");
      FePaimonTable feOrc = mock(FePaimonTable.class);
      when(feOrc.getPaimonApiTable()).thenReturn(orc);
      when(feOrc.getColumnNames()).thenReturn(Collections.singletonList("id"));
      FePaimonTable feAvro = mock(FePaimonTable.class);
      when(feAvro.getPaimonApiTable()).thenReturn(avro);
      when(feAvro.getColumnNames()).thenReturn(Collections.singletonList("id"));

      assertEquals(3, PaimonUtil.nativeHdfsClusteringCols(feOrc, 3));
      TTableDescriptor desc = new TTableDescriptor();
      PaimonUtil.setSyntheticHdfsTableIfEnabled(feOrc, desc);
      assertFalse(desc.isSetHdfsTable());

      PaimonNativeHdfsDescriptor.enable(feOrc);
      assertTrue(PaimonNativeHdfsDescriptor.isEnabled(feOrc));
      assertEquals(0, PaimonUtil.nativeHdfsClusteringCols(feOrc, 3));
      PaimonUtil.setSyntheticHdfsTableIfEnabled(feOrc, desc);
      assertTrue(desc.isSetHdfsTable());
      assertEquals(THdfsFileFormat.ORC, shellFormat(desc.getHdfsTable()));

      THdfsTable avroShell = PaimonUtil.createSyntheticTHdfsTable(feAvro);
      assertEquals(THdfsFileFormat.AVRO, shellFormat(avroShell));

      AtomicBoolean seen = new AtomicBoolean(true);
      Thread other = new Thread(
          () -> seen.set(PaimonNativeHdfsDescriptor.isEnabled(feOrc)));
      other.start();
      other.join();
      assertFalse(seen.get());

      PaimonFsTableAdapter orcOnly =
          new PaimonFsTableAdapter(feOrc, EnumSet.of(HdfsFileFormat.ORC));
      assertEquals(HdfsFileFormat.ORC, orcOnly.getSyntheticPartition().getFileFormat());
    } finally {
      PaimonNativeHdfsDescriptor.clear();
    }
    assertEquals("not implemented", PaimonScanPlanner.NATIVE_HDFS_NOT_IMPLEMENTED);
  }

  private static void assertFormat(PaimonFileDescriptor fd, HdfsFileFormat hdfs,
      byte fbFormat, long schemaId, long rowCount) {
    assertEquals(hdfs, fd.fileFormat());
    assertEquals(schemaId, fd.schemaId());
    assertEquals(rowCount, fd.rowCount());
    FbPaimonSplitMetadata meta = paimonMeta(fd);
    assertEquals(fbFormat, meta.fileFormat());
    assertEquals(schemaId, meta.schemaId());
    assertEquals(rowCount, meta.rowCount());
  }

  private static void assertDvPath(PaimonFileDescriptor fd, String path) {
    ByteBuffer encoded = fd.deletionVector();
    assertNotNull(encoded);
    FbPaimonDeletionVector dv =
        FbPaimonDeletionVector.getRootAsFbPaimonDeletionVector(encoded);
    assertEquals(path, dv.path());
  }

  private static FbPaimonSplitMetadata paimonMeta(PaimonFileDescriptor fd) {
    FbSplitFileMetadata split = FbSplitFileMetadata.getRootAsFbSplitFileMetadata(
        fd.splitFileMetadata());
    assertNotNull(split.paimonMetadata());
    assertNull(split.icebergMetadata());
    return split.paimonMetadata();
  }

  private static String utf8(FbPaimonPartitionValue value) {
    byte[] bytes = new byte[value.valueLength()];
    for (int i = 0; i < bytes.length; ++i) bytes[i] = (byte) value.value(i);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static THdfsFileFormat shellFormat(THdfsTable table) {
    return table.getPartitions().get(0L).getHdfs_storage_descriptor().getFileFormat();
  }

  private static RawFile raw(String path, String format, long schemaId, long rows) {
    return new RawFile(path, rows, 0L, rows, format, schemaId, rows);
  }

  private static DataSplit emptySplit() {
    return DataSplit.builder()
        .withSnapshot(1L)
        .withPartition(BinaryRow.EMPTY_ROW)
        .withBucket(0)
        .withBucketPath("bucket-0")
        .withDataFiles(Collections.emptyList())
        .build();
  }

  private static Schema appendSchema(String format) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .build();
  }

  private static PaimonFileMetadataLoader.BlockLocationSource fixedBlocks() {
    return new PaimonFileMetadataLoader.BlockLocationSource() {
      @Override
      public FileSystem fileSystem(Path path) throws java.io.IOException {
        return path.getFileSystem(FileSystemUtil.getConfiguration());
      }

      @Override
      public boolean supportsBlockLocations(FileSystem fs) { return true; }

      @Override
      public FileStatus fileStatus(FileSystem fs, Path path) {
        return new FileStatus(128L, false, 1, 128L * 1024L * 1024L, 5L, path);
      }

      @Override
      public BlockLocation[] blockLocations(FileSystem fs, FileStatus status)
          throws java.io.IOException {
        BlockLocation loc = new BlockLocation();
        loc.setOffset(0);
        loc.setLength(status.getLen());
        loc.setNames(new String[] {"127.0.0.1:50010"});
        loc.setHosts(new String[] {"localhost"});
        loc.setStorageIds(new String[] {"disk-a"});
        loc.setCachedHosts(new String[0]);
        return new BlockLocation[] {loc};
      }
    };
  }

  private static final class Env implements AutoCloseable {
    final File warehouse;
    final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-file-meta-").toFile();
      Options options = new Options();
      // Absolute paths are qualified against fs.defaultFS (often HDFS). A file
      // URI keeps this test off the cluster; the file scheme has no block map.
      options.set(CatalogOptions.WAREHOUSE, warehouse.toURI().toString());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase("db", true);
      return new Env(warehouse, catalog);
    }

    DataTable create(Schema schema, String name) throws Exception {
      Identifier id = Identifier.create("db", name);
      catalog.createTable(id, schema, false);
      return (DataTable) catalog.getTable(id);
    }

    @Override
    public void close() throws Exception {
      catalog.close();
      deleteRecursively(warehouse);
    }
  }

  private static void deleteRecursively(File file) {
    File[] children = file.listFiles();
    if (children != null) {
      for (File child : children) deleteRecursively(child);
    }
    file.delete();
  }
}
