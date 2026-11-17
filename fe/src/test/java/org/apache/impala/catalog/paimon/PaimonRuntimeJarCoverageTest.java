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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.apache.impala.common.JniUtil;
import org.apache.impala.util.paimon.PaimonArrowFieldTypeFactory;
import org.apache.impala.util.paimon.PaimonArrowFieldWriterFactory;
import org.apache.impala.util.paimon.PaimonArrowFormatWriter;
import org.apache.impala.util.paimon.PaimonArrowUtils;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.arrow.ArrowFieldTypeConversion;
import org.apache.paimon.arrow.vector.ArrowCStruct;
import org.apache.paimon.arrow.writer.ArrowFieldWriterFactoryVisitor;
import org.apache.paimon.catalog.AbstractCatalog;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogUtils;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.PropertyChange;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Instant;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.query.LocalTableQuery;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;
import org.apache.paimon.view.ViewImpl;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Coverage for the trimmed {@code impala-paimon-runtime} shaded jar.
 *
 * <p>Exercises every supported file format Impala reads (parquet/orc/avro),
 * Impala-reachable catalog/scan paths, and every top-level method on Paimon's
 * {@link Table} and {@link Catalog} interfaces so a shade-filter regression
 * fails in {@code mvn test} instead of at cluster runtime.
 */
public class PaimonRuntimeJarCoverageTest {
  private static final String[] FILE_FORMATS =
      new String[] {CoreOptions.FILE_FORMAT_PARQUET, CoreOptions.FILE_FORMAT_ORC,
          CoreOptions.FILE_FORMAT_AVRO};

  @Rule
  public TemporaryFolder tmpDir_ = new TemporaryFolder();

  @Before
  public void setUp() {
    // Match production JNI: Paimon SPI/format loading uses the context loader.
    JniUtil.setContextClassLoaderForThisThread(
        PaimonRuntimeJarCoverageTest.class.getClassLoader());
  }

  @Test
  public void testAllSupportedFileFormatsRoundTrip() throws Exception {
    for (String format : FILE_FORMATS) {
      try {
        roundTripFormat(format);
      } catch (Throwable t) {
        throw new AssertionError("Paimon format coverage failed for file.format="
            + format + ": " + t.getMessage(), t);
      }
    }
  }

  @Test
  public void testPartitionedPredicatePkDvAndDrop() throws Exception {
    String warehouse = new File(tmpDir_.getRoot(), "extra_ops").toURI().toString();
    coverPartitionedAndPredicate(warehouse);
    coverPrimaryKeyWithDeletionVector(warehouse);
    coverFileIoDrop(warehouse);
  }

  @Test
  public void testTableTopLevelApis() throws Exception {
    String location = new File(tmpDir_.getRoot(), "table_apis").toURI().toString();
    createAppendOnlyTable(
        location, CoreOptions.FILE_FORMAT_PARQUET, /*partitioned=*/false);
    FileStoreTable seed = openTable(location);
    writeRows(seed, Arrays.asList(row(1, "alice", "10.50")));
    writeRows(seed, Arrays.asList(row(2, "bob", "20.00")));
    final FileStoreTable table = openTable(location);

    assertNoMissingClass("table metadata", () -> {
      assertNotNull(table.name());
      assertNotNull(table.fullName());
      assertNotNull(table.uuid());
      assertNotNull(table.rowType());
      assertNotNull(table.partitionKeys());
      assertNotNull(table.primaryKeys());
      assertNotNull(table.options());
      table.comment();
      table.statistics();
      assertNotNull(table.fileIO());
    });

    assertNoMissingClass("table copy and snapshots", () -> {
      Table copied = table.copy(Collections.emptyMap());
      assertNotNull(copied);
      Optional<Snapshot> latest = table.latestSnapshot();
      assertTrue(latest.isPresent());
      Snapshot snap = table.snapshot(latest.get().id());
      assertEquals(latest.get().id(), snap.id());
      // Touch reader factories; empty path reads are fine.
      table.manifestListReader();
      table.manifestFileReader();
      table.indexManifestFileReader();
    });

    assertNoMissingClass("table tags", () -> {
      Optional<Snapshot> latest = table.latestSnapshot();
      assertTrue(latest.isPresent());
      long snapId = latest.get().id();
      table.createTag("tag_a", snapId);
      table.createTag("tag_b", snapId, Duration.ofDays(1));
      table.createTag("tag_c");
      table.createTag("tag_d", Duration.ofDays(1));
      table.renameTag("tag_a", "tag_a_renamed");
      table.replaceTag("tag_b", snapId, Duration.ofDays(2));
      table.rollbackTo("tag_a_renamed");
      table.deleteTag("tag_c");
      table.deleteTags("tag_d,tag_b");
      table.deleteTag("tag_a_renamed");
    });

    // Re-open after rollback/tag churn and write again for branch/expire paths.
    FileStoreTable afterTags = openTable(location);
    writeRows(afterTags, Arrays.asList(row(3, "carol", "30.25")));
    final FileStoreTable branched = openTable(location);

    assertNoMissingClass("table branches", () -> {
      branched.createBranch("branch_a");
      branched.createBranch("branch_b", true);
      Optional<Snapshot> latest = branched.latestSnapshot();
      if (latest.isPresent()) {
        try {
          branched.createBranch("branch_from_tag", "main");
        } catch (Exception ignored) {
          // Tag/branch name variants differ by version; entry point still loads.
        }
      }
      branched.renameBranch("branch_a", "branch_a2");
      try {
        branched.fastForward("branch_a2");
      } catch (Exception ignored) {
      }
      FileStoreTable onBranch = branched.switchToBranch("branch_a2");
      assertNotNull(onBranch);
      branched.deleteBranch("branch_b");
      branched.deleteBranches("branch_a2");
    });

    final FileStoreTable forExpire = openTable(location);
    assertNoMissingClass("table rollback and expire", () -> {
      Optional<Snapshot> latest = forExpire.latestSnapshot();
      assertTrue(latest.isPresent());
      long id = latest.get().id();
      if (id > Snapshot.FIRST_SNAPSHOT_ID) {
        forExpire.rollbackTo(id - 1);
      }
      try {
        forExpire.rollbackSchema(0);
      } catch (Exception ignored) {
      }
      ExpireConfig config = ExpireConfig.builder()
          .snapshotRetainMax(10)
          .snapshotRetainMin(1)
          .snapshotTimeRetain(Duration.ofDays(30))
          .build();
      forExpire.newExpireSnapshots().config(config).expire();
      forExpire.newExpireChangelog().config(config).expire();
    });

    final FileStoreTable forBuilders = openTable(location);
    assertNoMissingClass("table builders", () -> {
      StreamWriteBuilder streamBuilder =
          forBuilders.newStreamWriteBuilder().withCommitUser("coverage");
      try (StreamTableWrite write = streamBuilder.newWrite();
           StreamTableCommit commit = streamBuilder.newCommit()) {
        write.write(row(100, "stream", "1.00"));
        List<CommitMessage> msgs = write.prepareCommit(true, 1L);
        commit.commit(1L, msgs);
      }
      assertNotNull(forBuilders.newReadBuilder());
      assertNotNull(forBuilders.newBatchWriteBuilder());
      try {
        assertNotNull(forBuilders.newVectorSearchBuilder());
      } catch (Exception ignored) {
      }
      try {
        assertNotNull(forBuilders.newFullTextSearchBuilder());
      } catch (Exception ignored) {
      }
    });

    final FileStoreTable forExtras = openTable(location);
    assertNoMissingClass("filestore extras", () -> {
      assertNotNull(forExtras.copyWithLatestSchema());
      assertNotNull(forExtras.newSnapshotReader());
      assertNotNull(forExtras.coreOptions());
      assertNotNull(forExtras.snapshotManager());
      assertNotNull(forExtras.changelogManager());
      assertNotNull(forExtras.consumerManager());
      assertNotNull(forExtras.schemaManager());
      assertNotNull(forExtras.tagManager());
      assertNotNull(forExtras.branchManager());
      assertNotNull(forExtras.location());
      assertNotNull(forExtras.newTagAutoManager());
      try (LocalTableQuery query = forExtras.newLocalTableQuery()) {
        assertNotNull(query);
      } catch (UnsupportedOperationException ignored) {
        // Append-only tables do not support local table query.
      }
      forExtras.purgeFiles();
    });
  }

  @Test
  public void testCatalogTopLevelApis() throws Exception {
    String warehouse =
        new File(tmpDir_.getRoot(), "catalog_apis").toURI().toString();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse);
    CatalogContext context = CatalogContext.create(options);

    try (Catalog catalog = CatalogFactory.createCatalog(context)) {
      assertNoMissingClass("catalog databases", () -> {
        catalog.createDatabase("db1", true);
        catalog.createDatabase(
            "db2", true, Collections.singletonMap("k", "v"));
        assertFalse(catalog.listDatabases().isEmpty());
        catalog.listDatabasesPaged(10, null, null);
        assertNotNull(catalog.getDatabase("db1"));
        try {
          catalog.alterDatabase("db1",
              Collections.singletonList(
                  PropertyChange.setProperty("owner", "t")),
              false);
        } catch (Exception ignored) {
          // FileSystemCatalog does not support alter database.
        }
        catalog.supportsListObjectsPaged();
        catalog.supportsListByPattern();
        catalog.supportsListTableByType();
        catalog.supportsVersionManagement();
        catalog.supportsPartitionModification();
      });

      Identifier id = Identifier.create("db1", "t1");
      Identifier idPart = Identifier.create("db1", "t_part");
      Identifier idRenamed = Identifier.create("db1", "t1_renamed");
      Path expectedLoc = AbstractCatalog.newTableLocation(warehouse, id);
      assertNotNull(expectedLoc);

      Schema plain = Schema.newBuilder()
          .column("id", DataTypes.INT())
          .column("name", DataTypes.STRING())
          .column("amount", DataTypes.DECIMAL(10, 2))
          .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
          .option(CoreOptions.BUCKET.key(), "-1")
          .build();
      Schema partitioned = Schema.newBuilder()
          .column("id", DataTypes.INT())
          .column("name", DataTypes.STRING())
          .column("amount", DataTypes.DECIMAL(10, 2))
          .column("dt", DataTypes.STRING())
          .partitionKeys("dt")
          .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
          .option(CoreOptions.BUCKET.key(), "-1")
          .build();

      assertNoMissingClass("catalog create tables", () -> {
        catalog.createTable(id, plain, false);
        catalog.createTable(idPart, partitioned, false);
      });

      Table table = catalog.getTable(id);
      writeRows(table, Arrays.asList(row(1, "alice", "1.00")));
      Table partTable = catalog.getTable(idPart);
      writeRows(partTable, Arrays.asList(
          partitionedRow(1, "alice", "1.00", "2024-01-01"),
          partitionedRow(2, "bob", "2.00", "2024-01-02")));

      assertNoMissingClass("catalog list and get", () -> {
        assertNotNull(catalog.getTable(id));
        try {
          catalog.getTableById(catalog.getTable(id).uuid());
        } catch (Exception ignored) {
        }
        assertTrue(catalog.listTables("db1").contains("t1"));
        catalog.listTablesPaged("db1", 10, null, null, null);
        catalog.listTableDetailsPaged("db1", 10, null, null, null);
        catalog.listTableDetails("db1");
        catalog.listTablesPagedGlobally(null, null, 10, null);
      });

      assertNoMissingClass("catalog alter rename replace", () -> {
        catalog.alterTable(id,
            Collections.singletonList(
                SchemaChange.addColumn("extra", DataTypes.STRING())),
            false);
        catalog.alterTable(
            id, SchemaChange.updateComment("coverage"), false);
        catalog.invalidateTable(id);
        catalog.renameTable(id, idRenamed, false);
      });

      Identifier active = idRenamed;
      assertNoMissingClass("catalog partitions", () -> {
        catalog.listPartitions(idPart);
        catalog.listPartitionsPaged(idPart, 10, null, null);
        Map<String, String> spec = new HashMap<>();
        spec.put("dt", "2024-01-01");
        catalog.listPartitionsByNames(
            idPart, Collections.singletonList(spec));
        try {
          catalog.markDonePartitions(
              idPart, Collections.singletonList(spec));
        } catch (Exception ignored) {
        }
        if (catalog.supportsPartitionModification()) {
          try {
            catalog.createPartitions(
                idPart, Collections.singletonList(
                    Collections.singletonMap("dt", "2099-01-01")));
          } catch (Exception ignored) {
          }
        }
      });

      assertNoMissingClass("catalog snapshots schemas rollback", () -> {
        catalog.loadSnapshot(active);
        try {
          catalog.loadSnapshot(active, "1");
        } catch (Exception ignored) {
        }
        catalog.listSnapshotsPaged(active, 10, null);
        try {
          catalog.rollbackTo(active, Instant.snapshot(1L));
        } catch (Exception ignored) {
        }
        try {
          catalog.rollbackTo(active, Instant.snapshot(1L), null);
        } catch (Exception ignored) {
        }
        try {
          catalog.rollbackSchema(active, 0);
        } catch (Exception ignored) {
        }
        try {
          catalog.commitSnapshot(active, null, null, null, null);
        } catch (Exception ignored) {
        }
      });

      assertNoMissingClass("catalog tags and branches", () -> {
        Table t = catalog.getTable(active);
        Optional<Snapshot> latest = t.latestSnapshot();
        Long snapId = latest.map(Snapshot::id).orElse(null);
        try {
          catalog.createTag(active, "ctag", snapId, null, false);
        } catch (Exception ignored) {
        }
        try {
          catalog.getTag(active, "ctag");
        } catch (Exception ignored) {
        }
        catalog.listTagsPaged(active, 10, null, null);
        try {
          catalog.createBranch(active, "cbranch", null);
        } catch (Exception ignored) {
        }
        try {
          catalog.createBranch(active, "cbranch2", null, true);
        } catch (Exception ignored) {
        }
        try {
          catalog.listBranches(active);
        } catch (Exception ignored) {
        }
        try {
          catalog.renameBranch(active, "cbranch", "cbranch_r");
        } catch (Exception ignored) {
        }
        try {
          catalog.fastForward(active, "cbranch_r");
        } catch (Exception ignored) {
        }
        try {
          catalog.dropBranch(active, "cbranch_r");
        } catch (Exception ignored) {
        }
        try {
          catalog.dropBranch(active, "cbranch2");
        } catch (Exception ignored) {
        }
        try {
          catalog.deleteTag(active, "ctag");
        } catch (Exception ignored) {
        }
      });

      assertNoMissingClass("catalog views", () -> {
        Identifier viewId = Identifier.create("db1", "v1");
        View view = new ViewImpl(viewId,
            Collections.singletonList(
                new DataField(0, "id", DataTypes.INT())),
            "SELECT 1", Collections.emptyMap(), "c", Collections.emptyMap());
        try {
          catalog.createView(viewId, view, true);
          catalog.getView(viewId);
          catalog.listViews("db1");
          catalog.listViewsPaged("db1", 10, null, null);
          catalog.listViewDetailsPaged("db1", 10, null, null);
          catalog.listViewsPagedGlobally(null, null, 10, null);
          catalog.renameView(
              viewId, Identifier.create("db1", "v2"), true);
          catalog.alterView(Identifier.create("db1", "v2"),
              Collections.singletonList(ViewChange.updateComment("x")), true);
          catalog.dropView(Identifier.create("db1", "v2"), true);
        } catch (Exception ignored) {
          // FileSystemCatalog often rejects views; entry points still load.
        }
      });

      assertNoMissingClass("catalog consumers repair register", () -> {
        try {
          catalog.listConsumersPaged(active, 10, null);
        } catch (Exception ignored) {
        }
        try {
          catalog.resetConsumer(active, "c1", 1L);
        } catch (Exception ignored) {
        }
        catalog.repairCatalog();
        catalog.repairDatabase("db1");
        try {
          catalog.repairTable(active);
        } catch (Exception ignored) {
        }
        try {
          Identifier reg = Identifier.create("db1", "registered");
          Table existing = catalog.getTable(active);
          String path = existing.options().get(CoreOptions.PATH.key());
          if (path == null) {
            path = ((FileStoreTable) existing).location().toString();
          }
          catalog.registerTable(reg, path);
        } catch (Exception ignored) {
        }
      });

      assertNoMissingClass("catalog drop", () -> {
        catalog.dropTable(active, true);
        catalog.dropTable(idPart, true);
        catalog.dropDatabase("db2", true, true);
        try {
          catalog.dropDatabase("db1", true, true);
        } catch (Exception ignored) {
        }
      });
    }

    // Fold HadoopCatalog path coverage into this test (warehouse URI options).
    Options hadoopOpts = new Options();
    hadoopOpts.set(CatalogOptions.WAREHOUSE, warehouse);
    hadoopOpts.set("metastore", "filesystem");
    try (Catalog hadoopCatalog =
             CatalogFactory.createCatalog(CatalogContext.create(hadoopOpts))) {
      assertNoMissingClass("hadoop filesystem catalog", () -> {
        hadoopCatalog.createDatabase("hdb", true);
        Identifier hid = Identifier.create("hdb", "ht1");
        hadoopCatalog.createTable(hid, Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option(CoreOptions.FILE_FORMAT.key(),
                CoreOptions.FILE_FORMAT_PARQUET)
            .option(CoreOptions.BUCKET.key(), "-1")
            .build(), false);
        assertNotNull(hadoopCatalog.getTable(hid));
        writeRows(hadoopCatalog.getTable(hid),
            Arrays.asList(row(1, "h", "1.00")));
        assertEquals(1, scanAll(
            (FileStoreTable) hadoopCatalog.getTable(hid), Optional.empty())
            .size());
        hadoopCatalog.dropTable(hid, true);
        hadoopCatalog.dropDatabase("hdb", true, true);
      });
    }
  }

  private void roundTripFormat(String fileFormat) throws Exception {
    String location = new File(tmpDir_.getRoot(), "fmt_" + fileFormat)
        .toURI().toString();
    createAppendOnlyTable(location, fileFormat, /*partitioned=*/false);
    FileStoreTable table = openTable(location);
    writeRows(table, Arrays.asList(
        row(1, "alice", "10.50"),
        row(2, "bob", "20.00"),
        row(3, "carol", "30.25")));

    FileStoreTable reloaded = PaimonUtil.createFileStoreTable(location);
    assertEquals(fileFormat,
        reloaded.options().get(CoreOptions.FILE_FORMAT.key()));

    List<InternalRow> rows = scanAll(reloaded, /*filter=*/Optional.empty());
    assertEquals("row count for " + fileFormat, 3, rows.size());
    rows.sort((a, b) -> Integer.compare(a.getInt(0), b.getInt(0)));
    assertEquals(1, rows.get(0).getInt(0));
    assertEquals("alice", rows.get(0).getString(1).toString());
    assertEquals(0, rows.get(0).getDecimal(2, 10, 2).toBigDecimal()
        .compareTo(new BigDecimal("10.50")));
    assertEquals(2, rows.get(1).getInt(0));
    assertEquals(3, rows.get(2).getInt(0));

    // FE surefire lacks --add-opens for java.nio; Class.forName covers jar.
    assertPaimonArrowClassesLoadable();
    assertHasDataFiles(reloaded, fileFormat);
  }

  private void coverPartitionedAndPredicate(String warehouse) throws Exception {
    String location = warehouse + "/partitioned_tbl";
    createAppendOnlyTable(
        location, CoreOptions.FILE_FORMAT_PARQUET, /*partitioned=*/true);
    FileStoreTable table = openTable(location);
    writeRows(table, Arrays.asList(
        partitionedRow(1, "alice", "10.50", "2024-01-01"),
        partitionedRow(2, "bob", "20.00", "2024-01-02"),
        partitionedRow(3, "carol", "30.25", "2024-01-01")));

    FileStoreTable reloaded = PaimonUtil.createFileStoreTable(location);
    List<Partition> partitions =
        CatalogUtils.listPartitionsFromFileSystem(reloaded);
    assertEquals(2, partitions.size());

    PredicateBuilder builder = new PredicateBuilder(reloaded.rowType());
    Predicate filter = builder.equal(3, BinaryString.fromString("2024-01-01"));
    List<InternalRow> filtered = scanAll(reloaded, Optional.of(filter));
    assertEquals(2, filtered.size());
    for (InternalRow r : filtered) {
      assertEquals("2024-01-01", r.getString(3).toString());
    }
  }

  private void coverPrimaryKeyWithDeletionVector(String warehouse)
      throws Exception {
    String location = warehouse + "/pk_dv_tbl";
    Path path = new Path(location);
    CatalogContext context = catalogContext(location);
    FileIO fileIO = FileIO.get(path, context);
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .column("amount", DataTypes.DECIMAL(10, 2))
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "1")
        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
        .build();
    new FileSystemSchemaManager(fileIO, path).createTable(schema);

    FileStoreTable table = openTable(location);
    writeRows(table, Arrays.asList(
        row(1, "alice", "10.50"),
        row(2, "bob", "20.00"),
        row(3, "carol", "30.25")));
    writeRows(table, Arrays.asList(
        GenericRow.ofKind(RowKind.DELETE, 2, BinaryString.fromString("bob"),
            Decimal.fromBigDecimal(new BigDecimal("20.00"), 10, 2))));

    FileStoreTable reloaded = PaimonUtil.createFileStoreTable(location);
    List<InternalRow> rows = scanAll(reloaded, Optional.empty());
    assertEquals(2, rows.size());
    List<Integer> ids = new ArrayList<>();
    for (InternalRow r : rows) { ids.add(r.getInt(0)); }
    assertTrue(ids.contains(1));
    assertTrue(ids.contains(3));
    assertFalse(ids.contains(2));

    ReadBuilder readBuilder = reloaded.newReadBuilder();
    for (Split split : readBuilder.newScan().plan().splits()) {
      if (split instanceof DataSplit && split.deletionFiles().isPresent()) {
        split.deletionFiles().get();
      }
    }
  }

  private void coverFileIoDrop(String warehouse) throws Exception {
    String location = warehouse + "/drop_tbl";
    createAppendOnlyTable(
        location, CoreOptions.FILE_FORMAT_PARQUET, /*partitioned=*/false);
    Path path = new Path(location);
    CatalogContext context = catalogContext(location);
    FileIO fileIO = FileIO.get(path, context);
    assertTrue(fileIO.exists(path));
    fileIO.deleteDirectoryQuietly(path);
    fileIO.mkdirs(path);
    assertTrue(fileIO.exists(path));
    assertFalse(new FileSystemSchemaManager(fileIO, path).latest().isPresent());
  }

  private void createAppendOnlyTable(
      String location, String fileFormat, boolean partitioned) throws Exception {
    Path path = new Path(location);
    CatalogContext context = catalogContext(location);
    FileIO fileIO = FileIO.get(path, context);
    Schema.Builder builder = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .column("amount", DataTypes.DECIMAL(10, 2))
        .option(CoreOptions.FILE_FORMAT.key(), fileFormat)
        .option(CoreOptions.BUCKET.key(), "-1");
    if (partitioned) {
      builder.column("dt", DataTypes.STRING());
      builder.partitionKeys("dt");
    }
    new FileSystemSchemaManager(fileIO, path).createTable(builder.build());
  }

  private FileStoreTable openTable(String location) throws Exception {
    Path path = new Path(location);
    CatalogContext context = catalogContext(location);
    FileIO fileIO = FileIO.get(path, context);
    return org.apache.paimon.table.FileStoreTableFactory.create(fileIO, path);
  }

  private CatalogContext catalogContext(String location) {
    Options options = new Options();
    options.set(CoreOptions.PATH, location);
    return CatalogContext.create(options);
  }

  private void writeRows(Table table, List<GenericRow> rows) throws Exception {
    File spillDir = tmpDir_.newFolder("paimon-spill-" + System.nanoTime());
    BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
    try (BatchTableWrite write =
             writeBuilder.newWrite().withIOManager(
                 IOManager.create(spillDir.getAbsolutePath()));
         BatchTableCommit commit = writeBuilder.newCommit()) {
      for (GenericRow r : rows) { write.write(r); }
      List<CommitMessage> messages = write.prepareCommit();
      commit.commit(messages);
    }
  }

  private List<InternalRow> scanAll(Table table, Optional<Predicate> filter)
      throws Exception {
    ReadBuilder readBuilder = table.newReadBuilder();
    filter.ifPresent(readBuilder::withFilter);
    List<Split> splits = readBuilder.newScan().plan().splits();
    RowType rowType = table.rowType();
    List<InternalRow> rows = new ArrayList<>();
    try (RecordReader<InternalRow> reader =
             readBuilder.newRead().createReader(splits);
         RecordReaderIterator<InternalRow> iterator =
             new RecordReaderIterator<>(reader)) {
      while (iterator.hasNext()) {
        rows.add(InternalRowUtils.copyInternalRow(iterator.next(), rowType));
      }
    }
    return rows;
  }

  private void assertPaimonArrowClassesLoadable() throws ClassNotFoundException {
    ClassLoader cl = PaimonRuntimeJarCoverageTest.class.getClassLoader();
    Class.forName(PaimonArrowFormatWriter.class.getName(), false, cl);
    Class.forName(PaimonArrowFieldWriterFactory.class.getName(), false, cl);
    Class.forName(PaimonArrowFieldTypeFactory.class.getName(), false, cl);
    Class.forName(PaimonArrowUtils.class.getName(), false, cl);
    Class.forName(ArrowCStruct.class.getName(), false, cl);
    Class.forName(ArrowFieldTypeConversion.class.getName(), false, cl);
    Class.forName(ArrowFieldWriterFactoryVisitor.class.getName(), false, cl);
  }

  private void assertHasDataFiles(FileStoreTable table, String fileFormat)
      throws Exception {
    ReadBuilder readBuilder = table.newReadBuilder();
    List<Split> splits = readBuilder.newScan().plan().splits();
    assertFalse("expected splits for " + fileFormat, splits.isEmpty());
    int rawFiles = 0;
    for (Split split : splits) {
      if (!(split instanceof DataSplit)) continue;
      Optional<List<RawFile>> files = ((DataSplit) split).convertToRawFiles();
      if (files.isPresent()) { rawFiles += files.get().size(); }
    }
    assertTrue("expected data files for " + fileFormat, rawFiles > 0);
  }

  /**
   * Runs {@code action}. Missing classes from the trimmed jar always fail.
   * Operational failures (unsupported Catalog/Table features, bad args/state)
   * are allowed so every entry point can still be invoked for class loading.
   */
  private static void assertNoMissingClass(String label, ThrowingRunnable action)
      throws Exception {
    try {
      action.run();
    } catch (Throwable t) {
      if (isMissingClass(t)) {
        fail("Missing class while exercising " + label + ": " + t);
      }
      if (isAllowedOperationalFailure(t)) { return; }
      if (t instanceof Error) { throw (Error) t; }
      if (t instanceof Exception) { throw (Exception) t; }
      throw new RuntimeException(t);
    }
  }

  private static boolean isMissingClass(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof ClassNotFoundException
          || c instanceof NoClassDefFoundError) {
        return true;
      }
    }
    return false;
  }

  private static boolean isAllowedOperationalFailure(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof UnsupportedOperationException
          || c instanceof IllegalStateException
          || c instanceof IllegalArgumentException
          || c instanceof Catalog.TableAlreadyExistException
          || c instanceof Catalog.TableNotExistException
          || c instanceof Catalog.DatabaseAlreadyExistException
          || c instanceof Catalog.DatabaseNotExistException
          || c instanceof Catalog.DatabaseNotEmptyException
          || c instanceof Catalog.ColumnAlreadyExistException
          || c instanceof Catalog.ColumnNotExistException
          || c instanceof Catalog.ViewAlreadyExistException
          || c instanceof Catalog.ViewNotExistException
          || c instanceof Catalog.ProcessSystemDatabaseException
          || c instanceof Catalog.BranchAlreadyExistException
          || c instanceof Catalog.BranchNotExistException
          || c instanceof Catalog.TagNotExistException) {
        return true;
      }
    }
    return false;
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static GenericRow row(int id, String name, String amount) {
    return GenericRow.of(id, BinaryString.fromString(name),
        Decimal.fromBigDecimal(new BigDecimal(amount), 10, 2));
  }

  private static GenericRow partitionedRow(
      int id, String name, String amount, String dt) {
    return GenericRow.of(id, BinaryString.fromString(name),
        Decimal.fromBigDecimal(new BigDecimal(amount), 10, 2),
        BinaryString.fromString(dt));
  }
}
