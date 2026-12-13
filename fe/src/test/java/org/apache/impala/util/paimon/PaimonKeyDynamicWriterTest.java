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

package org.apache.impala.util.paimon;

import static org.junit.Assert.assertEquals;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Smoke test for {@link PaimonKeyDynamicWriter} upsert + cross-partition move. */
public class PaimonKeyDynamicWriterTest {
  private static final String DB = "db";

  @Test
  public void testCrossPartitionUpsertMovesPartition() throws Exception {
    FileStoreTable table = createTable();
    commitRow(table, row(1, "a", "p1"));
    commitRow(table, row(1, "b", "p2"));
    List<String> rows = scan(table);
    assertEquals(Collections.singletonList("1,b,p2"), rows);
  }

  private static void commitRow(FileStoreTable table, GenericRow row) throws Exception {
    File temp = Files.createTempDirectory("paimon-key-dynamic-io-").toFile();
    IOManager ioManager = IOManager.create(temp.getAbsolutePath());
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    BatchTableWrite batchWrite = builder.newWrite().withIOManager(ioManager);
    BatchTableCommit commit = builder.newCommit();
    try (PaimonKeyDynamicWriter writer =
        new PaimonKeyDynamicWriter(table, batchWrite, ioManager)) {
      writer.write(row);
      writer.finishAssigner();
      commit.commit(batchWrite.prepareCommit());
    } finally {
      batchWrite.close();
      commit.close();
      ioManager.close();
      deleteRecursively(temp);
    }
  }

  private static List<String> scan(FileStoreTable table) throws Exception {
    ReadBuilder readBuilder = table.newReadBuilder();
    List<Split> splits = readBuilder.newScan().plan().splits();
    TableRead read = readBuilder.newRead();
    List<String> rows = new ArrayList<>();
    try (RecordReader<InternalRow> reader = read.createReader(splits)) {
      reader.forEachRemaining(
          r -> rows.add(r.getInt(0) + "," + r.getString(1) + "," + r.getString(2)));
    }
    Collections.sort(rows);
    return rows;
  }

  private static GenericRow row(int id, String name, String dt) {
    GenericRow row = new GenericRow(3);
    row.setField(0, id);
    row.setField(1, BinaryString.fromString(name));
    row.setField(2, BinaryString.fromString(dt));
    return row;
  }

  private static FileStoreTable createTable() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("dt")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    File warehouse = Files.createTempDirectory("paimon-key-dynamic-write").toFile();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase(DB, true);
    catalog.createTable(Identifier.create(DB, "t"), schema, false);
    return (FileStoreTable) catalog.getTable(Identifier.create(DB, "t"));
  }

  private static void deleteRecursively(File file) {
    if (file.isDirectory()) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) deleteRecursively(child);
      }
    }
    file.delete();
  }
}