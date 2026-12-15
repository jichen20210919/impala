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
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Mirrors Impala JNI writer setup for dynamic partition INSERT OVERWRITE. */
public class PaimonDynamicPartitionOverwriteTest {
  @Test
  public void dynamicOverwriteReplacesOnlyTouchedPartition() throws Exception {
    FileStoreTable base = createPartitionedTable("dyn-ow-a");
    appendRows(base, row(1, "a", "2024-01-01", 1), row(4, "d", "2024-01-02", 1));
    assertEquals(2, rowCount(base));

    Map<String, String> writeOptions = PaimonWriteUtil.getWriteOptions(base,
        PaimonOverwriteSpec.fromFinalizeParams(true, null));
    FileStoreTable writeTable = base.copy(writeOptions);
  File temp = Files.createTempDirectory("dyn-ow-io").toFile();
    IOManager ioManager = IOManager.create(temp.getAbsolutePath());
    try {
      BatchWriteBuilder builder = writeTable.newBatchWriteBuilder();
      // Impala DYNAMIC_PARTITION: do not call builder.withOverwrite(...).
      BatchTableWrite batchWrite = builder.newWrite().withIOManager(ioManager);
      GenericRow replacement = row(20, "x", "2024-01-02", 1);
      batchWrite.write(replacement);
      List<CommitMessage> messages = batchWrite.prepareCommit();
      batchWrite.close();

      FileStoreTable commitTable = base.copy(Collections.singletonMap(
          CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "true"));
      TableCommitImpl commit = commitTable.newCommit("test");
      commit.withOverwrite(Collections.emptyMap());
      commit.commit(messages);
      commit.close();
    } finally {
      ioManager.close();
      deleteRecursively(temp);
    }
    assertEquals(2, rowCount(base));
    List<String> rows = scan(base);
    rows.sort(String::compareTo);
    assertEquals(List.of("1,a,2024-01-01,1", "20,x,2024-01-02,1"), rows);
  }

  private static void appendRows(FileStoreTable table, GenericRow... rows) throws Exception {
    File temp = Files.createTempDirectory("dyn-ow-append").toFile();
    IOManager ioManager = IOManager.create(temp.getAbsolutePath());
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    BatchTableWrite batchWrite = builder.newWrite().withIOManager(ioManager);
    BatchTableCommit commit = builder.newCommit();
    try {
      for (GenericRow row : rows) {
        batchWrite.write(row);
      }
      commit.commit(batchWrite.prepareCommit());
    } finally {
      batchWrite.close();
      commit.close();
      ioManager.close();
      deleteRecursively(temp);
    }
  }

  private static GenericRow row(int id, String name, String dt, int hh) {
    return GenericRow.of(id, BinaryString.fromString(name),
        BinaryString.fromString(dt), hh);
  }

  private static FileStoreTable createPartitionedTable(String warehouseSuffix)
      throws Exception {
    File warehouse = Files.createTempDirectory(warehouseSuffix).toFile();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase("db", true);
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .column("hh", DataTypes.INT())
        .partitionKeys("dt", "hh")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    catalog.createTable(Identifier.create("db", "t"), schema, false);
    return (FileStoreTable) catalog.getTable(Identifier.create("db", "t"));
  }

  private static int rowCount(FileStoreTable table) throws Exception {
    return scan(table).size();
  }

  private static List<String> scan(FileStoreTable table) throws Exception {
    ReadBuilder readBuilder = table.newReadBuilder();
    List<Split> splits = new ArrayList<>();
    readBuilder.newScan().plan().splits().forEach(splits::add);
    TableRead read = readBuilder.newRead();
    List<String> out = new ArrayList<>();
    try (RecordReader<org.apache.paimon.data.InternalRow> reader = read.createReader(splits)) {
      reader.forEachRemaining(r -> out.add(String.format("%d,%s,%s,%d",
          r.getInt(0), r.getString(1), r.getString(2), r.getInt(3))));
    }
    return out;
  }

  private static void deleteRecursively(File file) {
    if (file.isDirectory()) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) {
          deleteRecursively(child);
        }
      }
    }
    file.delete();
  }
}