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

package org.apache.impala.testutil;

import org.apache.impala.util.paimon.PaimonKeyDynamicWriter;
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
import org.apache.paimon.types.DataTypes;

import java.io.File;

/**
 * One-shot generator for preloaded {@code paimon_key_dynamic_cp} warehouse data. Pass
 * the {@code .../paimon_catalog/warehouse} directory (not the table path). Run from
 * {@code fe} after {@code mvn test-compile} with the FE runtime classpath.
 */
public final class GeneratePaimonKeyDynamicFixture {
  private static final String DB = "functional";

  private GeneratePaimonKeyDynamicFixture() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      System.err.println("Usage: GeneratePaimonKeyDynamicFixture <output_dir>");
      System.exit(1);
    }
    File out = new File(args[0]);
    if (out.exists()) {
      deleteRecursively(out);
    }
    out.mkdirs();

    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("dt")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "-1")
        .option(CoreOptions.WRITE_ONLY.key(), "true")
        .build();

    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, out.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase(DB, true);
    catalog.createTable(Identifier.create(DB, "paimon_key_dynamic_cp"), schema, false);
    FileStoreTable table =
        (FileStoreTable) catalog.getTable(Identifier.create(DB, "paimon_key_dynamic_cp"));

    writeRow(table, row(1, "seed", "p1"));
    catalog.close();
    System.out.println("Wrote KEY_DYNAMIC fixture to " + out.getAbsolutePath());
  }

  private static void writeRow(FileStoreTable table, GenericRow row) throws Exception {
    File temp = java.nio.file.Files.createTempDirectory("paimon-fixture-io-").toFile();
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

  private static GenericRow row(int id, String name, String dt) {
    GenericRow row = new GenericRow(3);
    row.setField(0, id);
    row.setField(1, BinaryString.fromString(name));
    row.setField(2, BinaryString.fromString(dt));
    return row;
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