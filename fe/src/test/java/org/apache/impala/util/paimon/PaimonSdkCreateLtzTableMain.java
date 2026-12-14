/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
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

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;

import java.util.Optional;

/**
 * Test helper: create an append-only Paimon table with a TIMESTAMP_LTZ(6) column at a path.
 *
 * <p>Impala {@code CREATE TABLE} maps {@code TIMESTAMP} to Paimon {@code TIMESTAMP}
 * without time zone; this main bootstraps the LTZ physical type for INSERT e2e tests.
 *
 * <p>Usage: {@code PaimonSdkCreateLtzTableMain <table-directory-path>}
 * Prints the table path to stdout.
 */
public final class PaimonSdkCreateLtzTableMain {
  private PaimonSdkCreateLtzTableMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1 || args[0].isEmpty()) {
      System.err.println("Usage: PaimonSdkCreateLtzTableMain <table-directory-path>");
      System.exit(2);
    }
    Path path = new Path(args[0]);
    Options options = new Options();
    options.set(CoreOptions.PATH, path.toString());
    options.set(CoreOptions.FILE_FORMAT, CoreOptions.FILE_FORMAT_PARQUET);
    CatalogContext context = CatalogContext.create(options, new Configuration());
    FileIO fileIO;
    try {
      fileIO = FileIO.get(path, context);
    } catch (IOException e) {
      throw new RuntimeException("Failed to open FileIO for " + path, e);
    }
    SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, path);
    Optional<TableSchema> existing = schemaManager.latest();
    if (existing.isPresent()) {
      throw new RuntimeException(
          "Table path is not empty (schema already present): " + path);
    }
    Schema schema = Schema.newBuilder()
                      .column("id", DataTypes.INT())
                      .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                      .build();
    schemaManager.createTable(schema);
    System.out.println(path.toString());
  }
}