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

import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataField;

/**
 * Test-only helper that opens a Paimon table path with Impala's bundled Paimon runtime
 * and prints one {@code name:SQL-type} line per column to stdout, so tests can check
 * the schema written by Impala with the Paimon Java SDK.
 *
 * <p>Usage: {@code PaimonSdkSchemaMain <table-path>}
 */
public final class PaimonSdkSchemaMain {
  private PaimonSdkSchemaMain() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1 || args[0].isEmpty()) {
      System.err.println("Usage: PaimonSdkSchemaMain <table-path>");
      System.exit(2);
    }
    Options options = new Options();
    options.set(CoreOptions.PATH, args[0]);
    CatalogContext context = CatalogContext.create(options, new Configuration());
    FileStoreTable table = FileStoreTableFactory.create(context);
    for (DataField field : table.rowType().getFields()) {
      System.out.println(field.name() + ":" + field.type().asSQLString());
    }
  }
}
