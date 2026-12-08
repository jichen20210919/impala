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

package org.apache.impala.planner.paimon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;

/**
 * C02: shared {@link PaimonScanPlanContext} plans splits once and preserves residual
 * conjunct / filter bookkeeping for later eligibility consumers.
 */
public class PaimonScanPlanContextTest {
  @Test
  public void testPlanOnceIdenticalSplitList() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(), "t");
      PaimonScanPlanContext first = PaimonScanPlanContext.plan(table,
          PaimonJniReadFilter.empty(), Collections.emptyList(), /* topN */ null,
          /* limit */ -1, /* canPushLimit */ false);
      PaimonScanPlanContext second = PaimonScanPlanContext.plan(table,
          PaimonJniReadFilter.empty(), Collections.emptyList(), /* topN */ null,
          /* limit */ -1, /* canPushLimit */ false);
      assertEquals(first.getSplitCount(), second.getSplitCount());
      assertEquals(first.getSplits().size(), first.getPaimonSplits().size());
    }
  }

  @Test
  public void testFromPlannedSplitsPreservesIdentity() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(), "t");
      List<Split> splits = table.newReadBuilder().newScan().plan().splits();
      PaimonJniReadFilter filters = PaimonJniReadFilter.empty();
      PaimonScanPlanContext ctx = PaimonScanPlanContext.fromPlannedSplits(
          splits, filters, Collections.emptyList());
      assertEquals(splits.size(), ctx.getSplitCount());
      assertSame(filters, ctx.getReadFilter());
      assertTrue(ctx.getResidualConjuncts().isEmpty());
      assertFalse(ctx.isLimitPushed());
      assertEquals(-1, ctx.getPushedLimit());
    }
  }

  @Test
  public void testLimitPushRecordsPushedLimit() throws Exception {
    try (Env env = Env.open()) {
      DataTable table = env.create(appendSchema(), "t");
      PaimonScanPlanContext ctx = PaimonScanPlanContext.plan(table,
          PaimonJniReadFilter.empty(), Collections.emptyList(), /* topN */ null,
          /* limit */ 3, /* canPushLimit */ true);
      assertTrue(ctx.isLimitPushed());
      assertEquals(3, ctx.getPushedLimit());
    }
  }

  private static Schema appendSchema() {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
  }

  private static final class Env implements AutoCloseable {
    private final File warehouse;
    private final Catalog catalog;

    private Env(File warehouse, Catalog catalog) {
      this.warehouse = warehouse;
      this.catalog = catalog;
    }

    static Env open() throws Exception {
      File warehouse = Files.createTempDirectory("paimon-plan-ctx").toFile();
      Options options = new Options();
      options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
      Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
      catalog.createDatabase("db", true);
      return new Env(warehouse, catalog);
    }

    DataTable create(Schema schema, String table) throws Exception {
      Identifier id = Identifier.create("db", table);
      catalog.createTable(id, schema, false);
      return (DataTable) catalog.getTable(id);
    }

    @Override
    public void close() throws Exception {
      catalog.close();
      deleteRecursively(warehouse);
    }

    private static void deleteRecursively(File file) {
      File[] children = file.listFiles();
      if (children != null) {
        for (File child : children) deleteRecursively(child);
      }
      file.delete();
    }
  }
}
