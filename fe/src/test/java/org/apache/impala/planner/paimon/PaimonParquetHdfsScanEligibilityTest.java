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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;

import java.nio.file.Files;
import java.util.Collections;
import java.util.List;

/**
 * Unit coverage for Layer 2 eligibility gates.
 */
public class PaimonParquetHdfsScanEligibilityTest {
  private static final String DB = "db";

  @Test
  public void testAppendParquetEligible() throws Exception {
    assertNull(check(appendSchema(CoreOptions.FILE_FORMAT_PARQUET), true));
  }

  @Test
  public void testPrimaryKeyIneligible() throws Exception {
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .primaryKey("id")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.BUCKET.key(), "1")
        .build();
    assertEquals("primary-key table", check(schema, true));
  }

  @Test
  public void testDeletionVectorsOptionAloneEligible() throws Exception {
    // Impala defaults deletion-vectors.enabled=true; empty append tables have no DV
    // files yet and remain Layer-2 eligible. Actual deletion files are gated in
    // splitReason ("deletion-files").
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
        .build();
    assertNull(check(schema, true));
  }

  @Test
  public void testOrcIneligible() throws Exception {
    String reason = check(appendSchema(CoreOptions.FILE_FORMAT_ORC), true);
    assertTrue(reason != null && reason.startsWith("format:"));
  }

  @Test
  public void testMissingHdfsBridgeIneligible() throws Exception {
    assertEquals("no hdfs table bridge", check(appendSchema(
        CoreOptions.FILE_FORMAT_PARQUET), false));
  }

  private static Schema appendSchema(String format) {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("name", DataTypes.STRING())
        .option(CoreOptions.FILE_FORMAT.key(), format)
        .build();
  }

  private static String check(Schema schema, boolean withHdfsBridge) throws Exception {
    java.io.File warehouse = Files.createTempDirectory("paimon-l2-elig").toFile();
    warehouse.deleteOnExit();
    Options catalogOptions = new Options();
    catalogOptions.set(CatalogOptions.WAREHOUSE, warehouse.toURI().toString());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(catalogOptions));
    catalog.createDatabase(DB, true);
    Identifier id = Identifier.create(DB, "t_" + System.nanoTime());
    catalog.createTable(id, schema, false);
    Table api = catalog.getTable(id);
    List<Split> splits = api.newReadBuilder().newScan().plan().splits();
    FePaimonTable table = new FakePaimonTable(api, withHdfsBridge);
    return PaimonParquetHdfsScanEligibility.fallbackReason(table, splits, null);
  }

  private static final class FakePaimonTable implements FePaimonTable {
    private final Table api_;
    private final boolean withHdfsBridge_;

    FakePaimonTable(Table api, boolean withHdfsBridge) {
      api_ = api;
      withHdfsBridge_ = withHdfsBridge;
    }

    @Override
    public Table getPaimonApiTable() { return api_; }

    @Override
    public FeFsTable getFeFsTable() { return withHdfsBridge_ ? this : null; }

    // Minimal FeTable / FeFsTable stubs for eligibility (only API table is used).
    @Override public boolean isLoaded() { return true; }
    @Override public org.apache.hadoop.hive.metastore.api.Table getMetaStoreTable() {
      return null;
    }
    @Override public String getStorageHandlerClassName() { return null; }
    @Override public org.apache.impala.thrift.TCatalogObjectType getCatalogObjectType() {
      return org.apache.impala.thrift.TCatalogObjectType.TABLE;
    }
    @Override public String getName() { return "t"; }
    @Override public String getFullName() { return "db.t"; }
    @Override public org.apache.impala.analysis.TableName getTableName() {
      return new org.apache.impala.analysis.TableName("db", "t");
    }
    @Override public org.apache.impala.thrift.TImpalaTableType getTableType() {
      return org.apache.impala.thrift.TImpalaTableType.TABLE;
    }
    @Override public String getTableComment() { return null; }
    @Override public java.util.List<org.apache.impala.catalog.Column> getColumns() {
      return Collections.emptyList();
    }
    @Override
    public java.util.List<org.apache.impala.catalog.VirtualColumn> getVirtualColumns() {
      return Collections.emptyList();
    }
    @Override
    public java.util.List<org.apache.impala.catalog.Column> getColumnsInHiveOrder() {
      return Collections.emptyList();
    }
    @Override public java.util.List<String> getColumnNames() {
      return Collections.emptyList();
    }
    @Override public org.apache.impala.catalog.SqlConstraints getSqlConstraints() {
      return new org.apache.impala.catalog.SqlConstraints(null, null);
    }
    @Override
    public java.util.List<org.apache.impala.catalog.Column> getClusteringColumns() {
      return Collections.emptyList();
    }
    @Override
    public java.util.List<org.apache.impala.catalog.Column> getNonClusteringColumns() {
      return Collections.emptyList();
    }
    @Override public int getNumClusteringCols() { return 0; }
    @Override public boolean isClusteringColumn(org.apache.impala.catalog.Column c) {
      return false;
    }
    @Override public org.apache.impala.catalog.Column getColumn(String name) {
      return null;
    }
    @Override public org.apache.impala.catalog.ArrayType getType() { return null; }
    @Override public org.apache.impala.catalog.FeDb getDb() { return null; }
    @Override public long getNumRows() { return -1; }
    @Override public org.apache.impala.thrift.TTableStats getTTableStats() {
      return new org.apache.impala.thrift.TTableStats();
    }
    @Override
    public org.apache.impala.thrift.TTableDescriptor toThriftDescriptor(
        int tableId, java.util.Set<Long> referencedPartitions) {
      return null;
    }
    @Override public long getWriteId() { return -1; }
    @Override public org.apache.hadoop.hive.common.ValidWriteIdList getValidWriteIds() {
      return null;
    }
    @Override public String getOwnerUser() { return null; }
    @Override public long getCatalogVersion() { return 0; }
    @Override public long getLastLoadedTimeMs() { return 0; }
  }
}
