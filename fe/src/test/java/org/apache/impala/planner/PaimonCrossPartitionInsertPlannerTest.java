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

package org.apache.impala.planner;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;

import org.apache.impala.analysis.InsertStmt;
import org.apache.impala.analysis.PartitionKeyValue;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.thrift.TPaimonCrossPartitionInsertMode;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.Test;
import org.mockito.Mockito;

/** Plan 20: DISTRIBUTED cross-partition bootstrap union gates. */
public class PaimonCrossPartitionInsertPlannerTest {
  private static final String DB = "paimon_cp_planner_test";

  @Test
  public void bootstrapUnionEnabledForDistributedInsert() throws Exception {
    InsertStmt insert = mockInsert(false);
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.DISTRIBUTED);
    assertTrue(PaimonCrossPartitionInsertPlanner.needsBootstrapUnion(insert, options));
  }

  @Test
  public void bootstrapUnionDisabledForOverwriteEvenWhenDistributed() throws Exception {
    InsertStmt insert = mockInsert(true);
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.DISTRIBUTED);
    assertTrue(PaimonCrossPartitionInsertPlanner.usesDistributedCrossPartitionDmlPlan(
        insert, options));
    assertFalse(PaimonCrossPartitionInsertPlanner.needsBootstrapUnion(insert, options));
    PartitionKeyValue dynamicPart = Mockito.mock(PartitionKeyValue.class);
    Mockito.when(dynamicPart.isDynamic()).thenReturn(true);
    Mockito.when(insert.getPartitionKeyValues()).thenReturn(
        Collections.singletonList(dynamicPart));
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(false);
    assertTrue(PaimonCrossPartitionInsertPlanner
        .needsDistributedCrossPartitionAssignPlan(insert, options));
  }

  @Test
  public void assignPlanEnabledForWholeTableOverwriteWhenDistributed() throws Exception {
    InsertStmt insert = mockInsert(true);
    Mockito.when(insert.getPartitionKeyValues()).thenReturn(null);
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(false);
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.DISTRIBUTED);
    assertTrue(PaimonCrossPartitionInsertPlanner
        .needsDistributedCrossPartitionAssignPlan(insert, options));
  }

  @Test
  public void assignPlanEnabledForScopedOverwriteWhenDistributed() throws Exception {
    InsertStmt insert = mockInsert(true);
    PartitionKeyValue staticPart = Mockito.mock(PartitionKeyValue.class);
    Mockito.when(staticPart.isDynamic()).thenReturn(false);
    Mockito.when(insert.getPartitionKeyValues()).thenReturn(
        Collections.singletonList(staticPart));
    Mockito.when(insert.isStaticPartitionTarget()).thenReturn(true);
    TQueryOptions options = new TQueryOptions();
    options.setPaimon_cross_partition_insert_mode(TPaimonCrossPartitionInsertMode.DISTRIBUTED);
    assertTrue(PaimonCrossPartitionInsertPlanner
        .needsDistributedCrossPartitionAssignPlan(insert, options));
  }

  private static InsertStmt mockInsert(boolean overwrite) throws Exception {
    FileStoreTable table = createKeyDynamicTable();
    FePaimonTable fe = mock(FePaimonTable.class);
    when(fe.getPaimonApiTable()).thenReturn(table);
    InsertStmt insert = mock(InsertStmt.class);
    when(insert.getTargetTable()).thenReturn(fe);
    when(insert.isOverwrite()).thenReturn(overwrite);
    return insert;
  }

  private static FileStoreTable createKeyDynamicTable() throws Exception {
    File warehouse = Files.createTempDirectory("paimon-cp-bootstrap").toFile();
    Options options = new Options();
    options.set(CatalogOptions.WAREHOUSE, warehouse.getAbsolutePath());
    Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
    catalog.createDatabase(DB, true);
    Schema schema = Schema.newBuilder()
        .column("id", DataTypes.INT().notNull())
        .column("name", DataTypes.STRING())
        .column("dt", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("dt")
        .option(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET)
        .build();
    catalog.createTable(Identifier.create(DB, "t"), schema, false);
    return (FileStoreTable) catalog.getTable(Identifier.create(DB, "t"));
  }
}