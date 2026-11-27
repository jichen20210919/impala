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

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.FullTextSearchBuilder;
import org.apache.paimon.table.source.GlobalIndexSplitResult;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.VectorType;

import java.util.ArrayList;
import java.util.List;

/**
 * Plans scored Paimon splits for vector / full-text search TVFs by running the
 * corresponding Paimon search builder and attaching the {@link GlobalIndexResult}
 * to a normal table scan.
 */
public final class PaimonSearchPlanner {
  private PaimonSearchPlanner() {}

  public static List<Split> planSearchSplits(Table table, PaimonSearchSpec spec)
      throws ImpalaRuntimeException {
    Preconditions.checkNotNull(table);
    Preconditions.checkNotNull(spec);
    try {
      GlobalIndexResult indexResult = executeSearch(table, spec);
      ReadBuilder readBuilder = table.newReadBuilder();
      TableScan scan = readBuilder.newScan().withGlobalIndexResult(indexResult);
      List<Split> splits = scan.plan().splits();
      if (splits == null) return new ArrayList<>();
      // Prefer explicit split lists from GlobalIndexSplitResult when present.
      if (indexResult instanceof GlobalIndexSplitResult) {
        List<? extends Split> indexed =
            ((GlobalIndexSplitResult) indexResult).splits();
        if (indexed != null && !indexed.isEmpty()) {
          return new ArrayList<>(indexed);
        }
      }
      return new ArrayList<>(splits);
    } catch (ImpalaRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new ImpalaRuntimeException(
          "Failed to plan Paimon " + spec.getKind().name().toLowerCase()
              + " search splits: " + e.getMessage(),
          e);
    }
  }

  private static GlobalIndexResult executeSearch(Table table, PaimonSearchSpec spec)
      throws ImpalaRuntimeException {
    switch (spec.getKind()) {
      case VECTOR: return executeVectorSearch(table, spec);
      case FULLTEXT: return executeFulltextSearch(table, spec);
      default:
        throw new ImpalaRuntimeException("Unknown Paimon search kind: " + spec.getKind());
    }
  }

  private static GlobalIndexResult executeVectorSearch(
      Table table, PaimonSearchSpec spec) throws ImpalaRuntimeException {
    String vectorColumn = spec.getVectorColumn();
    if (Strings.isNullOrEmpty(vectorColumn)) {
      vectorColumn = findDefaultVectorColumn(table);
    }
    if (Strings.isNullOrEmpty(vectorColumn)) {
      throw new ImpalaRuntimeException(
          "paimon_vector_search requires a VECTOR column; pass option '"
              + PaimonSearchSpec.OPT_VECTOR_COLUMN + "'");
    }
    VectorSearchBuilder builder = table.newVectorSearchBuilder()
        .withVectorColumn(vectorColumn)
        .withVector(spec.getQueryVector())
        .withLimit(spec.getTopK());
    if (!spec.getOptions().isEmpty()) {
      try {
        builder = builder.withOptions(spec.getOptions());
      } catch (UnsupportedOperationException ignored) {
        // Some builder impls reject withOptions; column/limit/vector are enough.
      }
    }
    return builder.executeLocal();
  }

  private static GlobalIndexResult executeFulltextSearch(
      Table table, PaimonSearchSpec spec) throws ImpalaRuntimeException {
    String queryColumn = spec.getQueryColumn();
    if (Strings.isNullOrEmpty(queryColumn)) {
      throw new ImpalaRuntimeException(
          "paimon_fulltext_search requires option '"
              + PaimonSearchSpec.OPT_QUERY_COLUMN + "' naming the indexed text column");
    }
    FullTextSearchBuilder builder = table.newFullTextSearchBuilder()
        .withQuery(queryColumn, spec.getQueryText())
        .withLimit(spec.getTopK());
    return builder.executeLocal();
  }

  private static String findDefaultVectorColumn(Table table) {
    for (DataField field : table.rowType().getFields()) {
      DataType type = field.type();
      if (type instanceof VectorType) return field.name();
    }
    return null;
  }
}
