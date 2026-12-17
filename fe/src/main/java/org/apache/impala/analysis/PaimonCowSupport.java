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

package org.apache.impala.analysis;

import java.util.List;

import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonCompactionUtil;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.planner.paimon.PredicateExtractor;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.table.FileStoreTable;

import com.google.common.collect.Lists;

/**
 * Helpers of UPDATE and DELETE statements on append-only Paimon tables, which have no
 * row-level delete. The statements rewrite the data files that can hold a row the
 * statement changes: the rows of these files, changed or without the deleted rows, are
 * written to new files, and catalogd replaces the old files with the new ones in a
 * compact snapshot (see PaimonCatalogOpExecutor), like OPTIMIZE does.
 */
final class PaimonCowSupport {
  private PaimonCowSupport() {}

  /**
   * Returns the data files of 'table' that can hold a row that satisfies 'where' (null
   * for all rows). The files are selected with the partition values and statistics of
   * the files, so a file that is not selected cannot hold a matching row.
   */
  static PaimonCompactionUtil.Selection selectFiles(Analyzer analyzer,
      FePaimonTable table, FileStoreTable fileStoreTable, Expr where)
      throws AnalysisException {
    Predicate filter = null;
    if (where != null) {
      if (where.contains(Subquery.class)) {
        throw new AnalysisException("Subqueries in the WHERE clause are not supported "
            + "for UPDATE and DELETE of an append-only Paimon table: "
            + table.getFullName());
      }
      Expr analyzed = where.clone();
      analyzed.analyze(analyzer);
      List<Predicate> pushed = PredicateExtractor.extractPaimonPredicates(
          fileStoreTable, Lists.newArrayList(analyzed), analyzer).getPushedPredicates();
      if (!pushed.isEmpty()) filter = PredicateBuilder.and(pushed);
    }
    try {
      return PaimonCompactionUtil.selectFilesToRewrite(fileStoreTable, filter);
    } catch (ImpalaRuntimeException e) {
      throw new AnalysisException(e.getMessage(), e);
    }
  }
}
