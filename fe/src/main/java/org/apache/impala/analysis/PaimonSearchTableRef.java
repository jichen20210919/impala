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

package org.apache.impala.analysis;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.catalog.paimon.PaimonSearchTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.planner.paimon.PaimonSearchSpec;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * FROM-clause table ref for {@code paimon_vector_search(...)} and
 * {@code paimon_fulltext_search(...)}.
 */
public class PaimonSearchTableRef extends TableRef {
  private final PaimonSearchSpec.Kind kind_;
  private final List<String> tablePath_;
  private final Expr queryExpr_;
  private final Expr topKExpr_;
  private final Expr optionsExpr_; // optional MAP literal; may be null
  private PaimonSearchSpec searchSpec_;

  public PaimonSearchTableRef(PaimonSearchSpec.Kind kind, List<String> tablePath,
      Expr queryExpr, Expr topKExpr, Expr optionsExpr, String alias) {
    super(tablePath, alias);
    Preconditions.checkNotNull(kind);
    Preconditions.checkNotNull(tablePath);
    Preconditions.checkNotNull(queryExpr);
    Preconditions.checkNotNull(topKExpr);
    kind_ = kind;
    tablePath_ = Lists.newArrayList(tablePath);
    queryExpr_ = queryExpr;
    topKExpr_ = topKExpr;
    optionsExpr_ = optionsExpr;
  }

  public PaimonSearchSpec getSearchSpec() { return searchSpec_; }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    if (isAnalyzed_) return;
    queryExpr_.analyze(analyzer);
    topKExpr_.analyze(analyzer);
    if (optionsExpr_ != null) optionsExpr_.analyze(analyzer);

    Path tablePath;
    try {
      tablePath = analyzer.resolvePath(tablePath_, Path.PathType.TABLE_REF);
    } catch (TableLoadingException e) {
      throw new AnalysisException("Failed to load table for Paimon search TVF: "
          + String.join(".", tablePath_), e);
    }
    FeTable table = tablePath.getRootTable();
    if (!(table instanceof FePaimonTable)) {
      throw new AnalysisException(
          "Paimon search TVFs require a Paimon table: " + table.getFullName());
    }
    FePaimonTable paimonTable = (FePaimonTable) table;
    searchSpec_ = buildSpec(analyzer);
    PaimonSearchTable searchTable = new PaimonSearchTable(paimonTable, searchSpec_);
    resolvedPath_ = new Path(searchTable, Collections.emptyList());
    analyzer.registerAuthAndAuditEvent(paimonTable, priv_, requireGrantOption_);
    desc_ = analyzer.registerTableRef(this);
    isAnalyzed_ = true;
    analyzeHints(analyzer);
    analyzeJoin(analyzer);
  }

  private PaimonSearchSpec buildSpec(Analyzer analyzer) throws AnalysisException {
    int topK = evalPositiveInt(topKExpr_, "top_k");
    Map<String, String> options = evalOptions(optionsExpr_);
    if (kind_ == PaimonSearchSpec.Kind.VECTOR) {
      float[] vector = evalFloatArray(queryExpr_);
      return PaimonSearchSpec.vector(vector, topK, options);
    }
    if (!(queryExpr_ instanceof StringLiteral)) {
      throw new AnalysisException(
          "paimon_fulltext_search query must be a string literal");
    }
    return PaimonSearchSpec.fulltext(
        ((StringLiteral) queryExpr_).getUnescapedValue(), topK, options);
  }

  private static int evalPositiveInt(Expr expr, String name) throws AnalysisException {
    if (!(expr instanceof NumericLiteral)) {
      throw new AnalysisException(name + " must be an integer literal");
    }
    long v = ((NumericLiteral) expr).getLongValue();
    if (v <= 0 || v > Integer.MAX_VALUE) {
      throw new AnalysisException(name + " must be a positive integer");
    }
    return (int) v;
  }

  private static float[] evalFloatArray(Expr expr) throws AnalysisException {
    if (!(expr instanceof FunctionCallExpr)
        && !(expr.getType().isArrayType())) {
      // Prefer ARRAY(...) literal constructed as an ArrayLiteral / FunctionCallExpr.
    }
    if (expr instanceof FunctionCallExpr) {
      FunctionCallExpr fn = (FunctionCallExpr) expr;
      if (!fn.getFnName().getFunction().equalsIgnoreCase("array")) {
        throw new AnalysisException(
            "paimon_vector_search query_vector must be an ARRAY(...) literal");
      }
      List<Expr> children = fn.getChildren();
      float[] out = new float[children.size()];
      for (int i = 0; i < children.size(); i++) {
        Expr c = children.get(i);
        if (!(c instanceof NumericLiteral)) {
          throw new AnalysisException(
              "paimon_vector_search query_vector elements must be numeric literals");
        }
        out[i] = (float) ((NumericLiteral) c).getDoubleValue();
      }
      if (out.length == 0) {
        throw new AnalysisException("paimon_vector_search query_vector must be non-empty");
      }
      return out;
    }
    throw new AnalysisException(
        "paimon_vector_search query_vector must be an ARRAY(...) literal");
  }

  private static Map<String, String> evalOptions(Expr expr) throws AnalysisException {
    if (expr == null) return Collections.emptyMap();
    // MAP('k','v', ...) as FunctionCallExpr named map
    if (!(expr instanceof FunctionCallExpr)) {
      throw new AnalysisException(
          "Paimon search options must be a MAP(...) literal of string pairs");
    }
    FunctionCallExpr fn = (FunctionCallExpr) expr;
    if (!fn.getFnName().getFunction().equalsIgnoreCase("map")) {
      throw new AnalysisException(
          "Paimon search options must be a MAP(...) literal of string pairs");
    }
    List<Expr> children = fn.getChildren();
    if (children.size() % 2 != 0) {
      throw new AnalysisException("MAP options require an even number of arguments");
    }
    Map<String, String> out = new HashMap<>();
    for (int i = 0; i < children.size(); i += 2) {
      Expr k = children.get(i);
      Expr v = children.get(i + 1);
      if (!(k instanceof StringLiteral) || !(v instanceof StringLiteral)) {
        throw new AnalysisException("MAP option keys and values must be string literals");
      }
      out.put(((StringLiteral) k).getUnescapedValue(),
          ((StringLiteral) v).getUnescapedValue());
    }
    return out;
  }
}
