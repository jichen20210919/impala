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

import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.SelectStmt;
import org.apache.impala.catalog.DatabaseNotFoundException;
import org.apache.impala.catalog.paimon.FePaimonTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.FrontendTestBase;
import org.apache.impala.thrift.TPaimonFieldType;
import org.apache.impala.thrift.TPaimonLeafPredicate;
import org.apache.impala.thrift.TPaimonLiteral;
import org.apache.impala.thrift.TPaimonPredicate;
import org.apache.impala.thrift.TPaimonPredicateKind;
import org.apache.impala.thrift.TPaimonPredicateNode;
import org.apache.impala.thrift.TPaimonPredicateOp;
import org.apache.paimon.predicate.Predicate;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Unit tests for {@link PaimonPredicateToThrift}.
 */
public class PaimonPredicateToThriftTest extends FrontendTestBase {
  private ImpalaExprConverter converter;
  private final String TBL = "functional_parquet.paimon_primitive_alltypes";

  @Before
  public void setup() throws DatabaseNotFoundException {
    AnalyzesOk(String.format("select * from %s", TBL));
    String[] db_table = TBL.split("\\.");
    FePaimonTable table =
        (FePaimonTable) frontend_.getCatalog().getTableNoThrow(db_table[0], db_table[1]);
    converter = new ImpalaExprConverter(table.getPaimonSchema());
  }

  private Expr getTestExpr(String sql) throws AnalysisException {
    SelectStmt selectStmt = (SelectStmt) AnalyzesOkWithoutWarnings(sql);
    selectStmt.rewriteExprs(selectStmt.getAnalyzer().getConstantFolder());
    return selectStmt.getWhereClause();
  }

  private TPaimonPredicate toThrift(String sql) throws AnalysisException {
    Predicate predicate = converter.convertIgnoreFailure(getTestExpr(sql));
    Assert.assertNotNull(String.format("sql %s was not pushed down", sql), predicate);
    return PaimonPredicateToThrift.convert(Collections.singletonList(predicate));
  }

  private static TPaimonLeafPredicate onlyLeaf(TPaimonPredicate predicate) {
    Assert.assertNotNull(predicate);
    Assert.assertEquals(1, predicate.getNodesSize());
    TPaimonPredicateNode node = predicate.getNodes().get(0);
    Assert.assertEquals(TPaimonPredicateKind.LEAF, node.getKind());
    Assert.assertEquals(0, node.getNum_children());
    Assert.assertTrue(node.isSetLeaf());
    return node.getLeaf();
  }

  @Test
  public void testEqualInt() throws AnalysisException {
    TPaimonLeafPredicate leaf =
        onlyLeaf(toThrift(String.format("select * from %s where int_value = 1", TBL)));
    Assert.assertEquals(TPaimonPredicateOp.EQ, leaf.getOp());
    Assert.assertEquals("int_value", leaf.getField_name());
    Assert.assertEquals(TPaimonFieldType.INT, leaf.getField_type());
    Assert.assertEquals(1, leaf.getLiteralsSize());
    TPaimonLiteral literal = leaf.getLiterals().get(0);
    Assert.assertEquals(TPaimonFieldType.INT, literal.getType());
    Assert.assertEquals(1L, literal.getI64_val());
  }

  @Test
  public void testIsNull() throws AnalysisException {
    TPaimonLeafPredicate leaf = onlyLeaf(
        toThrift(String.format("select * from %s where varchar_value is null", TBL)));
    Assert.assertEquals(TPaimonPredicateOp.IS_NULL, leaf.getOp());
    Assert.assertEquals("varchar_value", leaf.getField_name());
    Assert.assertEquals(TPaimonFieldType.STRING, leaf.getField_type());
    Assert.assertFalse(leaf.isSetLiterals());
  }

  @Test
  public void testStartsWithFromLike() throws AnalysisException {
    TPaimonLeafPredicate leaf = onlyLeaf(
        toThrift(String.format("select * from %s where varchar_value like 'a%%'", TBL)));
    Assert.assertEquals(TPaimonPredicateOp.STARTS_WITH, leaf.getOp());
    Assert.assertEquals("a", leaf.getLiterals().get(0).getString_val());
  }

  @Test
  public void testAndCompound() throws AnalysisException {
    TPaimonPredicate predicate = toThrift(
        String.format("select * from %s where int_value > 0 and int_value < 10", TBL));
    Assert.assertTrue(predicate.getNodesSize() >= 3);
    TPaimonPredicateNode root = predicate.getNodes().get(0);
    Assert.assertEquals(TPaimonPredicateKind.AND, root.getKind());
    Assert.assertEquals(2, root.getNum_children());
  }

  @Test
  public void testTopLevelAndOfConjuncts() throws AnalysisException {
    Predicate first = converter.convertIgnoreFailure(
        getTestExpr(String.format("select * from %s where int_value = 1", TBL)));
    Predicate second = converter.convertIgnoreFailure(
        getTestExpr(String.format("select * from %s where bool_value = true", TBL)));
    Assert.assertNotNull(first);
    Assert.assertNotNull(second);
    TPaimonPredicate predicate =
        PaimonPredicateToThrift.convert(Arrays.asList(first, second));
    Assert.assertNotNull(predicate);
    TPaimonPredicateNode root = predicate.getNodes().get(0);
    Assert.assertEquals(TPaimonPredicateKind.AND, root.getKind());
    Assert.assertEquals(2, root.getNum_children());
  }

  @Test
  public void testInSmallBecomesOrOfEquals() throws AnalysisException {
    // Paimon PredicateBuilder expands IN of size <= 20 into OR(equal...).
    TPaimonPredicate predicate = toThrift(
        String.format("select * from %s where int_value in (1, 2, 3)", TBL));
    Assert.assertNotNull(predicate);
    TPaimonPredicateNode root = predicate.getNodes().get(0);
    Assert.assertTrue(root.getKind() == TPaimonPredicateKind.OR
        || (root.getKind() == TPaimonPredicateKind.LEAF
            && root.getLeaf().getOp() == TPaimonPredicateOp.IN));
  }

  @Test
  public void testEmptyListReturnsNull() {
    Assert.assertNull(PaimonPredicateToThrift.convert(Collections.emptyList()));
    Assert.assertNull(PaimonPredicateToThrift.convert((List<Predicate>) null));
  }

  @Test
  public void testBooleanLiteral() throws AnalysisException {
    String sql = String.format("select * from %s where bool_value = true", TBL);
    TPaimonLeafPredicate leaf = onlyLeaf(toThrift(sql));
    Assert.assertEquals(TPaimonPredicateOp.EQ, leaf.getOp());
    Assert.assertEquals(TPaimonFieldType.BOOLEAN, leaf.getField_type());
    Assert.assertTrue(leaf.getLiterals().get(0).isBool_val());
  }

  @Test
  public void testStringEqual() throws AnalysisException {
    TPaimonLeafPredicate leaf = onlyLeaf(
        toThrift(String.format("select * from %s where varchar_value = 'abc'", TBL)));
    Assert.assertEquals(TPaimonPredicateOp.EQ, leaf.getOp());
    Assert.assertEquals("abc", leaf.getLiterals().get(0).getString_val());
  }
}
