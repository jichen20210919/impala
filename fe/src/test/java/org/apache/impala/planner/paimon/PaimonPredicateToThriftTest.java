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
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.math.BigInteger;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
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

  @Test
  public void testSafeIntegerCast() throws AnalysisException {
    TPaimonLeafPredicate leaf = onlyLeaf(toThrift(
        String.format("select * from %s where cast(int_value as bigint) = 13", TBL)));
    Assert.assertEquals(TPaimonPredicateOp.EQ, leaf.getOp());
    Assert.assertEquals("int_value", leaf.getField_name());
    Assert.assertEquals(TPaimonFieldType.INT, leaf.getField_type());
    Assert.assertEquals(13L, leaf.getLiterals().get(0).getI64_val());
  }

  private TPaimonLiteral onlyLiteral(String where) throws AnalysisException {
    TPaimonLeafPredicate leaf = onlyLeaf(
        toThrift(String.format("select * from %s where %s", TBL, where)));
    Assert.assertEquals(1, leaf.getLiteralsSize());
    return leaf.getLiterals().get(0);
  }

  private TPaimonPredicate convertOrNull(String where) throws AnalysisException {
    Predicate predicate = converter.convertIgnoreFailure(
        getTestExpr(String.format("select * from %s where %s", TBL, where)));
    Assert.assertNotNull(String.format("%s was not converted to paimon", where),
        predicate);
    return PaimonPredicateToThrift.convert(Collections.singletonList(predicate));
  }

  @Test
  public void testIntegerLiterals() throws AnalysisException {
    TPaimonLiteral tiny = onlyLiteral("tiny_value = 2");
    Assert.assertEquals(TPaimonFieldType.TINYINT, tiny.getType());
    Assert.assertEquals(2L, tiny.getI64_val());
    TPaimonLiteral small = onlyLiteral("small_value = 300");
    Assert.assertEquals(TPaimonFieldType.SMALLINT, small.getType());
    Assert.assertEquals(300L, small.getI64_val());
    TPaimonLiteral big = onlyLiteral("big_value = 5000000000");
    Assert.assertEquals(TPaimonFieldType.BIGINT, big.getType());
    Assert.assertEquals(5000000000L, big.getI64_val());
  }

  @Test
  public void testFloatingPointLiterals() throws AnalysisException {
    TPaimonLiteral dbl = onlyLiteral("double_value = cast(1.5 as double)");
    Assert.assertEquals(TPaimonFieldType.DOUBLE, dbl.getType());
    Assert.assertEquals(1.5, dbl.getDouble_val(), 0.0);
    TPaimonLiteral flt = onlyLiteral("float_value = cast(2.5 as float)");
    Assert.assertEquals(TPaimonFieldType.FLOAT, flt.getType());
    Assert.assertEquals(2.5, flt.getDouble_val(), 0.0);
  }

  @Test
  public void testDecimalLiteral() throws AnalysisException {
    TPaimonLiteral literal = onlyLiteral("decimal_value = 1.50");
    Assert.assertEquals(TPaimonFieldType.DECIMAL, literal.getType());
    Assert.assertEquals(10, literal.getDecimal_precision());
    Assert.assertEquals(2, literal.getDecimal_scale());
    Assert.assertArrayEquals(
        BigInteger.valueOf(150).toByteArray(), literal.getDecimal_unscaled());
  }

  @Test
  public void testNegativeDecimalLiteral() throws AnalysisException {
    TPaimonLiteral literal = onlyLiteral("decimal_value = -1.50");
    Assert.assertEquals(TPaimonFieldType.DECIMAL, literal.getType());
    Assert.assertArrayEquals(
        BigInteger.valueOf(-150).toByteArray(), literal.getDecimal_unscaled());
  }

  @Test
  public void testDateLiteral() throws AnalysisException {
    TPaimonLiteral literal = onlyLiteral("date_value = date '2009-01-02'");
    Assert.assertEquals(TPaimonFieldType.DATE, literal.getType());
    Assert.assertEquals(14246, literal.getDate_days());
  }

  @Test
  public void testTimestampLiteral() throws AnalysisException {
    TPaimonLiteral literal =
        onlyLiteral("ts_value = cast('2009-01-02 00:13:00.480123' as timestamp)");
    Assert.assertEquals(TPaimonFieldType.TIMESTAMP, literal.getType());
    long epochSecond =
        LocalDateTime.of(2009, 1, 2, 0, 13, 0).toEpochSecond(ZoneOffset.UTC);
    Assert.assertEquals(epochSecond * 1000 + 480, literal.getTs_millis());
    Assert.assertEquals(123_000, literal.getTs_nanos_of_millis());
  }

  @Test
  public void testNotLikeIsNotPushed() throws AnalysisException {
    // paimon-cpp cannot negate string functions, so NotStartsWith / NotEndsWith are
    // dropped and Impala evaluates them.
    Assert.assertNull(convertOrNull("varchar_value not like 'a%'"));
    Assert.assertNull(convertOrNull("varchar_value not like '%a'"));
  }

  @Test
  public void testAndDropsUnconvertibleChild() throws AnalysisException {
    TPaimonLeafPredicate leaf = onlyLeaf(
        convertOrNull("varchar_value not like 'a%' and int_value = 1"));
    Assert.assertEquals(TPaimonPredicateOp.EQ, leaf.getOp());
    Assert.assertEquals("int_value", leaf.getField_name());
  }

  @Test
  public void testOrWithUnconvertibleChildIsDropped() throws AnalysisException {
    // Keeping only 'int_value = 1' would be stronger than the original OR and could
    // filter out rows matching 'varchar_value not like'.
    Assert.assertNull(convertOrNull("varchar_value not like 'a%' or int_value = 1"));
  }

  @Test
  public void testOrOfAndsWithUnconvertibleChildren() throws AnalysisException {
    // Each AND keeps its convertible child, which only weakens it, so the OR of the
    // two weakened branches is still a safe superset of the original predicate.
    TPaimonPredicate predicate = convertOrNull(
        "(varchar_value not like 'a%' and int_value > 3) "
        + "or (varchar_value not like '%b' and int_value < 1)");
    Assert.assertNotNull(predicate);
    Assert.assertEquals(3, predicate.getNodesSize());
    Assert.assertEquals(TPaimonPredicateKind.OR, predicate.getNodes().get(0).getKind());
  }

  @Test
  public void testUnsupportedPaimonPredicateOnlyDropsItsNode() {
    // IsNaN has no thrift representation. Its visitor default used to throw, which
    // dropped the whole conjunct. It must now only drop the NaN child of the AND.
    RowType rowType = RowType.of(DataTypes.DOUBLE(), DataTypes.INT());
    PredicateBuilder builder = new PredicateBuilder(rowType);
    Predicate isNan = builder.isNaN(0);
    Predicate eq = builder.equal(1, 5);

    TPaimonLeafPredicate leaf = onlyLeaf(PaimonPredicateToThrift.convert(
        Collections.singletonList(PredicateBuilder.and(isNan, eq))));
    Assert.assertEquals(TPaimonPredicateOp.EQ, leaf.getOp());
    Assert.assertEquals(TPaimonFieldType.INT, leaf.getField_type());

    // In an OR the NaN child must drop the whole OR.
    Assert.assertNull(PaimonPredicateToThrift.convert(
        Collections.singletonList(PredicateBuilder.or(isNan, eq))));
  }
}
