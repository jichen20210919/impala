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

package org.apache.impala.planner.paimon;

import org.apache.impala.thrift.TPaimonFieldType;
import org.apache.impala.thrift.TPaimonLeafPredicate;
import org.apache.impala.thrift.TPaimonLiteral;
import org.apache.impala.thrift.TPaimonPredicate;
import org.apache.impala.thrift.TPaimonPredicateKind;
import org.apache.impala.thrift.TPaimonPredicateNode;
import org.apache.impala.thrift.TPaimonPredicateOp;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FunctionVisitor;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Converts Paimon Java {@link Predicate} trees into a flat thrift
 * {@link TPaimonPredicate} for the native paimon-cpp reader.
 *
 * Unsupported nodes are dropped. Callers AND independent conjuncts at the top
 * level only; nested AND/OR from Paimon are preserved.
 */
public final class PaimonPredicateToThrift implements FunctionVisitor<TPaimonPredicate> {
  private static final Logger LOG =
      LoggerFactory.getLogger(PaimonPredicateToThrift.class);

  private PaimonPredicateToThrift() {}

  /**
   * Converts a list of pushed conjuncts into a single thrift predicate tree.
   * Returns null when every conjunct is dropped or the list is empty.
   */
  public static TPaimonPredicate convert(List<Predicate> pushed) {
    if (pushed == null || pushed.isEmpty()) return null;
    PaimonPredicateToThrift visitor = new PaimonPredicateToThrift();
    List<TPaimonPredicate> children = new ArrayList<>();
    for (Predicate predicate : pushed) {
      if (predicate == null) continue;
      try {
        TPaimonPredicate converted = predicate.visit(visitor);
        if (isValid(converted)) children.add(converted);
      } catch (UnsupportedOperationException e) {
        // Paimon visitor defaults, e.g. IsNaN and array predicates.
        LOG.debug("Dropping unsupported paimon predicate: {}", predicate);
      } catch (RuntimeException e) {
        LOG.warn("Dropping unsupported paimon predicate: {}", predicate, e);
      }
    }
    if (children.isEmpty()) return null;
    if (children.size() == 1) return children.get(0);
    return visitor.visitAnd(children);
  }

  @Override
  public TPaimonPredicate visitNonFieldLeaf(LeafPredicate leafPredicate) {
    // Non-field leaf predicates (e.g. expressions over nested paths) are not
    // supported by the native thrift tree yet; drop them.
    return null;
  }

  @Override
  public TPaimonPredicate visitIsNull(FieldRef fieldRef) {
    return leaf(TPaimonPredicateOp.IS_NULL, fieldRef, Collections.emptyList());
  }

  @Override
  public TPaimonPredicate visitIsNotNull(FieldRef fieldRef) {
    return leaf(TPaimonPredicateOp.IS_NOT_NULL, fieldRef, Collections.emptyList());
  }

  @Override
  public TPaimonPredicate visitStartsWith(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.STARTS_WITH, fieldRef,
        Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitEndsWith(FieldRef fieldRef, Object literal) {
    return leaf(
        TPaimonPredicateOp.ENDS_WITH, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitContains(FieldRef fieldRef, Object literal) {
    return leaf(
        TPaimonPredicateOp.CONTAINS, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitLike(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.LIKE, fieldRef, Collections.singletonList(literal));
  }

  // paimon-cpp has no negation for string leaf functions, so PredicateBuilder::Not
  // fails on them. Drop the negated forms; Impala still evaluates the conjunct.
  @Override
  public TPaimonPredicate visitNotStartsWith(FieldRef fieldRef, Object literal) {
    return null;
  }

  @Override
  public TPaimonPredicate visitNotEndsWith(FieldRef fieldRef, Object literal) {
    return null;
  }

  @Override
  public TPaimonPredicate visitNotContains(FieldRef fieldRef, Object literal) {
    return null;
  }

  @Override
  public TPaimonPredicate visitNotLike(FieldRef fieldRef, Object literal) {
    return null;
  }

  // The visitor defaults of these throw UnsupportedOperationException, which would drop
  // the whole top-level conjunct even when it is an AND with convertible children.
  // Returning null drops just this node, and compound() decides what that means.
  @Override
  public TPaimonPredicate visitIsNaN(FieldRef fieldRef) {
    return null;
  }

  @Override
  public TPaimonPredicate visitArrayContains(FieldRef fieldRef, Object literal) {
    return null;
  }

  @Override
  public TPaimonPredicate visitArraysOverlap(FieldRef fieldRef, List<Object> literals) {
    return null;
  }

  @Override
  public TPaimonPredicate visitArrayContainsAll(
      FieldRef fieldRef, List<Object> literals) {
    return null;
  }

  @Override
  public TPaimonPredicate visitLessThan(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.LT, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitGreaterOrEqual(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.GE, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitNotEqual(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.NE, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitLessOrEqual(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.LE, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitEqual(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.EQ, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitGreaterThan(FieldRef fieldRef, Object literal) {
    return leaf(TPaimonPredicateOp.GT, fieldRef, Collections.singletonList(literal));
  }

  @Override
  public TPaimonPredicate visitIn(FieldRef fieldRef, List<Object> literals) {
    return leaf(TPaimonPredicateOp.IN, fieldRef, literals);
  }

  @Override
  public TPaimonPredicate visitNotIn(FieldRef fieldRef, List<Object> literals) {
    return leaf(TPaimonPredicateOp.NOT_IN, fieldRef, literals);
  }

  @Override
  public TPaimonPredicate visitAnd(List<TPaimonPredicate> children) {
    return compound(TPaimonPredicateKind.AND, children);
  }

  @Override
  public TPaimonPredicate visitOr(List<TPaimonPredicate> children) {
    return compound(TPaimonPredicateKind.OR, children);
  }

  /**
   * Combines converted children. A child that could not be converted is dropped from
   * an AND, which only weakens the filter. It must drop the whole OR: an OR of the
   * remaining children is stronger than the original and would filter out rows that
   * Impala never gets to recheck.
   */
  private static TPaimonPredicate compound(
      TPaimonPredicateKind kind, List<TPaimonPredicate> children) {
    List<TPaimonPredicate> valid = new ArrayList<>();
    if (children != null) {
      for (TPaimonPredicate child : children) {
        if (isValid(child)) {
          valid.add(child);
        } else if (kind == TPaimonPredicateKind.OR) {
          return null;
        }
      }
    }
    if (valid.isEmpty()) return null;
    if (valid.size() == 1) return valid.get(0);

    TPaimonPredicate result = new TPaimonPredicate();
    TPaimonPredicateNode root = new TPaimonPredicateNode();
    root.setKind(kind);
    root.setNum_children(valid.size());
    result.addToNodes(root);
    for (TPaimonPredicate child : valid) {
      for (TPaimonPredicateNode node : child.getNodes()) {
        result.addToNodes(node);
      }
    }
    return result;
  }

  private static TPaimonPredicate leaf(
      TPaimonPredicateOp op, FieldRef fieldRef, List<Object> literals) {
    Objects.requireNonNull(fieldRef, "fieldRef");
    TPaimonFieldType fieldType = toFieldType(fieldRef.type());
    if (fieldType == null) return null;

    TPaimonLeafPredicate leaf = new TPaimonLeafPredicate();
    leaf.setOp(op);
    leaf.setField_index(fieldRef.index());
    leaf.setField_name(fieldRef.name());
    leaf.setField_type(fieldType);

    if (literals != null && !literals.isEmpty()) {
      List<TPaimonLiteral> thriftLiterals = new ArrayList<>(literals.size());
      for (Object literal : literals) {
        TPaimonLiteral thriftLiteral = toLiteral(fieldRef.type(), literal);
        if (thriftLiteral == null) return null;
        thriftLiterals.add(thriftLiteral);
      }
      leaf.setLiterals(thriftLiterals);
    }

    TPaimonPredicateNode node = new TPaimonPredicateNode();
    node.setKind(TPaimonPredicateKind.LEAF);
    node.setNum_children(0);
    node.setLeaf(leaf);

    TPaimonPredicate predicate = new TPaimonPredicate();
    predicate.addToNodes(node);
    return predicate;
  }

  private static boolean isValid(TPaimonPredicate predicate) {
    return predicate != null && predicate.isSetNodes() && !predicate.getNodes().isEmpty();
  }

  static TPaimonFieldType toFieldType(DataType type) {
    if (type == null) return null;
    switch (type.getTypeRoot()) {
      case BOOLEAN:
        return TPaimonFieldType.BOOLEAN;
      case TINYINT:
        return TPaimonFieldType.TINYINT;
      case SMALLINT:
        return TPaimonFieldType.SMALLINT;
      case INTEGER:
        return TPaimonFieldType.INT;
      case BIGINT:
        return TPaimonFieldType.BIGINT;
      case FLOAT:
        return TPaimonFieldType.FLOAT;
      case DOUBLE:
        return TPaimonFieldType.DOUBLE;
      case CHAR:
      case VARCHAR:
        return TPaimonFieldType.STRING;
      case BINARY:
      case VARBINARY:
        return TPaimonFieldType.BINARY;
      case TIMESTAMP_WITHOUT_TIME_ZONE:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return TPaimonFieldType.TIMESTAMP;
      case DECIMAL:
        return TPaimonFieldType.DECIMAL;
      case DATE:
        return TPaimonFieldType.DATE;
      default:
        return null;
    }
  }

  static TPaimonLiteral toLiteral(DataType type, Object value) {
    TPaimonFieldType fieldType = toFieldType(type);
    if (fieldType == null) return null;
    TPaimonLiteral literal = new TPaimonLiteral();
    literal.setType(fieldType);
    if (value == null) {
      literal.setIs_null(true);
      return literal;
    }

    DataTypeRoot root = type.getTypeRoot();
    try {
      switch (root) {
        case BOOLEAN:
          literal.setBool_val((Boolean) value);
          break;
        case TINYINT:
          literal.setI64_val(((Number) value).byteValue());
          break;
        case SMALLINT:
          literal.setI64_val(((Number) value).shortValue());
          break;
        case INTEGER:
          literal.setI64_val(((Number) value).intValue());
          break;
        case BIGINT:
          literal.setI64_val(((Number) value).longValue());
          break;
        case FLOAT:
          literal.setDouble_val(((Number) value).floatValue());
          break;
        case DOUBLE:
          literal.setDouble_val(((Number) value).doubleValue());
          break;
        case CHAR:
        case VARCHAR:
          literal.setString_val(value.toString());
          break;
        case BINARY:
        case VARBINARY:
          if (value instanceof BinaryString) {
            literal.setBinary_val(ByteBuffer.wrap(((BinaryString) value).toBytes()));
          } else if (value instanceof byte[]) {
            literal.setBinary_val(ByteBuffer.wrap((byte[]) value));
          } else {
            return null;
          }
          break;
        case DECIMAL: {
          Decimal decimal = (Decimal) value;
          literal.setDecimal_unscaled(ByteBuffer.wrap(decimal.toUnscaledBytes()));
          literal.setDecimal_precision(decimal.precision());
          literal.setDecimal_scale(decimal.scale());
          break;
        }
        case DATE:
          literal.setDate_days(((Number) value).intValue());
          break;
        case TIMESTAMP_WITHOUT_TIME_ZONE:
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
          Timestamp ts = (Timestamp) value;
          literal.setTs_millis(ts.getMillisecond());
          literal.setTs_nanos_of_millis(ts.getNanoOfMillisecond());
          break;
        }
        default:
          return null;
      }
    } catch (ClassCastException e) {
      LOG.warn("Failed to pack literal {} for type {}", value, type, e);
      return null;
    }
    return literal;
  }
}
