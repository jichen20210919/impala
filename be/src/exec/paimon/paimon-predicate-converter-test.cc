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

#include "exec/paimon/paimon-predicate-converter.h"

#include <cmath>
#include <limits>

#include <paimon/data/decimal.h>
#include <paimon/data/timestamp.h>
#include <paimon/defs.h>
#include <paimon/predicate/compound_predicate.h>
#include <paimon/predicate/function.h>
#include <paimon/predicate/leaf_predicate.h>
#include <paimon/predicate/literal.h>
#include <paimon/predicate/predicate.h>

#include "gen-cpp/PaimonObjects_types.h"
#include "testutil/gtest-util.h"

#include "common/names.h"

using paimon::Function;

namespace impala {

namespace {

TPaimonLiteral IntLiteral(int64_t value) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::INT);
  literal.__set_i64_val(value);
  return literal;
}

TPaimonLiteral StringLiteral(const string& value) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::STRING);
  literal.__set_string_val(value);
  return literal;
}

TPaimonLiteral BoolLiteral(bool value) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::BOOLEAN);
  literal.__set_bool_val(value);
  return literal;
}

TPaimonLiteral IntegralLiteral(TPaimonFieldType::type type, int64_t value) {
  TPaimonLiteral literal;
  literal.__set_type(type);
  literal.__set_i64_val(value);
  return literal;
}

TPaimonLiteral FloatingLiteral(TPaimonFieldType::type type, double value) {
  TPaimonLiteral literal;
  literal.__set_type(type);
  literal.__set_double_val(value);
  return literal;
}

TPaimonLiteral DecimalLiteral(const string& unscaled, int32_t precision, int32_t scale) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::DECIMAL);
  literal.__set_decimal_unscaled(unscaled);
  literal.__set_decimal_precision(precision);
  literal.__set_decimal_scale(scale);
  return literal;
}

TPaimonPredicateNode Leaf(TPaimonPredicateOp::type op, int32_t table_index,
    const string& name, TPaimonFieldType::type type,
    const vector<TPaimonLiteral>& literals) {
  TPaimonLeafPredicate leaf;
  leaf.__set_op(op);
  leaf.__set_field_index(table_index);
  leaf.__set_field_name(name);
  leaf.__set_field_type(type);
  if (!literals.empty()) leaf.__set_literals(literals);
  TPaimonPredicateNode node;
  node.__set_kind(TPaimonPredicateKind::LEAF);
  node.__set_num_children(0);
  node.__set_leaf(leaf);
  return node;
}

TPaimonPredicateNode Compound(TPaimonPredicateKind::type kind, int32_t num_children) {
  TPaimonPredicateNode node;
  node.__set_kind(kind);
  node.__set_num_children(num_children);
  return node;
}

TPaimonPredicate Tree(const vector<TPaimonPredicateNode>& nodes) {
  TPaimonPredicate predicate;
  predicate.__set_nodes(nodes);
  return predicate;
}

const paimon::LeafPredicate* AsLeaf(const shared_ptr<paimon::Predicate>& predicate) {
  return dynamic_cast<const paimon::LeafPredicate*>(predicate.get());
}

const paimon::CompoundPredicate* AsCompound(
    const shared_ptr<paimon::Predicate>& predicate) {
  return dynamic_cast<const paimon::CompoundPredicate*>(predicate.get());
}

// Projected columns in read order. The table order differs on purpose.
const vector<string> READ_FIELDS = {"str_col", "int_col"};

} // namespace

TEST(PaimonPredicateConverterTest, LeafIsReindexedToReadSchema) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Leaf(TPaimonPredicateOp::EQ, 5, "Int_Col",
      TPaimonFieldType::INT, {IntLiteral(7)})});
  ASSERT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  EXPECT_EQ(Function::Type::EQUAL, leaf->GetFunction().GetType());
  EXPECT_EQ(1, leaf->FieldIndex());
  EXPECT_EQ("Int_Col", leaf->FieldName());
  ASSERT_EQ(1, leaf->Literals().size());
  EXPECT_EQ(7, leaf->Literals()[0].GetValue<int32_t>());
}

TEST(PaimonPredicateConverterTest, NonProjectedLeafIsDroppedFromAnd) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Compound(TPaimonPredicateKind::AND, 2),
      Leaf(TPaimonPredicateOp::GT, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::IS_NULL, 3, "other_col", TPaimonFieldType::INT, {})});
  ASSERT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  EXPECT_EQ(Function::Type::GREATER_THAN, leaf->GetFunction().GetType());
  EXPECT_EQ(1, leaf->FieldIndex());
}

TEST(PaimonPredicateConverterTest, NonProjectedLeafDropsWholeOr) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Compound(TPaimonPredicateKind::OR, 2),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::EQ, 3, "other_col", TPaimonFieldType::INT,
          {IntLiteral(2)})});
  ASSERT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  EXPECT_TRUE(result == nullptr);
}

TEST(PaimonPredicateConverterTest, NestedAndOr) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Compound(TPaimonPredicateKind::AND, 2),
      Compound(TPaimonPredicateKind::OR, 2),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(2)}),
      Leaf(TPaimonPredicateOp::STARTS_WITH, 1, "str_col", TPaimonFieldType::STRING,
          {StringLiteral("ab")})});
  ASSERT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  const paimon::CompoundPredicate* root = AsCompound(result);
  ASSERT_TRUE(root != nullptr);
  EXPECT_EQ(Function::Type::AND, root->GetFunction().GetType());
  ASSERT_EQ(2, root->Children().size());
  const paimon::CompoundPredicate* left = AsCompound(root->Children()[0]);
  ASSERT_TRUE(left != nullptr);
  EXPECT_EQ(Function::Type::OR, left->GetFunction().GetType());
  const paimon::LeafPredicate* right = AsLeaf(root->Children()[1]);
  ASSERT_TRUE(right != nullptr);
  EXPECT_EQ(Function::Type::STARTS_WITH, right->GetFunction().GetType());
  EXPECT_EQ(0, right->FieldIndex());
}

TEST(PaimonPredicateConverterTest, InList) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Leaf(TPaimonPredicateOp::IN, 0, "int_col",
      TPaimonFieldType::INT, {IntLiteral(1), IntLiteral(2), IntLiteral(3)})});
  ASSERT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  EXPECT_EQ(Function::Type::IN, leaf->GetFunction().GetType());
  EXPECT_EQ(3, leaf->Literals().size());
}

TEST(PaimonPredicateConverterTest, NullOrMismatchedLiteralIsDropped) {
  shared_ptr<paimon::Predicate> result;
  TPaimonLiteral null_literal;
  null_literal.__set_type(TPaimonFieldType::INT);
  null_literal.__set_is_null(true);
  TPaimonPredicate null_tree = Tree({Leaf(TPaimonPredicateOp::EQ, 0, "int_col",
      TPaimonFieldType::INT, {null_literal})});
  ASSERT_OK(PaimonPredicateConverter::Convert(null_tree, READ_FIELDS, &result));
  EXPECT_TRUE(result == nullptr);

  TPaimonPredicate mismatch_tree = Tree({Leaf(TPaimonPredicateOp::EQ, 0, "int_col",
      TPaimonFieldType::INT, {StringLiteral("x")})});
  ASSERT_OK(PaimonPredicateConverter::Convert(mismatch_tree, READ_FIELDS, &result));
  EXPECT_TRUE(result == nullptr);
}

TEST(PaimonPredicateConverterTest, DecimalLiteral) {
  // -12345 as big-endian two's complement: 0xCF 0xC7.
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::DECIMAL);
  literal.__set_decimal_unscaled(string("\xCF\xC7", 2));
  literal.__set_decimal_precision(10);
  literal.__set_decimal_scale(2);
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Leaf(
      TPaimonPredicateOp::LT, 0, "int_col", TPaimonFieldType::DECIMAL, {literal})});
  ASSERT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  paimon::Decimal decimal = leaf->Literals()[0].GetValue<paimon::Decimal>();
  EXPECT_TRUE(decimal.Value() == static_cast<__int128_t>(-12345));
  EXPECT_EQ(10, decimal.Precision());
  EXPECT_EQ(2, decimal.Scale());
}

// Converts a single leaf on 'int_col' (projected at index 1) and returns it.
static shared_ptr<paimon::Predicate> ConvertLeaf(TPaimonPredicateOp::type op,
    TPaimonFieldType::type type, const vector<TPaimonLiteral>& literals) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate tree = Tree({Leaf(op, 0, "int_col", type, literals)});
  EXPECT_OK(PaimonPredicateConverter::Convert(tree, READ_FIELDS, &result));
  return result;
}

TEST(PaimonPredicateConverterTest, BooleanLiteral) {
  auto result = ConvertLeaf(
      TPaimonPredicateOp::EQ, TPaimonFieldType::BOOLEAN, {BoolLiteral(true)});
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  EXPECT_EQ(paimon::FieldType::BOOLEAN, leaf->GetFieldType());
  EXPECT_TRUE(leaf->Literals()[0].GetValue<bool>());
}

TEST(PaimonPredicateConverterTest, IntegralLiterals) {
  auto tiny = ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::TINYINT,
      {IntegralLiteral(TPaimonFieldType::TINYINT, -5)});
  ASSERT_TRUE(AsLeaf(tiny) != nullptr);
  EXPECT_EQ(-5, AsLeaf(tiny)->Literals()[0].GetValue<int8_t>());

  auto small = ConvertLeaf(TPaimonPredicateOp::LE, TPaimonFieldType::SMALLINT,
      {IntegralLiteral(TPaimonFieldType::SMALLINT, 300)});
  ASSERT_TRUE(AsLeaf(small) != nullptr);
  EXPECT_EQ(Function::Type::LESS_OR_EQUAL, AsLeaf(small)->GetFunction().GetType());
  EXPECT_EQ(300, AsLeaf(small)->Literals()[0].GetValue<int16_t>());

  auto big = ConvertLeaf(TPaimonPredicateOp::GE, TPaimonFieldType::BIGINT,
      {IntegralLiteral(TPaimonFieldType::BIGINT, 5000000000LL)});
  ASSERT_TRUE(AsLeaf(big) != nullptr);
  EXPECT_EQ(Function::Type::GREATER_OR_EQUAL, AsLeaf(big)->GetFunction().GetType());
  EXPECT_EQ(5000000000LL, AsLeaf(big)->Literals()[0].GetValue<int64_t>());
}

TEST(PaimonPredicateConverterTest, FloatingPointLiterals) {
  auto flt = ConvertLeaf(TPaimonPredicateOp::NE, TPaimonFieldType::FLOAT,
      {FloatingLiteral(TPaimonFieldType::FLOAT, 2.5)});
  ASSERT_TRUE(AsLeaf(flt) != nullptr);
  EXPECT_EQ(Function::Type::NOT_EQUAL, AsLeaf(flt)->GetFunction().GetType());
  EXPECT_EQ(2.5f, AsLeaf(flt)->Literals()[0].GetValue<float>());

  auto dbl = ConvertLeaf(TPaimonPredicateOp::GT, TPaimonFieldType::DOUBLE,
      {FloatingLiteral(TPaimonFieldType::DOUBLE, 1e300)});
  ASSERT_TRUE(AsLeaf(dbl) != nullptr);
  EXPECT_EQ(1e300, AsLeaf(dbl)->Literals()[0].GetValue<double>());

  // The frontend rewrites float predicates assuming this ordering: -0.0 < 0.0 and NaN
  // sorts after +Infinity.
  const double inf = std::numeric_limits<double>::infinity();
  EXPECT_EQ(-1, paimon::Literal(-0.0).CompareTo(paimon::Literal(0.0)).value());
  EXPECT_EQ(-1, paimon::Literal(-0.0f).CompareTo(paimon::Literal(0.0f)).value());
  EXPECT_EQ(1, paimon::Literal(std::nan("")).CompareTo(paimon::Literal(inf)).value());
  EXPECT_EQ(0, paimon::Literal(std::nan("")).CompareTo(
      paimon::Literal(std::nan(""))).value());
}

TEST(PaimonPredicateConverterTest, DateLiteral) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::DATE);
  literal.__set_date_days(14246);
  auto result = ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::DATE, {literal});
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  EXPECT_EQ(paimon::FieldType::DATE, leaf->GetFieldType());
  EXPECT_EQ(14246, leaf->Literals()[0].GetValue<int32_t>());
}

TEST(PaimonPredicateConverterTest, TimestampLiteral) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::TIMESTAMP);
  literal.__set_ts_millis(1230855180480LL);
  literal.__set_ts_nanos_of_millis(123000);
  auto result =
      ConvertLeaf(TPaimonPredicateOp::LT, TPaimonFieldType::TIMESTAMP, {literal});
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  paimon::Timestamp ts = leaf->Literals()[0].GetValue<paimon::Timestamp>();
  EXPECT_EQ(1230855180480LL, ts.GetMillisecond());
  EXPECT_EQ(123000, ts.GetNanoOfMillisecond());

  // The nanos of millisecond are optional.
  literal.__isset.ts_nanos_of_millis = false;
  result = ConvertLeaf(TPaimonPredicateOp::LT, TPaimonFieldType::TIMESTAMP, {literal});
  ASSERT_TRUE(AsLeaf(result) != nullptr);
  EXPECT_EQ(0, AsLeaf(result)->Literals()[0].GetValue<paimon::Timestamp>()
      .GetNanoOfMillisecond());
}

TEST(PaimonPredicateConverterTest, BinaryLiteral) {
  TPaimonLiteral literal;
  literal.__set_type(TPaimonFieldType::BINARY);
  literal.__set_binary_val(string("\x00\x01\xFF", 3));
  auto result = ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::BINARY, {literal});
  const paimon::LeafPredicate* leaf = AsLeaf(result);
  ASSERT_TRUE(leaf != nullptr);
  EXPECT_EQ(paimon::FieldType::BINARY, leaf->GetFieldType());
  EXPECT_EQ(string("\x00\x01\xFF", 3), leaf->Literals()[0].GetValue<string>());
}

TEST(PaimonPredicateConverterTest, StringOps) {
  struct {
    TPaimonPredicateOp::type op;
    Function::Type type;
  } cases[] = {
    {TPaimonPredicateOp::STARTS_WITH, Function::Type::STARTS_WITH},
    {TPaimonPredicateOp::ENDS_WITH, Function::Type::ENDS_WITH},
    {TPaimonPredicateOp::CONTAINS, Function::Type::CONTAINS},
    {TPaimonPredicateOp::LIKE, Function::Type::LIKE},
  };
  for (const auto& c : cases) {
    auto result =
        ConvertLeaf(c.op, TPaimonFieldType::STRING, {StringLiteral("ab%")});
    const paimon::LeafPredicate* leaf = AsLeaf(result);
    ASSERT_TRUE(leaf != nullptr) << c.op;
    EXPECT_EQ(c.type, leaf->GetFunction().GetType());
    EXPECT_EQ("ab%", leaf->Literals()[0].GetValue<string>());
  }
}

TEST(PaimonPredicateConverterTest, NullAndNotInOps) {
  auto is_not_null = ConvertLeaf(
      TPaimonPredicateOp::IS_NOT_NULL, TPaimonFieldType::STRING, {});
  ASSERT_TRUE(AsLeaf(is_not_null) != nullptr);
  EXPECT_EQ(Function::Type::IS_NOT_NULL, AsLeaf(is_not_null)->GetFunction().GetType());

  auto not_in = ConvertLeaf(TPaimonPredicateOp::NOT_IN, TPaimonFieldType::INT,
      {IntLiteral(1), IntLiteral(2)});
  ASSERT_TRUE(AsLeaf(not_in) != nullptr);
  EXPECT_EQ(Function::Type::NOT_IN, AsLeaf(not_in)->GetFunction().GetType());
  EXPECT_EQ(2, AsLeaf(not_in)->Literals().size());

  // IN needs at least one literal and IS NULL takes none.
  EXPECT_TRUE(ConvertLeaf(TPaimonPredicateOp::IN, TPaimonFieldType::INT, {}) == nullptr);
  EXPECT_TRUE(ConvertLeaf(TPaimonPredicateOp::IS_NULL, TPaimonFieldType::INT,
      {IntLiteral(1)}) == nullptr);
}

TEST(PaimonPredicateConverterTest, NegativeDecimalSignExtension) {
  // -1 is a single 0xFF byte and must sign extend to the full 128 bits.
  auto minus_one = ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::DECIMAL,
      {DecimalLiteral(string("\xFF", 1), 10, 2)});
  ASSERT_TRUE(AsLeaf(minus_one) != nullptr);
  EXPECT_TRUE(AsLeaf(minus_one)->Literals()[0].GetValue<paimon::Decimal>().Value()
      == static_cast<__int128_t>(-1));

  // 128 needs a leading zero byte to stay positive: 0x00 0x80.
  auto positive = ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::DECIMAL,
      {DecimalLiteral(string("\x00\x80", 2), 10, 2)});
  ASSERT_TRUE(AsLeaf(positive) != nullptr);
  EXPECT_TRUE(AsLeaf(positive)->Literals()[0].GetValue<paimon::Decimal>().Value()
      == static_cast<__int128_t>(128));
}

TEST(PaimonPredicateConverterTest, InvalidDecimalIsDropped) {
  // More than 16 unscaled bytes, an empty value and an out of range precision.
  EXPECT_TRUE(ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::DECIMAL,
      {DecimalLiteral(string(17, '\x01'), 38, 2)}) == nullptr);
  EXPECT_TRUE(ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::DECIMAL,
      {DecimalLiteral("", 10, 2)}) == nullptr);
  EXPECT_TRUE(ConvertLeaf(TPaimonPredicateOp::EQ, TPaimonFieldType::DECIMAL,
      {DecimalLiteral(string("\x01", 1), 39, 2)}) == nullptr);
}

TEST(PaimonPredicateConverterTest, NotNode) {
  shared_ptr<paimon::Predicate> result;
  // NOT(int_col = 1) is rewritten by paimon-cpp to int_col != 1.
  TPaimonPredicate eq_tree = Tree({Compound(TPaimonPredicateKind::NOT, 1),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)})});
  ASSERT_OK(PaimonPredicateConverter::Convert(eq_tree, READ_FIELDS, &result));
  ASSERT_TRUE(AsLeaf(result) != nullptr);
  EXPECT_EQ(Function::Type::NOT_EQUAL, AsLeaf(result)->GetFunction().GetType());

  // paimon-cpp cannot negate string functions, so the predicate is dropped rather
  // than failing the scan.
  TPaimonPredicate like_tree = Tree({Compound(TPaimonPredicateKind::NOT, 1),
      Leaf(TPaimonPredicateOp::STARTS_WITH, 1, "str_col", TPaimonFieldType::STRING,
          {StringLiteral("ab")})});
  ASSERT_OK(PaimonPredicateConverter::Convert(like_tree, READ_FIELDS, &result));
  EXPECT_TRUE(result == nullptr);
}

TEST(PaimonPredicateConverterTest, NotOverPartialAndIsDropped) {
  shared_ptr<paimon::Predicate> result;
  // NOT(int_col = 1 AND other_col = 2): other_col isn't projected, so the AND is
  // weakened to int_col = 1. Negating that would be stronger than the original, so
  // the whole NOT must be dropped.
  TPaimonPredicate partial_and = Tree({Compound(TPaimonPredicateKind::NOT, 1),
      Compound(TPaimonPredicateKind::AND, 2),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::EQ, 3, "other_col", TPaimonFieldType::INT,
          {IntLiteral(2)})});
  ASSERT_OK(PaimonPredicateConverter::Convert(partial_and, READ_FIELDS, &result));
  EXPECT_TRUE(result == nullptr);

  // A fully converted AND under NOT is kept.
  TPaimonPredicate full_and = Tree({Compound(TPaimonPredicateKind::NOT, 1),
      Compound(TPaimonPredicateKind::AND, 2),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::EQ, 1, "str_col", TPaimonFieldType::STRING,
          {StringLiteral("a")})});
  ASSERT_OK(PaimonPredicateConverter::Convert(full_and, READ_FIELDS, &result));
  EXPECT_TRUE(result != nullptr);

  // An AND that was weakened inside an OR only weakens the OR. It is still kept,
  // but NOT over that OR is dropped.
  TPaimonPredicate or_of_partial_and = Tree({Compound(TPaimonPredicateKind::OR, 2),
      Compound(TPaimonPredicateKind::AND, 2),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::EQ, 3, "other_col", TPaimonFieldType::INT,
          {IntLiteral(2)}),
      Leaf(TPaimonPredicateOp::EQ, 1, "str_col", TPaimonFieldType::STRING,
          {StringLiteral("a")})});
  ASSERT_OK(
      PaimonPredicateConverter::Convert(or_of_partial_and, READ_FIELDS, &result));
  EXPECT_TRUE(AsCompound(result) != nullptr);

  TPaimonPredicate not_or_of_partial_and = Tree({Compound(TPaimonPredicateKind::NOT, 1),
      Compound(TPaimonPredicateKind::OR, 2),
      Compound(TPaimonPredicateKind::AND, 2),
      Leaf(TPaimonPredicateOp::EQ, 0, "int_col", TPaimonFieldType::INT,
          {IntLiteral(1)}),
      Leaf(TPaimonPredicateOp::EQ, 3, "other_col", TPaimonFieldType::INT,
          {IntLiteral(2)}),
      Leaf(TPaimonPredicateOp::EQ, 1, "str_col", TPaimonFieldType::STRING,
          {StringLiteral("a")})});
  ASSERT_OK(PaimonPredicateConverter::Convert(
      not_or_of_partial_and, READ_FIELDS, &result));
  EXPECT_TRUE(result == nullptr);
}

TEST(PaimonPredicateConverterTest, MalformedTreeReturnsError) {
  shared_ptr<paimon::Predicate> result;
  TPaimonPredicate missing_child = Tree({Compound(TPaimonPredicateKind::AND, 2),
      Leaf(TPaimonPredicateOp::IS_NULL, 0, "int_col", TPaimonFieldType::INT, {})});
  EXPECT_FALSE(
      PaimonPredicateConverter::Convert(missing_child, READ_FIELDS, &result).ok());

  TPaimonPredicate trailing = Tree({
      Leaf(TPaimonPredicateOp::IS_NULL, 0, "int_col", TPaimonFieldType::INT, {}),
      Leaf(TPaimonPredicateOp::IS_NULL, 0, "int_col", TPaimonFieldType::INT, {})});
  EXPECT_FALSE(PaimonPredicateConverter::Convert(trailing, READ_FIELDS, &result).ok());
}

} // namespace impala
