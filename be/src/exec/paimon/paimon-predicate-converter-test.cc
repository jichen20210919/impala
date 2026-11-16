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

#include <paimon/data/decimal.h>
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
