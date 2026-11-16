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

#include <unordered_map>

#include <boost/algorithm/string/case_conv.hpp>
#include <paimon/data/decimal.h>
#include <paimon/data/timestamp.h>
#include <paimon/defs.h>
#include <paimon/predicate/literal.h>
#include <paimon/predicate/predicate.h>
#include <paimon/predicate/predicate_builder.h>

#include "gen-cpp/PaimonObjects_types.h"

#include "common/names.h"

using paimon::FieldType;
using paimon::Literal;
using paimon::Predicate;
using paimon::PredicateBuilder;

namespace impala {

namespace {

/// Maximum number of bytes of a Paimon decimal unscaled value (int128).
constexpr int MAX_DECIMAL_BYTES = 16;

/// Decodes a big-endian two's complement integer, as written by Java's
/// BigInteger.toByteArray(), into an int128. Returns false if it doesn't fit.
bool DecodeUnscaledDecimal(const string& bytes, __int128_t* value) {
  if (bytes.empty() || bytes.size() > MAX_DECIMAL_BYTES) return false;
  const uint8_t* data = reinterpret_cast<const uint8_t*>(bytes.data());
  __uint128_t result = (data[0] & 0x80) ? ~static_cast<__uint128_t>(0) : 0;
  for (size_t i = 0; i < bytes.size(); ++i) {
    result = (result << 8) | data[i];
  }
  *value = static_cast<__int128_t>(result);
  return true;
}

/// Converts one thrift literal. Returns false if the literal is unsupported. Null
/// literals are unsupported because paimon-cpp rejects them in leaf predicates.
bool ConvertLiteral(const TPaimonLiteral& t_literal, FieldType field_type,
    vector<Literal>* literals) {
  if (static_cast<FieldType>(t_literal.type) != field_type) return false;
  if (t_literal.__isset.is_null && t_literal.is_null) return false;
  switch (t_literal.type) {
    case TPaimonFieldType::BOOLEAN:
      if (!t_literal.__isset.bool_val) return false;
      literals->emplace_back(t_literal.bool_val);
      return true;
    case TPaimonFieldType::TINYINT:
      if (!t_literal.__isset.i64_val) return false;
      literals->emplace_back(static_cast<int8_t>(t_literal.i64_val));
      return true;
    case TPaimonFieldType::SMALLINT:
      if (!t_literal.__isset.i64_val) return false;
      literals->emplace_back(static_cast<int16_t>(t_literal.i64_val));
      return true;
    case TPaimonFieldType::INT:
      if (!t_literal.__isset.i64_val) return false;
      literals->emplace_back(static_cast<int32_t>(t_literal.i64_val));
      return true;
    case TPaimonFieldType::BIGINT:
      if (!t_literal.__isset.i64_val) return false;
      literals->emplace_back(static_cast<int64_t>(t_literal.i64_val));
      return true;
    case TPaimonFieldType::FLOAT:
      if (!t_literal.__isset.double_val) return false;
      literals->emplace_back(static_cast<float>(t_literal.double_val));
      return true;
    case TPaimonFieldType::DOUBLE:
      if (!t_literal.__isset.double_val) return false;
      literals->emplace_back(t_literal.double_val);
      return true;
    case TPaimonFieldType::STRING:
      if (!t_literal.__isset.string_val) return false;
      literals->emplace_back(FieldType::STRING, t_literal.string_val.data(),
          t_literal.string_val.size());
      return true;
    case TPaimonFieldType::BINARY:
      if (!t_literal.__isset.binary_val) return false;
      literals->emplace_back(FieldType::BINARY, t_literal.binary_val.data(),
          t_literal.binary_val.size());
      return true;
    case TPaimonFieldType::DATE:
      if (!t_literal.__isset.date_days) return false;
      literals->emplace_back(FieldType::DATE, t_literal.date_days);
      return true;
    case TPaimonFieldType::TIMESTAMP:
      if (!t_literal.__isset.ts_millis) return false;
      literals->emplace_back(paimon::Timestamp(t_literal.ts_millis,
          t_literal.__isset.ts_nanos_of_millis ? t_literal.ts_nanos_of_millis : 0));
      return true;
    case TPaimonFieldType::DECIMAL: {
      if (!t_literal.__isset.decimal_unscaled || !t_literal.__isset.decimal_precision
          || !t_literal.__isset.decimal_scale) {
        return false;
      }
      if (t_literal.decimal_precision < paimon::Decimal::MIN_PRECISION
          || t_literal.decimal_precision > paimon::Decimal::MAX_PRECISION) {
        return false;
      }
      __int128_t unscaled;
      if (!DecodeUnscaledDecimal(t_literal.decimal_unscaled, &unscaled)) return false;
      literals->emplace_back(paimon::Decimal(
          t_literal.decimal_precision, t_literal.decimal_scale, unscaled));
      return true;
    }
    default:
      return false;
  }
}

/// Walks the flat pre-order node list. Each call to Next() consumes one subtree.
class Converter {
 public:
  Converter(const vector<TPaimonPredicateNode>& nodes,
      const std::unordered_map<string, int32_t>& read_field_index)
    : nodes_(nodes), read_field_index_(read_field_index) {}

  /// Converts the subtree rooted at the next node. Sets '*out' to nullptr when the
  /// subtree can't be pushed down.
  Status Next(shared_ptr<Predicate>* out) {
    if (pos_ >= nodes_.size()) {
      return Status("Malformed Paimon predicate: node list ended early");
    }
    const TPaimonPredicateNode& node = nodes_[pos_++];
    out->reset();
    switch (node.kind) {
      case TPaimonPredicateKind::LEAF:
        if (!node.__isset.leaf || node.num_children != 0) {
          return Status("Malformed Paimon predicate: invalid leaf node");
        }
        ConvertLeaf(node.leaf, out);
        return Status::OK();
      case TPaimonPredicateKind::AND:
      case TPaimonPredicateKind::OR:
      case TPaimonPredicateKind::NOT:
        return ConvertCompound(node, out);
      default:
        return Status("Malformed Paimon predicate: unknown node kind");
    }
  }

  bool AtEnd() const { return pos_ == nodes_.size(); }

 private:
  Status ConvertCompound(const TPaimonPredicateNode& node, shared_ptr<Predicate>* out) {
    if (node.num_children < 1
        || (node.kind == TPaimonPredicateKind::NOT && node.num_children != 1)) {
      return Status("Malformed Paimon predicate: invalid number of children");
    }
    // Always consume every child so that the position stays in sync.
    vector<shared_ptr<Predicate>> children;
    bool all_converted = true;
    for (int i = 0; i < node.num_children; ++i) {
      shared_ptr<Predicate> child;
      RETURN_IF_ERROR(Next(&child));
      if (child == nullptr) {
        all_converted = false;
      } else {
        children.push_back(std::move(child));
      }
    }
    if (node.kind == TPaimonPredicateKind::AND) {
      if (children.empty()) return Status::OK();
      if (children.size() == 1) {
        *out = std::move(children[0]);
        return Status::OK();
      }
      auto result = PredicateBuilder::And(children);
      if (result.ok()) *out = std::move(result).value();
      return Status::OK();
    }
    if (!all_converted) return Status::OK();
    auto result = node.kind == TPaimonPredicateKind::OR ?
        PredicateBuilder::Or(children) :
        PredicateBuilder::Not(children[0]);
    if (result.ok()) *out = std::move(result).value();
    return Status::OK();
  }

  void ConvertLeaf(const TPaimonLeafPredicate& leaf, shared_ptr<Predicate>* out) {
    auto it = read_field_index_.find(boost::algorithm::to_lower_copy(leaf.field_name));
    if (it == read_field_index_.end()) {
      VLOG(2) << "Dropping Paimon predicate on non-projected column " << leaf.field_name;
      return;
    }
    const int32_t index = it->second;
    const string& name = leaf.field_name;
    const FieldType type = static_cast<FieldType>(leaf.field_type);

    vector<Literal> literals;
    if (leaf.__isset.literals) {
      literals.reserve(leaf.literals.size());
      for (const TPaimonLiteral& t_literal : leaf.literals) {
        if (!ConvertLiteral(t_literal, type, &literals)) {
          VLOG(2) << "Dropping Paimon predicate with unsupported literal on " << name;
          return;
        }
      }
    }

    switch (leaf.op) {
      case TPaimonPredicateOp::IS_NULL:
        if (literals.empty()) *out = PredicateBuilder::IsNull(index, name, type);
        return;
      case TPaimonPredicateOp::IS_NOT_NULL:
        if (literals.empty()) *out = PredicateBuilder::IsNotNull(index, name, type);
        return;
      case TPaimonPredicateOp::IN:
        if (!literals.empty()) *out = PredicateBuilder::In(index, name, type, literals);
        return;
      case TPaimonPredicateOp::NOT_IN:
        if (!literals.empty()) {
          *out = PredicateBuilder::NotIn(index, name, type, literals);
        }
        return;
      default:
        break;
    }
    if (literals.size() != 1) return;
    const Literal& literal = literals[0];
    paimon::Result<shared_ptr<Predicate>> result = shared_ptr<Predicate>();
    switch (leaf.op) {
      case TPaimonPredicateOp::EQ:
        *out = PredicateBuilder::Equal(index, name, type, literal);
        return;
      case TPaimonPredicateOp::NE:
        *out = PredicateBuilder::NotEqual(index, name, type, literal);
        return;
      case TPaimonPredicateOp::LT:
        *out = PredicateBuilder::LessThan(index, name, type, literal);
        return;
      case TPaimonPredicateOp::LE:
        *out = PredicateBuilder::LessOrEqual(index, name, type, literal);
        return;
      case TPaimonPredicateOp::GT:
        *out = PredicateBuilder::GreaterThan(index, name, type, literal);
        return;
      case TPaimonPredicateOp::GE:
        *out = PredicateBuilder::GreaterOrEqual(index, name, type, literal);
        return;
      case TPaimonPredicateOp::STARTS_WITH:
        result = PredicateBuilder::StartsWith(index, name, type, literal);
        break;
      case TPaimonPredicateOp::ENDS_WITH:
        result = PredicateBuilder::EndsWith(index, name, type, literal);
        break;
      case TPaimonPredicateOp::CONTAINS:
        result = PredicateBuilder::Contains(index, name, type, literal);
        break;
      case TPaimonPredicateOp::LIKE:
        result = PredicateBuilder::Like(index, name, type, literal);
        break;
      default:
        return;
    }
    if (result.ok()) *out = std::move(result).value();
  }

  const vector<TPaimonPredicateNode>& nodes_;
  const std::unordered_map<string, int32_t>& read_field_index_;
  size_t pos_ = 0;
};

} // namespace

Status PaimonPredicateConverter::Convert(const TPaimonPredicate& t_predicate,
    const vector<string>& read_field_names, shared_ptr<Predicate>* result) {
  result->reset();
  if (t_predicate.nodes.empty()) return Status::OK();
  std::unordered_map<string, int32_t> read_field_index;
  for (int32_t i = 0; i < read_field_names.size(); ++i) {
    read_field_index.emplace(boost::algorithm::to_lower_copy(read_field_names[i]), i);
  }
  Converter converter(t_predicate.nodes, read_field_index);
  RETURN_IF_ERROR(converter.Next(result));
  if (!converter.AtEnd()) {
    result->reset();
    return Status("Malformed Paimon predicate: trailing nodes");
  }
  return Status::OK();
}

} // namespace impala
