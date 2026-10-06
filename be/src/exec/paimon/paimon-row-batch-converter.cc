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

#include "exec/paimon/paimon-row-batch-converter.h"

#include <arrow/api.h>

#include "exprs/scalar-expr-evaluator.h"
#include "runtime/collection-value.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/descriptors.h"
#include "runtime/string-value.inline.h"
#include "runtime/timestamp-value.h"
#include "runtime/timestamp-value.inline.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"

#include "common/names.h"

namespace impala {

namespace {

Status FromArrowStatus(const arrow::Status& st) {
  DCHECK(!st.ok());
  if (st.IsOutOfMemory()) {
    return Status::MemLimitExceeded("Paimon writer: " + st.ToString());
  }
  return Status("Paimon writer: failed to build Arrow array: " + st.ToString());
}

#define RETURN_IF_ARROW_ERROR(expr) \
  do { \
    ::arrow::Status _arrow_st = (expr); \
    if (UNLIKELY(!_arrow_st.ok())) return FromArrowStatus(_arrow_st); \
  } while (false)

arrow::TimeUnit::type TimeUnitFromPrecision(int precision) {
  switch (precision) {
    case 0: return arrow::TimeUnit::SECOND;
    case 3: return arrow::TimeUnit::MILLI;
    case 6: return arrow::TimeUnit::MICRO;
    default:
      DCHECK_EQ(precision, 9);
      return arrow::TimeUnit::NANO;
  }
}

using Field = PaimonRowBatchConverter::Field;

/// Returns the slots of the children of a complex value in 'desc', the item tuple of a
/// collection or the tuple of a struct. Like in ComplexValueWriter, the slots are
/// expected in the order of the children: the item of an ARRAY, the key and the value
/// of a MAP, the fields of a STRUCT.
Status GetChildSlots(const Field& field, const TupleDescriptor* desc, int num_children,
    const vector<SlotDescriptor*>** slots) {
  if (desc == nullptr || desc->slots().size() != num_children) {
    return Status(Substitute("Paimon writer: nested values of field '$0' are not "
        "fully materialized", field.name));
  }
  *slots = &desc->slots();
  return Status::OK();
}

} // namespace

PaimonRowBatchConverter::PaimonRowBatchConverter(
    vector<Field> fields, const Timezone* local_tz)
  : fields_(std::move(fields)), local_tz_(local_tz) {
  DCHECK(local_tz_ != nullptr);
}

Status PaimonRowBatchConverter::Init() {
  nodes_.clear();
  arrow_types_.clear();
  nodes_.reserve(fields_.size());
  for (const Field& field : fields_) {
    int node_idx = 0;
    nodes_.emplace_back();
    std::shared_ptr<arrow::DataType> type;
    RETURN_IF_ERROR(InitNode(field, field.type, &node_idx, &nodes_.back(), &type));
    if (!field.nodes.empty() && node_idx != field.nodes.size()) {
      return Status(Substitute("Paimon writer: type of field '$0' does not match the "
          "Paimon type", field.name));
    }
    arrow_types_.push_back(std::move(type));
  }
  return Status::OK();
}

Status PaimonRowBatchConverter::InitNode(const Field& field, const ColumnType& type,
    int* node_idx, Node* node, std::shared_ptr<arrow::DataType>* arrow_type) const {
  node->type = &type;
  if (*node_idx < field.nodes.size()) node->info = field.nodes[*node_idx];
  ++*node_idx;
  node->children.resize(type.children.size());
  vector<std::shared_ptr<arrow::DataType>> child_types(type.children.size());
  for (int i = 0; i < type.children.size(); ++i) {
    RETURN_IF_ERROR(InitNode(field, type.children[i], node_idx, &node->children[i],
        &child_types[i]));
  }
  switch (type.type) {
    case TYPE_BOOLEAN: *arrow_type = arrow::boolean(); break;
    case TYPE_TINYINT: *arrow_type = arrow::int8(); break;
    case TYPE_SMALLINT: *arrow_type = arrow::int16(); break;
    case TYPE_INT: *arrow_type = arrow::int32(); break;
    case TYPE_BIGINT: *arrow_type = arrow::int64(); break;
    case TYPE_FLOAT: *arrow_type = arrow::float32(); break;
    case TYPE_DOUBLE: *arrow_type = arrow::float64(); break;
    case TYPE_STRING:
      *arrow_type = type.IsBinaryType() ? arrow::binary() : arrow::utf8();
      break;
    case TYPE_VARCHAR:
    case TYPE_CHAR:
      *arrow_type = arrow::utf8();
      break;
    case TYPE_DECIMAL:
      *arrow_type = arrow::decimal128(type.precision, type.scale);
      break;
    case TYPE_DATE: *arrow_type = arrow::date32(); break;
    case TYPE_TIMESTAMP: {
      int precision = node->info.timestamp_precision;
      if (precision != 0 && precision != 3 && precision != 6 && precision != 9) {
        return Status(Substitute("Paimon writer: unsupported timestamp precision $0 "
            "of field '$1'", precision, field.name));
      }
      *arrow_type = arrow::timestamp(TimeUnitFromPrecision(precision));
      break;
    }
    case TYPE_ARRAY:
      DCHECK_EQ(child_types.size(), 1);
      *arrow_type = arrow::list(arrow::field("item", child_types[0]));
      break;
    case TYPE_MAP:
      DCHECK_EQ(child_types.size(), 2);
      *arrow_type = std::make_shared<arrow::MapType>(child_types[0], child_types[1]);
      break;
    case TYPE_STRUCT: {
      DCHECK_EQ(child_types.size(), type.field_names.size());
      arrow::FieldVector fields;
      for (int i = 0; i < child_types.size(); ++i) {
        fields.push_back(arrow::field(type.field_names[i], child_types[i]));
      }
      *arrow_type = arrow::struct_(fields);
      break;
    }
    default:
      return Status(Substitute("Paimon writer: unsupported type $0 of field '$1'",
          type.DebugString(), field.name));
  }
  return Status::OK();
}

std::shared_ptr<arrow::DataType> PaimonRowBatchConverter::StructType(
    const vector<int>& field_idxs) const {
  arrow::FieldVector children;
  for (int idx : field_idxs) {
    children.push_back(arrow::field(fields_[idx].name, arrow_types_[idx]));
  }
  return arrow::struct_(children);
}

Status PaimonRowBatchConverter::Convert(const vector<ScalarExprEvaluator*>& evals,
    const vector<TupleRow*>& rows, const vector<int>& field_idxs,
    arrow::MemoryPool* pool, std::shared_ptr<arrow::Array>* out) const {
  arrow::ArrayVector children;
  arrow::FieldVector child_fields;
  for (int idx : field_idxs) {
    std::shared_ptr<arrow::Array> child;
    RETURN_IF_ERROR(ConvertField(idx, evals[fields_[idx].expr_idx], rows, pool,
        &child));
    children.push_back(std::move(child));
    child_fields.push_back(arrow::field(fields_[idx].name, arrow_types_[idx]));
  }
  arrow::Result<std::shared_ptr<arrow::StructArray>> result =
      arrow::StructArray::Make(children, child_fields);
  if (!result.ok()) return FromArrowStatus(result.status());
  *out = std::move(result).ValueUnsafe();
  return Status::OK();
}

Status PaimonRowBatchConverter::ConvertField(int field_idx, ScalarExprEvaluator* eval,
    const vector<TupleRow*>& rows, arrow::MemoryPool* pool,
    std::shared_ptr<arrow::Array>* out) const {
  const Field& field = fields_[field_idx];
  std::unique_ptr<arrow::ArrayBuilder> builder;
  RETURN_IF_ARROW_ERROR(arrow::MakeBuilder(pool, arrow_types_[field_idx], &builder));
  RETURN_IF_ARROW_ERROR(builder->Reserve(rows.size()));
  const Node& node = nodes_[field_idx];
  if (field.type.IsComplexType()) {
    for (TupleRow* row : rows) {
      const Tuple* tuple = nullptr;
      if (field.slot_desc != nullptr) tuple = row->GetTuple(field.tuple_idx);
      if (tuple == nullptr) {
        RETURN_IF_ARROW_ERROR(builder->AppendNull());
      } else {
        RETURN_IF_ERROR(AppendSlot(field, node, tuple, *field.slot_desc,
            builder.get()));
      }
    }
  } else {
    for (TupleRow* row : rows) {
      RETURN_IF_ERROR(AppendValue(field, node, eval->GetValue(row), nullptr,
          builder.get()));
    }
  }
  RETURN_IF_ARROW_ERROR(builder->Finish(out));
  return Status::OK();
}

Status PaimonRowBatchConverter::AppendValue(const Field& field, const Node& node,
    const void* value, const SlotDescriptor* slot_desc,
    arrow::ArrayBuilder* builder) const {
  if (value == nullptr) {
    RETURN_IF_ARROW_ERROR(builder->AppendNull());
    return Status::OK();
  }
  const ColumnType& type = *node.type;
  if (!type.IsComplexType()) return AppendScalar(field, node, value, builder);
  if (slot_desc == nullptr) {
    return Status(Substitute("Paimon writer: missing slot of complex field '$0'",
        field.name));
  }
  const TupleDescriptor* children_desc = slot_desc->children_tuple_descriptor();
  const vector<SlotDescriptor*>* slots;
  switch (type.type) {
    case TYPE_ARRAY: {
      RETURN_IF_ERROR(GetChildSlots(field, children_desc, 1, &slots));
      const SlotDescriptor& item_slot = *(*slots)[0];
      const CollectionValue* coll = reinterpret_cast<const CollectionValue*>(value);
      auto* list_builder = static_cast<arrow::ListBuilder*>(builder);
      RETURN_IF_ARROW_ERROR(list_builder->Append());
      const int item_size = children_desc->byte_size();
      for (int i = 0; i < coll->num_tuples; ++i) {
        const Tuple* item = reinterpret_cast<const Tuple*>(coll->ptr + i * item_size);
        RETURN_IF_ERROR(AppendSlot(field, node.children[0], item, item_slot,
            list_builder->value_builder()));
      }
      break;
    }
    case TYPE_MAP: {
      RETURN_IF_ERROR(GetChildSlots(field, children_desc, 2, &slots));
      const SlotDescriptor& key_slot = *(*slots)[0];
      const SlotDescriptor& value_slot = *(*slots)[1];
      const CollectionValue* coll = reinterpret_cast<const CollectionValue*>(value);
      auto* map_builder = static_cast<arrow::MapBuilder*>(builder);
      RETURN_IF_ARROW_ERROR(map_builder->Append());
      const int item_size = children_desc->byte_size();
      for (int i = 0; i < coll->num_tuples; ++i) {
        const Tuple* item = reinterpret_cast<const Tuple*>(coll->ptr + i * item_size);
        if (item->IsNull(key_slot.null_indicator_offset())) {
          return Status(Substitute("Paimon writer: NULL map key in field '$0' cannot "
              "be written", field.name));
        }
        RETURN_IF_ERROR(AppendSlot(field, node.children[0], item, key_slot,
            map_builder->key_builder()));
        RETURN_IF_ERROR(AppendSlot(field, node.children[1], item, value_slot,
            map_builder->item_builder()));
      }
      break;
    }
    default:
      DCHECK(false) << "Unexpected type " << type.DebugString();
      return Status("Paimon writer: unexpected type " + type.DebugString());
  }
  return Status::OK();
}

Status PaimonRowBatchConverter::AppendSlot(const Field& field, const Node& node,
    const Tuple* tuple, const SlotDescriptor& slot_desc,
    arrow::ArrayBuilder* builder) const {
  if (tuple->IsNull(slot_desc.null_indicator_offset())) {
    RETURN_IF_ARROW_ERROR(builder->AppendNull());
    return Status::OK();
  }
  if (!node.type->IsStructType()) {
    return AppendValue(field, node, tuple->GetSlot(slot_desc.tuple_offset()),
        &slot_desc, builder);
  }
  // The fields of a struct are stored in the tuple holding the struct.
  const int num_children = node.children.size();
  const vector<SlotDescriptor*>* slots;
  RETURN_IF_ERROR(GetChildSlots(field, slot_desc.children_tuple_descriptor(),
      num_children, &slots));
  auto* struct_builder = static_cast<arrow::StructBuilder*>(builder);
  RETURN_IF_ARROW_ERROR(struct_builder->Append());
  for (int i = 0; i < num_children; ++i) {
    RETURN_IF_ERROR(AppendSlot(field, node.children[i], tuple, *(*slots)[i],
        struct_builder->field_builder(i)));
  }
  return Status::OK();
}

Status PaimonRowBatchConverter::AppendScalar(const Field& field, const Node& node,
    const void* value, arrow::ArrayBuilder* builder) const {
  const ColumnType& type = *node.type;
  switch (type.type) {
    case TYPE_BOOLEAN:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::BooleanBuilder*>(builder)->Append(
          *reinterpret_cast<const bool*>(value)));
      break;
    case TYPE_TINYINT:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::Int8Builder*>(builder)->Append(
          *reinterpret_cast<const int8_t*>(value)));
      break;
    case TYPE_SMALLINT:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::Int16Builder*>(builder)->Append(
          *reinterpret_cast<const int16_t*>(value)));
      break;
    case TYPE_INT:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::Int32Builder*>(builder)->Append(
          *reinterpret_cast<const int32_t*>(value)));
      break;
    case TYPE_BIGINT:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::Int64Builder*>(builder)->Append(
          *reinterpret_cast<const int64_t*>(value)));
      break;
    case TYPE_FLOAT:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::FloatBuilder*>(builder)->Append(
          *reinterpret_cast<const float*>(value)));
      break;
    case TYPE_DOUBLE:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::DoubleBuilder*>(builder)->Append(
          *reinterpret_cast<const double*>(value)));
      break;
    case TYPE_STRING:
    case TYPE_VARCHAR: {
      // utf8 and binary share the same builder layout.
      const StringValue* sv = reinterpret_cast<const StringValue*>(value);
      RETURN_IF_ARROW_ERROR(
          static_cast<arrow::BaseBinaryBuilder<arrow::BinaryType>*>(builder)->Append(
              sv->Ptr(), sv->Len()));
      break;
    }
    case TYPE_CHAR:
      RETURN_IF_ARROW_ERROR(static_cast<arrow::StringBuilder*>(builder)->Append(
          reinterpret_cast<const char*>(value), type.len));
      break;
    case TYPE_DECIMAL: {
      __int128_t v;
      switch (type.GetByteSize()) {
        case 4: v = reinterpret_cast<const Decimal4Value*>(value)->value(); break;
        case 8: v = reinterpret_cast<const Decimal8Value*>(value)->value(); break;
        default:
          DCHECK_EQ(type.GetByteSize(), 16);
          v = reinterpret_cast<const Decimal16Value*>(value)->value();
      }
      RETURN_IF_ARROW_ERROR(static_cast<arrow::Decimal128Builder*>(builder)->Append(
          arrow::Decimal128(static_cast<int64_t>(v >> 64), static_cast<uint64_t>(v))));
      break;
    }
    case TYPE_DATE: {
      int32_t days;
      if (!reinterpret_cast<const DateValue*>(value)->ToDaysSinceEpoch(&days)) {
        return Status("Paimon writer: invalid DATE value");
      }
      RETURN_IF_ARROW_ERROR(static_cast<arrow::Date32Builder*>(builder)->Append(days));
      break;
    }
    case TYPE_TIMESTAMP: {
      TimestampValue ts = *reinterpret_cast<const TimestampValue*>(value);
      if (node.info.is_timestamp_ltz) ts.LocalToUtc(*local_tz_);
      int64_t v = 0;
      bool ok = ts.HasDateAndTime();
      if (ok) {
        switch (node.info.timestamp_precision) {
          case 0: {
            time_t secs;
            ok = ts.UtcToUnixTime(&secs);
            v = secs;
            break;
          }
          case 3: ok = ts.FloorUtcToUnixTimeMillis(&v); break;
          case 6: ok = ts.FloorUtcToUnixTimeMicros(&v); break;
          default: ok = ts.UtcToUnixTimeLimitedRangeNanos(&v); break;
        }
      }
      if (!ok) {
        return Status(Substitute("Paimon writer: TIMESTAMP value $0 of field '$1' "
            "cannot be written", ts.ToString(), field.name));
      }
      RETURN_IF_ARROW_ERROR(static_cast<arrow::TimestampBuilder*>(builder)->Append(v));
      break;
    }
    default:
      DCHECK(false) << "Unexpected type " << type.DebugString();
      return Status("Paimon writer: unexpected type " + type.DebugString());
  }
  return Status::OK();
}

} // namespace impala
