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
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/string-value.inline.h"
#include "runtime/timestamp-value.h"
#include "runtime/timestamp-value.inline.h"
#include "runtime/tuple-row.h"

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

/// Appends the values of 'eval' for 'rows' with 'append', which takes the non-null
/// value pointer returned by ScalarExprEvaluator::GetValue().
template <typename BuilderT, typename AppendFn>
Status AppendValues(ScalarExprEvaluator* eval, const vector<TupleRow*>& rows,
    BuilderT* builder, const AppendFn& append) {
  RETURN_IF_ARROW_ERROR(builder->Reserve(rows.size()));
  for (TupleRow* row : rows) {
    void* value = eval->GetValue(row);
    if (value == nullptr) {
      RETURN_IF_ARROW_ERROR(builder->AppendNull());
    } else {
      RETURN_IF_ERROR(append(value));
    }
  }
  return Status::OK();
}

template <typename BuilderT, typename CppT>
Status AppendPrimitive(ScalarExprEvaluator* eval, const vector<TupleRow*>& rows,
    BuilderT* builder) {
  return AppendValues(eval, rows, builder, [builder](void* value) {
    builder->UnsafeAppend(*reinterpret_cast<const CppT*>(value));
    return Status::OK();
  });
}

} // namespace

PaimonRowBatchConverter::PaimonRowBatchConverter(
    vector<Field> fields, const Timezone* local_tz)
  : fields_(std::move(fields)), local_tz_(local_tz) {
  DCHECK(local_tz_ != nullptr);
}

Status PaimonRowBatchConverter::Init() {
  arrow_types_.clear();
  for (const Field& field : fields_) {
    std::shared_ptr<arrow::DataType> type;
    switch (field.type.type) {
      case TYPE_BOOLEAN: type = arrow::boolean(); break;
      case TYPE_TINYINT: type = arrow::int8(); break;
      case TYPE_SMALLINT: type = arrow::int16(); break;
      case TYPE_INT: type = arrow::int32(); break;
      case TYPE_BIGINT: type = arrow::int64(); break;
      case TYPE_FLOAT: type = arrow::float32(); break;
      case TYPE_DOUBLE: type = arrow::float64(); break;
      case TYPE_STRING:
        type = field.type.IsBinaryType() ? arrow::binary() : arrow::utf8();
        break;
      case TYPE_VARCHAR:
      case TYPE_CHAR:
        type = arrow::utf8();
        break;
      case TYPE_DECIMAL:
        type = arrow::decimal128(field.type.precision, field.type.scale);
        break;
      case TYPE_DATE: type = arrow::date32(); break;
      case TYPE_TIMESTAMP: {
        int precision = field.timestamp_precision;
        if (precision != 0 && precision != 3 && precision != 6 && precision != 9) {
          return Status(Substitute("Paimon writer: unsupported timestamp precision $0 "
              "of field '$1'", precision, field.name));
        }
        type = arrow::timestamp(TimeUnitFromPrecision(precision));
        break;
      }
      default:
        return Status(Substitute("Paimon writer: unsupported type $0 of field '$1'",
            field.type.DebugString(), field.name));
    }
    arrow_types_.push_back(std::move(type));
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
  switch (field.type.type) {
    case TYPE_BOOLEAN:
      RETURN_IF_ERROR((AppendPrimitive<arrow::BooleanBuilder, bool>(eval, rows,
          static_cast<arrow::BooleanBuilder*>(builder.get()))));
      break;
    case TYPE_TINYINT:
      RETURN_IF_ERROR((AppendPrimitive<arrow::Int8Builder, int8_t>(eval, rows,
          static_cast<arrow::Int8Builder*>(builder.get()))));
      break;
    case TYPE_SMALLINT:
      RETURN_IF_ERROR((AppendPrimitive<arrow::Int16Builder, int16_t>(eval, rows,
          static_cast<arrow::Int16Builder*>(builder.get()))));
      break;
    case TYPE_INT:
      RETURN_IF_ERROR((AppendPrimitive<arrow::Int32Builder, int32_t>(eval, rows,
          static_cast<arrow::Int32Builder*>(builder.get()))));
      break;
    case TYPE_BIGINT:
      RETURN_IF_ERROR((AppendPrimitive<arrow::Int64Builder, int64_t>(eval, rows,
          static_cast<arrow::Int64Builder*>(builder.get()))));
      break;
    case TYPE_FLOAT:
      RETURN_IF_ERROR((AppendPrimitive<arrow::FloatBuilder, float>(eval, rows,
          static_cast<arrow::FloatBuilder*>(builder.get()))));
      break;
    case TYPE_DOUBLE:
      RETURN_IF_ERROR((AppendPrimitive<arrow::DoubleBuilder, double>(eval, rows,
          static_cast<arrow::DoubleBuilder*>(builder.get()))));
      break;
    case TYPE_STRING:
    case TYPE_VARCHAR: {
      // utf8 and binary share the same builder layout.
      auto* b = static_cast<arrow::BaseBinaryBuilder<arrow::BinaryType>*>(
          builder.get());
      RETURN_IF_ERROR(AppendValues(eval, rows, b, [b](void* value) {
        const StringValue* sv = reinterpret_cast<const StringValue*>(value);
        RETURN_IF_ARROW_ERROR(b->Append(sv->Ptr(), sv->Len()));
        return Status::OK();
      }));
      break;
    }
    case TYPE_CHAR: {
      auto* b = static_cast<arrow::StringBuilder*>(builder.get());
      const int len = field.type.len;
      RETURN_IF_ERROR(AppendValues(eval, rows, b, [b, len](void* value) {
        RETURN_IF_ARROW_ERROR(b->Append(reinterpret_cast<const char*>(value), len));
        return Status::OK();
      }));
      break;
    }
    case TYPE_DECIMAL: {
      auto* b = static_cast<arrow::Decimal128Builder*>(builder.get());
      const int byte_size = field.type.GetByteSize();
      RETURN_IF_ERROR(AppendValues(eval, rows, b,
          [b, byte_size](void* value) {
            __int128_t v;
            switch (byte_size) {
              case 4: v = reinterpret_cast<const Decimal4Value*>(value)->value(); break;
              case 8: v = reinterpret_cast<const Decimal8Value*>(value)->value(); break;
              default:
                DCHECK_EQ(byte_size, 16);
                v = reinterpret_cast<const Decimal16Value*>(value)->value();
            }
            b->UnsafeAppend(arrow::Decimal128(static_cast<int64_t>(v >> 64),
                static_cast<uint64_t>(v)));
            return Status::OK();
          }));
      break;
    }
    case TYPE_DATE: {
      auto* b = static_cast<arrow::Date32Builder*>(builder.get());
      RETURN_IF_ERROR(AppendValues(eval, rows, b, [b](void* value) {
        int32_t days;
        if (!reinterpret_cast<const DateValue*>(value)->ToDaysSinceEpoch(&days)) {
          return Status("Paimon writer: invalid DATE value");
        }
        b->UnsafeAppend(days);
        return Status::OK();
      }));
      break;
    }
    case TYPE_TIMESTAMP: {
      auto* b = static_cast<arrow::TimestampBuilder*>(builder.get());
      const int precision = field.timestamp_precision;
      const bool is_ltz = field.is_timestamp_ltz;
      const Timezone* local_tz = local_tz_;
      const string& name = field.name;
      RETURN_IF_ERROR(AppendValues(eval, rows, b,
          [b, precision, is_ltz, local_tz, &name](void* value) {
            TimestampValue ts = *reinterpret_cast<const TimestampValue*>(value);
            if (is_ltz) ts.LocalToUtc(*local_tz);
            int64_t v = 0;
            bool ok = ts.HasDateAndTime();
            if (ok) {
              switch (precision) {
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
              return Status(Substitute("Paimon writer: TIMESTAMP value $0 of field "
                  "'$1' cannot be written", ts.ToString(), name));
            }
            b->UnsafeAppend(v);
            return Status::OK();
          }));
      break;
    }
    default:
      DCHECK(false) << "Unexpected type " << field.type.DebugString();
      return Status("Paimon writer: unexpected type " + field.type.DebugString());
  }
  RETURN_IF_ARROW_ERROR(builder->Finish(out));
  return Status::OK();
}

} // namespace impala
