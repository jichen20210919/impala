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

#include "exec/paimon/paimon-arrow-batch-reader.h"

#include <algorithm>
#include <cstring>
#include <limits>

#include <arrow/api.h>

#include "gutil/walltime.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/string-value.inline.h"
#include "runtime/timestamp-value.h"
#include "runtime/timestamp-value.inline.h"
#include "runtime/tuple.h"

#include "common/names.h"

namespace impala {

namespace {

/// Calls 'write(slot, row)' for each non-null row in [start_row, start_row + num_rows)
/// and sets the null indicator of the tuples for null rows. 'write' returns false if
/// the value is invalid, in which case this returns false.
template <typename WriteFn>
inline bool ForEachRow(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
    WriteFn write) {
  const NullIndicatorOffset& null_offset = slot_desc.null_indicator_offset();
  const int slot_offset = slot_desc.tuple_offset();
  const bool has_nulls = array.null_count() > 0;
  for (int i = 0; i < num_rows; ++i) {
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
    const int64_t row = start_row + i;
    if (has_nulls && array.IsNull(row)) {
      tuple->SetNull(null_offset);
      continue;
    }
    if (UNLIKELY(!write(tuple->GetSlot(slot_offset), row))) return false;
  }
  return true;
}

/// Stores an unscaled decimal value in a slot of 'type'.
inline bool WriteUnscaledDecimal(__int128_t unscaled, const ColumnType& type,
    void* slot) {
  switch (type.GetByteSize()) {
    case 4:
      *reinterpret_cast<Decimal4Value*>(slot) =
          Decimal4Value(static_cast<int32_t>(unscaled));
      return true;
    case 8:
      *reinterpret_cast<Decimal8Value*>(slot) =
          Decimal8Value(static_cast<int64_t>(unscaled));
      return true;
    case 16:
      *reinterpret_cast<Decimal16Value*>(slot) = Decimal16Value(unscaled);
      return true;
    default:
      return false;
  }
}

/// Decodes a big-endian two's complement integer of 1 to 16 bytes.
inline bool DecodeBigEndianDecimal(const uint8_t* data, int len, __int128_t* result) {
  if (len <= 0 || len > 16) return false;
  // Accumulate in an unsigned type, since shifting a negative value is undefined.
  __uint128_t value = (data[0] & 0x80) ? ~static_cast<__uint128_t>(0) : 0;
  for (int i = 0; i < len; ++i) value = (value << 8) | data[i];
  *result = static_cast<__int128_t>(value);
  return true;
}

/// Returns true if values of Arrow type 'id' can be written to slots of 'type'.
bool IsCompatible(arrow::Type::type id, const ColumnType& type) {
  switch (type.type) {
    case TYPE_BOOLEAN: return id == arrow::Type::BOOL;
    case TYPE_TINYINT: return id == arrow::Type::INT8;
    case TYPE_SMALLINT: return id == arrow::Type::INT16;
    case TYPE_INT: return id == arrow::Type::INT32;
    case TYPE_BIGINT: return id == arrow::Type::INT64;
    case TYPE_FLOAT: return id == arrow::Type::FLOAT;
    case TYPE_DOUBLE: return id == arrow::Type::DOUBLE;
    case TYPE_DATE: return id == arrow::Type::DATE32;
    case TYPE_TIMESTAMP: return id == arrow::Type::TIMESTAMP;
    case TYPE_DECIMAL:
      return id == arrow::Type::DECIMAL128 || id == arrow::Type::BINARY;
    case TYPE_CHAR:
      return id == arrow::Type::STRING || id == arrow::Type::LARGE_STRING;
    case TYPE_STRING:
    case TYPE_VARCHAR:
      return id == arrow::Type::STRING || id == arrow::Type::LARGE_STRING
          || id == arrow::Type::BINARY || id == arrow::Type::LARGE_BINARY;
    default:
      return false;
  }
}

template <typename ArrowArrayT, typename T>
void WriteFixedWidthColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size) {
  const auto* values = static_cast<const ArrowArrayT&>(array).raw_values();
  ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
      [values](void* slot, int64_t row) {
        *reinterpret_cast<T*>(slot) = values[row];
        return true;
      });
}

void WriteBooleanColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size) {
  const auto& bool_array = static_cast<const arrow::BooleanArray&>(array);
  ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
      [&bool_array](void* slot, int64_t row) {
        *reinterpret_cast<bool*>(slot) = bool_array.Value(row);
        return true;
      });
}

void WriteDateColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size) {
  const int32_t* values = static_cast<const arrow::Date32Array&>(array).raw_values();
  ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
      [values](void* slot, int64_t row) {
        // Out of range values become DateValue::INVALID_DAYS_SINCE_EPOCH.
        *reinterpret_cast<int32_t*>(slot) = DateValue(values[row]).Value();
        return true;
      });
}

Status WriteDecimalColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size) {
  const ColumnType& type = slot_desc.type();
  bool ok;
  if (array.type_id() == arrow::Type::DECIMAL128) {
    const auto& decimal_array = static_cast<const arrow::Decimal128Array&>(array);
    ok = ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
        [&decimal_array, &type](void* slot, int64_t row) {
          __int128_t unscaled;
          memcpy(&unscaled, decimal_array.GetValue(row), sizeof(unscaled));
          return WriteUnscaledDecimal(unscaled, type, slot);
        });
  } else {
    const auto& binary_array = static_cast<const arrow::BinaryArray&>(array);
    ok = ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
        [&binary_array, &type](void* slot, int64_t row) {
          int32_t len;
          const uint8_t* data = binary_array.GetValue(row, &len);
          __int128_t unscaled;
          return DecodeBigEndianDecimal(data, len, &unscaled)
              && WriteUnscaledDecimal(unscaled, type, slot);
        });
  }
  if (UNLIKELY(!ok)) {
    return Status(Substitute("Invalid decimal value in Paimon column of type $0",
        type.DebugString()));
  }
  return Status::OK();
}

void WriteTimestampColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
    const Timezone* local_tz) {
  const auto& ts_type = static_cast<const arrow::TimestampType&>(*array.type());
  const Timezone* tz = ts_type.timezone().empty() ? UTCPTR : local_tz;
  const int64_t* values = static_cast<const arrow::TimestampArray&>(array).raw_values();
  switch (ts_type.unit()) {
    case arrow::TimeUnit::SECOND:
      ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
          [values, tz](void* slot, int64_t row) {
            *reinterpret_cast<TimestampValue*>(slot) =
                TimestampValue::FromUnixTime(values[row], tz);
            return true;
          });
      break;
    case arrow::TimeUnit::MILLI:
      ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
          [values, tz](void* slot, int64_t row) {
            *reinterpret_cast<TimestampValue*>(slot) =
                TimestampValue::FromUnixTimeMicros(values[row] * 1000, tz);
            return true;
          });
      break;
    case arrow::TimeUnit::MICRO:
      ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
          [values, tz](void* slot, int64_t row) {
            *reinterpret_cast<TimestampValue*>(slot) =
                TimestampValue::FromUnixTimeMicros(values[row], tz);
            return true;
          });
      break;
    case arrow::TimeUnit::NANO:
      ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
          [values, tz](void* slot, int64_t row) {
            int64_t secs = values[row] / NANOS_PER_SEC;
            int64_t nanos = values[row] % NANOS_PER_SEC;
            if (nanos < 0) {
              nanos += NANOS_PER_SEC;
              --secs;
            }
            *reinterpret_cast<TimestampValue*>(slot) =
                TimestampValue::FromUnixTimeNanos(secs, nanos, tz);
            return true;
          });
      break;
  }
}

/// Writes a STRING, VARCHAR or BINARY column. All values of the slice are copied into
/// 'pool' with a single allocation. VARCHAR values are truncated to the column length.
template <typename BinaryArrayT>
Status WriteStringColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size,
    MemPool* pool) {
  const auto& binary_array = static_cast<const BinaryArrayT&>(array);
  const auto* offsets = binary_array.raw_value_offsets();
  const int64_t begin = offsets[start_row];
  const int64_t total_len = offsets[start_row + num_rows] - begin;
  char* buffer = nullptr;
  if (total_len > 0) {
    buffer = reinterpret_cast<char*>(pool->TryAllocateUnaligned(total_len));
    if (UNLIKELY(buffer == nullptr)) {
      string details = Substitute(
          "Failed to allocate $0 bytes for Paimon string column.", total_len);
      return pool->mem_tracker()->MemLimitExceeded(nullptr, details, total_len);
    }
    memcpy(buffer, binary_array.raw_data() + begin, total_len);
  }
  const ColumnType& type = slot_desc.type();
  const int64_t max_len =
      type.type == TYPE_VARCHAR ? type.len : std::numeric_limits<int>::max();
  bool ok = ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
      [offsets, begin, buffer, max_len](void* slot, int64_t row) {
        int64_t len = std::min<int64_t>(offsets[row + 1] - offsets[row], max_len);
        reinterpret_cast<StringValue*>(slot)->Assign(
            buffer + (offsets[row] - begin), static_cast<int>(len));
        return true;
      });
  DCHECK(ok);
  return Status::OK();
}

/// Writes a CHAR column. The values are stored inline in the tuple, padded with
/// spaces or truncated to the column length.
template <typename StringArrayT>
void WriteCharColumn(const arrow::Array& array, const SlotDescriptor& slot_desc,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, int tuple_size) {
  const auto& string_array = static_cast<const StringArrayT&>(array);
  const int char_len = slot_desc.type().len;
  ForEachRow(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size,
      [&string_array, char_len](void* slot, int64_t row) {
        auto value = string_array.GetView(row);
        int len = std::min<int64_t>(value.size(), char_len);
        char* dst = reinterpret_cast<char*>(slot);
        memcpy(dst, value.data(), len);
        StringValue::PadWithSpaces(dst, char_len, len);
        return true;
      });
}

} // anonymous namespace

PaimonArrowBatchReader::PaimonArrowBatchReader(
    const TupleDescriptor* tuple_desc, const Timezone* local_tz)
  : tuple_desc_(tuple_desc), local_tz_(local_tz) {
  DCHECK(tuple_desc != nullptr);
}

Status PaimonArrowBatchReader::ValidateBatch(const arrow::RecordBatch& batch) const {
  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  if (slots.empty()) return Status::OK();
  if (batch.num_columns() != slots.size()) {
    return Status(Substitute("Paimon batch has $0 columns, expected $1",
        batch.num_columns(), slots.size()));
  }
  for (int i = 0; i < slots.size(); ++i) {
    const ColumnType& type = slots[i]->type();
    const arrow::DataType& arrow_type = *batch.column(i)->type();
    if (!IsCompatible(arrow_type.id(), type)) {
      return Status(Substitute(
          "Paimon column '$0' of Arrow type $1 can't be read into Impala type $2",
          batch.column_name(i), arrow_type.ToString(), type.DebugString()));
    }
    if (arrow_type.id() == arrow::Type::DECIMAL128) {
      const auto& decimal_type = static_cast<const arrow::Decimal128Type&>(arrow_type);
      if (decimal_type.scale() != type.scale
          || decimal_type.precision() > type.precision) {
        return Status(Substitute(
            "Paimon column '$0' of Arrow type $1 doesn't match Impala type $2",
            batch.column_name(i), arrow_type.ToString(), type.DebugString()));
      }
    }
  }
  return Status::OK();
}

Status PaimonArrowBatchReader::Materialize(const arrow::RecordBatch& batch,
    int64_t start_row, int num_rows, uint8_t* tuple_mem, MemPool* pool) const {
  DCHECK_GE(start_row, 0);
  DCHECK_LE(start_row + num_rows, batch.num_rows());
  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  for (int i = 0; i < slots.size(); ++i) {
    RETURN_IF_ERROR(
        WriteColumn(*batch.column(i), *slots[i], start_row, num_rows, tuple_mem, pool));
  }
  return Status::OK();
}

Status PaimonArrowBatchReader::WriteColumn(const arrow::Array& array,
    const SlotDescriptor& slot_desc, int64_t start_row, int num_rows,
    uint8_t* tuple_mem, MemPool* pool) const {
  const int tuple_size = tuple_desc_->byte_size();
  switch (slot_desc.type().type) {
    case TYPE_BOOLEAN:
      WriteBooleanColumn(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_TINYINT:
      WriteFixedWidthColumn<arrow::Int8Array, int8_t>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_SMALLINT:
      WriteFixedWidthColumn<arrow::Int16Array, int16_t>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_INT:
      WriteFixedWidthColumn<arrow::Int32Array, int32_t>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_BIGINT:
      WriteFixedWidthColumn<arrow::Int64Array, int64_t>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_FLOAT:
      WriteFixedWidthColumn<arrow::FloatArray, float>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_DOUBLE:
      WriteFixedWidthColumn<arrow::DoubleArray, double>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_DATE:
      WriteDateColumn(array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      break;
    case TYPE_DECIMAL:
      return WriteDecimalColumn(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
    case TYPE_TIMESTAMP:
      WriteTimestampColumn(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, local_tz_);
      break;
    case TYPE_CHAR:
      if (array.type_id() == arrow::Type::LARGE_STRING) {
        WriteCharColumn<arrow::LargeStringArray>(
            array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      } else {
        WriteCharColumn<arrow::StringArray>(
            array, slot_desc, start_row, num_rows, tuple_mem, tuple_size);
      }
      break;
    case TYPE_STRING:
    case TYPE_VARCHAR:
      if (array.type_id() == arrow::Type::LARGE_STRING
          || array.type_id() == arrow::Type::LARGE_BINARY) {
        return WriteStringColumn<arrow::LargeBinaryArray>(
            array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
      }
      return WriteStringColumn<arrow::BinaryArray>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
    default:
      DCHECK(false) << "Type should have been rejected by ValidateBatch(): "
                    << slot_desc.type().DebugString();
      return Status(Substitute("Unsupported Paimon column type $0",
          slot_desc.type().DebugString()));
  }
  return Status::OK();
}

} // namespace impala
