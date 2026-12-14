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

#include "exec/arrow-converter.h"

#include <type_traits>
#include <unordered_map>

#include <arrow/api.h>
#include <arrow/array/array_base.h>
#include <arrow/array/array_binary.h>
#include <arrow/c/bridge.h>
#include <arrow/type_fwd.h>
#include <arrow/util/bitmap_ops.h>

#include <functional>

#include "exec/parquet/parquet-common.h"
#include "gen-cpp/CatalogObjects_types.h"
#include "gutil/strings/substitute.h"
#include "runtime/collection-value.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/descriptors.h"
#include "runtime/mem-tracker.h"
#include "runtime/row-batch.h"
#include "runtime/runtime-state.h"
#include "runtime/smallable-string.h"
#include "runtime/string-value.inline.h"
#include "runtime/timestamp-value.h"
#include "runtime/tuple.h"
#include "runtime/tuple-row.h"
#include "util/bit-util.h"
#include "util/error-util.h"

using strings::Substitute;

namespace impala {
static const std::string ERROR_ARROW_IMPALA_TYPE_MISMATCH =
    "Mismatching types between Arrow and Impala.";

// Class that converts arrow arrays of a single column into the slots of a batch of
// tuples, or into a list of raw value pointers. A writer can be reused for multiple
// arrays, see SetArray().
// It is assumed that memory for the tuples are contiguously allocated at tuple_mem
// with tuple_size offset.
class SlotWriter {
public:
  virtual ~SlotWriter() = default;

  // Must be called before writing the values of 'array'. Returns an error if 'array'
  // does not match the Impala type.
  virtual Status SetArray(const arrow::Array* array) = 0;

  // Write values into the slots of a batch of tuples.
  virtual Status WriteSlotBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool, RuntimeState* state) = 0;

  // Write values into an array of raw value pointers. The value of 'start_row_idx' is
  // written to the beginning of 'raw_values' and 'value_buffer'.
  virtual Status WriteRawValueBatch(void** raw_values, uint8_t* value_buffer,
      int byte_size, int start_row_idx, int end_row_idx, MemPool* mem_pool,
      RuntimeState* state) = 0;
};

template<typename FinalType>
class SlotWriterImpl : public SlotWriter {
public:
  explicit SlotWriterImpl(const SlotDescriptor* slot_desc) : slot_desc_(slot_desc) {}

  Status SetArray(const arrow::Array* array) override {
    arrow_array_ = array;
    return static_cast<FinalType*>(this)->InitArray();
  }

  template<bool NULLABLE_SLOT>
  Status WriteSlotBatchImpl(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool, RuntimeState* state) {
    NullIndicatorOffset null_indicator_offset = slot_desc_->null_indicator_offset();
    int tuple_offset = slot_desc_->tuple_offset();

    for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
      Tuple* tuple = reinterpret_cast<Tuple*>(
          tuple_mem + (row_idx - start_row_idx) * tuple_size);
      if constexpr (NULLABLE_SLOT) {
        // Set null flag if value is null.
        // Note that if value is not null, flag doesn't have to be cleared, since all
        // tuple slot null flags are cleared at the start of the conversion.
        if (arrow_array_->IsNull(row_idx)) {
          tuple->SetNull(null_indicator_offset);
          continue;
        }
      } else {
        DCHECK(!arrow_array_->IsNull(row_idx));
      }

      void* slot = tuple->GetSlot(tuple_offset);
      bool is_valid = true;
      RETURN_IF_ERROR(static_cast<FinalType*>(this)->WriteSlotInternal(
          row_idx, slot, mem_pool, &is_valid));
      if (UNLIKELY(!is_valid)) {
        RETURN_IF_ERROR(HandleInvalidValue(row_idx, state));
        tuple->SetNull(null_indicator_offset);
      }
    }
    return Status::OK();
  }

  virtual Status WriteSlotBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool, RuntimeState* state) override {
    DCHECK(slot_desc_ != nullptr);
    DCHECK(arrow_array_ != nullptr);
    if (NullCountInRange(start_row_idx, end_row_idx) == 0) {
      return WriteSlotBatchImpl<false>(
          tuple_mem, tuple_size, start_row_idx, end_row_idx, mem_pool, state);
    }
    if (UNLIKELY(!slot_desc_->is_nullable())) {
      return Status("Arrow array contains null values for a non-nullable slot.");
    }
    return WriteSlotBatchImpl<true>(
        tuple_mem, tuple_size, start_row_idx, end_row_idx, mem_pool, state);
  }

  virtual Status WriteRawValueBatch(void** raw_values, uint8_t* value_buffer,
      int byte_size, int start_row_idx, int end_row_idx, MemPool* mem_pool,
      RuntimeState* state) override {
    DCHECK(arrow_array_ != nullptr);
    for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
      int out_idx = row_idx - start_row_idx;
      if (arrow_array_->IsNull(row_idx)) {
        raw_values[out_idx] = nullptr;
        continue;
      }

      void* slot = value_buffer + out_idx * byte_size;
      raw_values[out_idx] = slot;
      bool is_valid = true;
      RETURN_IF_ERROR(static_cast<FinalType*>(this)->WriteSlotInternal(
          row_idx, slot, mem_pool, &is_valid));
      if (UNLIKELY(!is_valid)) {
        RETURN_IF_ERROR(HandleInvalidValue(row_idx, state));
        raw_values[out_idx] = nullptr;
      }
    }

    return Status::OK();
  }

  // Overridden by writers that can encounter values Impala cannot represent.
  std::string InvalidValueMessage(int row_idx) const {
    DCHECK(false);
    return Substitute("Arrow array contains an invalid value in row $0.", row_idx);
  }

protected:
  // Casts 'arrow_array_' to the array type expected by the writer.
  template<typename ArrowArrayType>
  Status CastArray(const ArrowArrayType** result) const {
    *result = dynamic_cast<const ArrowArrayType*>(arrow_array_);
    if (UNLIKELY(*result == nullptr)) return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
    return Status::OK();
  }

  int64_t NullCountInRange(int start_row_idx, int end_row_idx) const {
    if (arrow_array_->null_count() == 0) return 0;
    const uint8_t* null_bitmap = arrow_array_->null_bitmap_data();
    // Arrays without a validity bitmap but with nulls (NullArray) are all null.
    if (null_bitmap == nullptr) return arrow_array_->null_count();
    int64_t num_rows = end_row_idx - start_row_idx;
    return num_rows - arrow::internal::CountSetBits(
        null_bitmap, arrow_array_->offset() + start_row_idx, num_rows);
  }

  // Called for values that are valid in Arrow but out of Impala's range, e.g. timestamps
  // before 1400. Like the Parquet scanner, these are converted to NULL with a warning,
  // or fail the query if abort_on_error is set. Unlike the Parquet scanner, which keeps
  // the invalid value in non-nullable slots, this returns an error for them.
  Status HandleInvalidValue(int row_idx, RuntimeState* state) {
    std::string msg = static_cast<FinalType*>(this)->InvalidValueMessage(row_idx);
    if (slot_desc_ != nullptr && !slot_desc_->is_nullable()) {
      return Status(Substitute("$0 It cannot be converted to NULL, because the slot is "
          "not nullable.", msg));
    }
    return state->LogOrReturnError(ErrorMsg(TErrorCode::GENERAL, msg));
  }

  const arrow::Array* arrow_array_ = nullptr;
  // Only used when converting to tuples, nullptr when converting to raw values.
  const SlotDescriptor* slot_desc_;
};

template<class Type, class ArrowArrayType>
class BaseSlotWriter : public SlotWriterImpl<BaseSlotWriter<Type, ArrowArrayType>> {
public:
  explicit BaseSlotWriter(const SlotDescriptor* slot_desc) :
      SlotWriterImpl<BaseSlotWriter<Type, ArrowArrayType>>(slot_desc) {
  }

  Status InitArray() { return this->CastArray(&derived_array_); }

  // Non-null ranges skip per-row null checks and Value() call overhead. Numerics copy
  // from Arrow's contiguous values buffer into strided tuple slots; bools unpack bits.
  Status WriteSlotBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool, RuntimeState* state) override {
    DCHECK(this->slot_desc_ != nullptr);
    DCHECK(this->arrow_array_ != nullptr);
    DCHECK(derived_array_ != nullptr);
    if (this->NullCountInRange(start_row_idx, end_row_idx) == 0) {
      return WriteDenseNonNullBatch(tuple_mem, tuple_size, start_row_idx, end_row_idx);
    }
    if (UNLIKELY(!this->slot_desc_->is_nullable())) {
      return Status("Arrow array contains null values for a non-nullable slot.");
    }
    return this->template WriteSlotBatchImpl<true>(
        tuple_mem, tuple_size, start_row_idx, end_row_idx, mem_pool, state);
  }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    Type value = derived_array_->Value(row_idx);
    *reinterpret_cast<Type*>(slot) = value;
    return Status::OK();
  }
private:
  Status WriteDenseNonNullBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx) {
    const int tuple_offset = this->slot_desc_->tuple_offset();
    const int num_rows = end_row_idx - start_row_idx;
    if constexpr (std::is_same_v<ArrowArrayType, arrow::BooleanArray>) {
      for (int i = 0; i < num_rows; ++i) {
        *reinterpret_cast<bool*>(tuple_mem + i * tuple_size + tuple_offset) =
            derived_array_->Value(start_row_idx + i);
      }
    } else {
      // PrimitiveArray::raw_values() is already adjusted for the array's offset, so
      // index 'start_row_idx' is relative to this array (including slices).
      const Type* src = derived_array_->raw_values() + start_row_idx;
      for (int i = 0; i < num_rows; ++i) {
        *reinterpret_cast<Type*>(tuple_mem + i * tuple_size + tuple_offset) = src[i];
      }
    }
    return Status::OK();
  }

  const ArrowArrayType* derived_array_ = nullptr;
};

class DateSlotWriter : public SlotWriterImpl<DateSlotWriter> {
public:
  explicit DateSlotWriter(const SlotDescriptor* slot_desc) :
      SlotWriterImpl<DateSlotWriter>(slot_desc) {
  }

  Status InitArray() { return CastArray(&date_array_); }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    DateValue result(date_array_->Value(row_idx));
    if (UNLIKELY(!result.IsValid())) {
      *is_valid = false;
      return Status::OK();
    }
    *reinterpret_cast<DateValue*>(slot) = result;
    return Status::OK();
  }

  std::string InvalidValueMessage(int row_idx) const {
    return Substitute("Arrow array contains an out of range date in row $0. The valid "
        "date range is 0001-01-01..9999-12-31.", row_idx);
  }

private:
  const arrow::Date32Array* date_array_ = nullptr;
};

// Reads Decimal128 and Decimal256 arrays. Their values are little-endian two's complement
// unscaled integers, so the low bytes are the Impala value if the precision fits.
template<typename Type>
class DecimalSlotWriter : public SlotWriterImpl<DecimalSlotWriter<Type>> {
public:
  DecimalSlotWriter(const SlotDescriptor* slot_desc, const ColumnType& type) :
      SlotWriterImpl<DecimalSlotWriter<Type>>(slot_desc), type_(type) {
  }

  Status InitArray() {
    RETURN_IF_ERROR(this->CastArray(&decimal_array_));
    // Both decimal arrays derive from FixedSizeBinaryArray, so the cast is not enough.
    arrow::Type::type type_id = decimal_array_->type_id();
    if (UNLIKELY(type_id != arrow::Type::DECIMAL128
        && type_id != arrow::Type::DECIMAL256)) {
      return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
    }
    const auto& arrow_type =
        static_cast<const arrow::DecimalType&>(*decimal_array_->type());
    // Impala values have the scale of the slot, and at most its precision.
    if (UNLIKELY(arrow_type.scale() != type_.scale
        || arrow_type.precision() > type_.precision)) {
      return Status(Substitute("$0 $1 cannot be converted to $2.",
          ERROR_ARROW_IMPALA_TYPE_MISMATCH, arrow_type.ToString(), type_.DebugString()));
    }
    return Status::OK();
  }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    memcpy(slot, decimal_array_->GetValue(row_idx), sizeof(Type));
    return Status::OK();
  }

private:
  const ColumnType type_;
  const arrow::FixedSizeBinaryArray* decimal_array_ = nullptr;
};

class TimestampSlotWriter : public SlotWriterImpl<TimestampSlotWriter> {
public:
  TimestampSlotWriter(const SlotDescriptor* slot_desc, const Timezone* local_timezone) :
      SlotWriterImpl<TimestampSlotWriter>(slot_desc),
      local_timezone_(local_timezone) {
  }

  // The time unit and time zone are read from each array, as they may differ.
  Status InitArray() {
    RETURN_IF_ERROR(CastArray(&timestamp_array_));
    const auto& type =
        static_cast<const arrow::TimestampType&>(*timestamp_array_->type());
    time_unit_ = type.unit();
    timezone_ = type.timezone().empty() ? UTCPTR : local_timezone_;
    return Status::OK();
  }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    int64_t value = timestamp_array_->Value(row_idx);
    TimestampValue timestamp_value;
    switch (time_unit_) {
      case ::arrow::TimeUnit::NANO:
        timestamp_value = TimestampValue::FromUnixTimeNanos(value / NANOS_PER_SEC,
            value % NANOS_PER_SEC, timezone_);
        break;
      case ::arrow::TimeUnit::MICRO:
        timestamp_value = TimestampValue::FromUnixTimeMicros(value, timezone_);
        break;
      case ::arrow::TimeUnit::MILLI:
        timestamp_value = TimestampValue::FromUnixTimeNanos(value / MILLIS_PER_SEC,
            (value % MILLIS_PER_SEC) * (NANOS_PER_SEC / MILLIS_PER_SEC), timezone_);
        break;
      case ::arrow::TimeUnit::SECOND:
        timestamp_value = TimestampValue::FromUnixTime(value, timezone_);
        break;
      default:
        DCHECK(false) << "Invalid arrow time unit: " << (int)time_unit_;
    }

    if (UNLIKELY(!TimestampValue::IsValidDate(timestamp_value.date())
        || !TimestampValue::IsValidTime(timestamp_value.time()))) {
      *is_valid = false;
      return Status::OK();
    }
    *reinterpret_cast<TimestampValue*>(slot) = timestamp_value;

    return Status::OK();
  }

  std::string InvalidValueMessage(int row_idx) const {
    return Substitute("Arrow array contains an out of range timestamp in row $0. The "
        "valid date range is 1400-01-01..9999-12-31.", row_idx);
  }

private:
  const Timezone* local_timezone_;
  const arrow::TimestampArray* timestamp_array_ = nullptr;
  // Arrow timestamps without a time zone are not converted to local time.
  const Timezone* timezone_ = nullptr;
  arrow::TimeUnit::type time_unit_ = arrow::TimeUnit::SECOND;
};

template<typename ArrowArrayType>
class StringSlotWriter :
    public SlotWriterImpl<StringSlotWriter<ArrowArrayType>> {
public:
  // 'max_len' is the VARCHAR length, or -1 if values are not truncated.
  // When 'zero_copy' is true, long strings Assign into Arrow buffers; the caller must
  // deep-copy survivors before releasing the batch.
  StringSlotWriter(const SlotDescriptor* slot_desc, int max_len, RuntimeState* state,
      bool zero_copy) :
      SlotWriterImpl<StringSlotWriter<ArrowArrayType>>(slot_desc),
      max_len_(max_len),
      state_(state),
      zero_copy_(zero_copy) {
  }

  Status InitArray() { return this->CastArray(&string_array_); }

  // Bulk-allocate bytes for all non-smallified strings in the batch, then memcpy once
  // per value into that buffer. Avoids a MemPool round-trip per long string. With
  // zero_copy_, long strings point into Arrow instead.
  Status WriteSlotBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool, RuntimeState* state) override {
    DCHECK(this->slot_desc_ != nullptr);
    DCHECK(this->arrow_array_ != nullptr);
    DCHECK(string_array_ != nullptr);
    if (this->NullCountInRange(start_row_idx, end_row_idx) == 0) {
      return WriteStringSlotBatch<false>(
          tuple_mem, tuple_size, start_row_idx, end_row_idx, mem_pool);
    }
    if (UNLIKELY(!this->slot_desc_->is_nullable())) {
      return Status("Arrow array contains null values for a non-nullable slot.");
    }
    return WriteStringSlotBatch<true>(
        tuple_mem, tuple_size, start_row_idx, end_row_idx, mem_pool);
  }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    std::string_view v = GetTruncatedValue(row_idx);
    StringValue* string_value = reinterpret_cast<StringValue*>(slot);
    string_value->Assign(const_cast<char*>(v.data()), v.size());
    if (string_value->Smallify()) {
      return Status::OK();
    }
    if (zero_copy_) return Status::OK();

    uint32_t buffer_size = v.size();
    char* buffer = reinterpret_cast<char*>(mem_pool->TryAllocateUnaligned(buffer_size));
    if (UNLIKELY(buffer == nullptr)) {
      string details = strings::Substitute(
          "Failed to allocate $0 bytes for StringSlotWriter.", buffer_size);
      return mem_pool->mem_tracker()->MemLimitExceeded(
          state_, details, buffer_size);
    }

    memcpy(buffer, v.data(), buffer_size);
    string_value->Assign(buffer, buffer_size);

    return Status::OK();
  }

private:
  std::string_view GetTruncatedValue(int row_idx) const {
    std::string_view v = string_array_->Value(row_idx);
    // TODO: This truncates in bytes, not in UTF-8 characters. See IMPALA-5675.
    if (max_len_ >= 0) v = v.substr(0, max_len_);
    return v;
  }

  template <bool NULLABLE_SLOT>
  Status WriteStringSlotBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool) {
    NullIndicatorOffset null_indicator_offset = this->slot_desc_->null_indicator_offset();
    int tuple_offset = this->slot_desc_->tuple_offset();

    if (zero_copy_) {
      for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
        Tuple* tuple = reinterpret_cast<Tuple*>(
            tuple_mem + (row_idx - start_row_idx) * tuple_size);
        if constexpr (NULLABLE_SLOT) {
          if (string_array_->IsNull(row_idx)) {
            tuple->SetNull(null_indicator_offset);
            continue;
          }
        } else {
          DCHECK(!string_array_->IsNull(row_idx));
        }
        std::string_view v = GetTruncatedValue(row_idx);
        StringValue* string_value =
            reinterpret_cast<StringValue*>(tuple->GetSlot(tuple_offset));
        string_value->Assign(const_cast<char*>(v.data()), v.size());
        // Always call Smallify(); DCHECK alone is a no-op in NDEBUG builds.
        if (v.size() <= SmallableString::SMALL_LIMIT) {
          bool smallified = string_value->Smallify();
          DCHECK(smallified);
          (void)smallified;
        }
      }
      return Status::OK();
    }

    // Pass 1: total bytes needed for strings that do not fit in SmallableString.
    int64_t bulk_bytes = 0;
    for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
      if constexpr (NULLABLE_SLOT) {
        if (string_array_->IsNull(row_idx)) continue;
      } else {
        DCHECK(!string_array_->IsNull(row_idx));
      }
      std::string_view v = GetTruncatedValue(row_idx);
      if (v.size() > SmallableString::SMALL_LIMIT) {
        bulk_bytes += static_cast<int64_t>(v.size());
      }
    }

    char* bulk = nullptr;
    if (bulk_bytes > 0) {
      bulk = reinterpret_cast<char*>(mem_pool->TryAllocateUnaligned(bulk_bytes));
      if (UNLIKELY(bulk == nullptr)) {
        string details = strings::Substitute(
            "Failed to allocate $0 bytes for StringSlotWriter.", bulk_bytes);
        return mem_pool->mem_tracker()->MemLimitExceeded(state_, details, bulk_bytes);
      }
    }
    char* bulk_ptr = bulk;

    // Pass 2: materialize slots; long strings copy into 'bulk'.
    for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
      Tuple* tuple = reinterpret_cast<Tuple*>(
          tuple_mem + (row_idx - start_row_idx) * tuple_size);
      if constexpr (NULLABLE_SLOT) {
        if (string_array_->IsNull(row_idx)) {
          tuple->SetNull(null_indicator_offset);
          continue;
        }
      }

      std::string_view v = GetTruncatedValue(row_idx);
      StringValue* string_value =
          reinterpret_cast<StringValue*>(tuple->GetSlot(tuple_offset));
      if (v.size() <= SmallableString::SMALL_LIMIT) {
        string_value->Assign(const_cast<char*>(v.data()), v.size());
        // Always call Smallify(); DCHECK alone is a no-op in NDEBUG builds.
        bool smallified = string_value->Smallify();
        DCHECK(smallified);
        (void)smallified;
      } else {
        DCHECK(bulk_ptr != nullptr);
        memcpy(bulk_ptr, v.data(), v.size());
        string_value->Assign(bulk_ptr, v.size());
        bulk_ptr += v.size();
      }
    }
    // Avoid nullptr subtraction when every value was null or smallified.
    if (bulk_bytes > 0) {
      DCHECK_EQ(bulk_ptr - bulk, bulk_bytes);
    } else {
      DCHECK(bulk == nullptr);
    }
    return Status::OK();
  }

  const ArrowArrayType* string_array_ = nullptr;
  const int max_len_;
  RuntimeState* state_;
  const bool zero_copy_;
};

class CharSlotWriter : public SlotWriterImpl<CharSlotWriter> {
public:
  CharSlotWriter(const SlotDescriptor* slot_desc, int len) :
      SlotWriterImpl<CharSlotWriter>(slot_desc), dst_len_(len) {
  }

  Status InitArray() { return CastArray(&string_array_); }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    std::string_view v = string_array_->Value(row_idx);

    int src_len = v.size();
    int unpadded_len = std::min<int>(dst_len_, src_len);
    // Copy the bytes to the RowBatch.
    char* dst_char = reinterpret_cast<char*>(slot);
    memcpy(dst_char, v.data(), unpadded_len);
    StringValue::PadWithSpaces(dst_char, dst_len_, unpadded_len);
    return Status::OK();
  }

private:
  const arrow::StringArray* string_array_ = nullptr;
  int dst_len_;
};

// Allocates the item tuples of a collection from 'mem_pool' and clears them.
Status AllocateCollection(const TupleDescriptor* item_tuple_desc, int num_tuples,
    const char* name, MemPool* mem_pool, RuntimeState* state,
    CollectionValue* collection_value) {
  collection_value->num_tuples = num_tuples;
  if (num_tuples == 0) {
    collection_value->ptr = nullptr;
    return Status::OK();
  }
  int64_t buffer_size = static_cast<int64_t>(num_tuples) * item_tuple_desc->byte_size();
  collection_value->ptr = mem_pool->TryAllocate(buffer_size);
  if (UNLIKELY(collection_value->ptr == nullptr)) {
    string details = Substitute("Failed to allocate $0 bytes for $1", buffer_size, name);
    return mem_pool->mem_tracker()->MemLimitExceeded(state, details, buffer_size);
  }
  // Clear tuple memory to null. This unsets all null flags, when encountering a
  // non-null value in a slot, the flag doesn't have to be cleared.
  memset(collection_value->ptr, 0, buffer_size);
  return Status::OK();
}

// Writes lists into collections. The items are written by 'item_writer'.
class ListSlotWriter : public SlotWriterImpl<ListSlotWriter> {
public:
  ListSlotWriter(const SlotDescriptor* slot_desc,
      std::unique_ptr<SlotWriter> item_writer, RuntimeState* state) :
      SlotWriterImpl<ListSlotWriter>(slot_desc),
      item_writer_(std::move(item_writer)),
      item_tuple_desc_(slot_desc->children_tuple_descriptor()),
      state_(state) {
  }

  Status InitArray() {
    RETURN_IF_ERROR(CastArray(&list_array_));
    // MapArray derives from ListArray, so the cast alone does not reject it.
    if (UNLIKELY(list_array_->type_id() != arrow::Type::LIST)) {
      return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
    }
    return item_writer_->SetArray(list_array_->values().get());
  }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    int start = list_array_->value_offset(row_idx);
    int length = list_array_->value_length(row_idx);
    CollectionValue* collection_value = reinterpret_cast<CollectionValue*>(slot);
    RETURN_IF_ERROR(AllocateCollection(
        item_tuple_desc_, length, "list", mem_pool, state_, collection_value));
    if (length == 0) return Status::OK();
    return item_writer_->WriteSlotBatch(collection_value->ptr,
        item_tuple_desc_->byte_size(), start, start + length, mem_pool, state_);
  }

private:
  const arrow::ListArray* list_array_ = nullptr;
  std::unique_ptr<SlotWriter> item_writer_;
  const TupleDescriptor* item_tuple_desc_;
  RuntimeState* state_;
};

// Writes maps into collections of key-value tuples.
class MapSlotWriter : public SlotWriterImpl<MapSlotWriter> {
public:
  MapSlotWriter(const SlotDescriptor* slot_desc, std::unique_ptr<SlotWriter> key_writer,
      std::unique_ptr<SlotWriter> value_writer, RuntimeState* state) :
      SlotWriterImpl<MapSlotWriter>(slot_desc),
      key_writer_(std::move(key_writer)),
      value_writer_(std::move(value_writer)),
      item_tuple_desc_(slot_desc->children_tuple_descriptor()),
      state_(state) {
  }

  Status InitArray() {
    RETURN_IF_ERROR(CastArray(&map_array_));
    RETURN_IF_ERROR(key_writer_->SetArray(map_array_->keys().get()));
    return value_writer_->SetArray(map_array_->items().get());
  }

  Status WriteSlotInternal(int row_idx, void* slot, MemPool* mem_pool, bool* is_valid) {
    int start = map_array_->value_offset(row_idx);
    int length = map_array_->value_length(row_idx);
    CollectionValue* collection_value = reinterpret_cast<CollectionValue*>(slot);
    RETURN_IF_ERROR(AllocateCollection(
        item_tuple_desc_, length, "map", mem_pool, state_, collection_value));
    if (length == 0) return Status::OK();
    int item_tuple_size = item_tuple_desc_->byte_size();
    RETURN_IF_ERROR(key_writer_->WriteSlotBatch(collection_value->ptr, item_tuple_size,
        start, start + length, mem_pool, state_));
    return value_writer_->WriteSlotBatch(collection_value->ptr, item_tuple_size,
        start, start + length, mem_pool, state_);
  }

private:
  const arrow::MapArray* map_array_ = nullptr;
  std::unique_ptr<SlotWriter> key_writer_;
  std::unique_ptr<SlotWriter> value_writer_;
  const TupleDescriptor* item_tuple_desc_;
  RuntimeState* state_;
};

// Struct fields are slots of the same tuple, each written by its own writer.
class StructSlotWriter : public SlotWriter {
public:
  StructSlotWriter(const SlotDescriptor* slot_desc,
      std::vector<std::unique_ptr<SlotWriter>> field_writers) :
      slot_desc_(slot_desc),
      field_writers_(std::move(field_writers)) {
    AddFieldNullIndicators(slot_desc);
  }

  Status SetArray(const arrow::Array* array) override {
    struct_array_ = dynamic_cast<const arrow::StructArray*>(array);
    if (UNLIKELY(struct_array_ == nullptr
        || struct_array_->num_fields() != field_writers_.size())) {
      return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
    }
    for (int field_idx = 0; field_idx < field_writers_.size(); ++field_idx) {
      RETURN_IF_ERROR(field_writers_[field_idx]->SetArray(
          struct_array_->field(field_idx).get()));
    }
    return Status::OK();
  }

  // Fields are written for runs of non-null structs. Impala reads fields through their
  // own null indicators, so all fields of null structs are set to null.
  Status WriteSlotBatch(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int end_row_idx, MemPool* mem_pool, RuntimeState* state) override {
    DCHECK(struct_array_ != nullptr);
    int run_start = start_row_idx;
    for (int row_idx = start_row_idx; row_idx < end_row_idx; ++row_idx) {
      if (!struct_array_->IsNull(row_idx)) continue;
      if (UNLIKELY(!slot_desc_->is_nullable())) {
        return Status("Arrow array contains null values for a non-nullable slot.");
      }
      RETURN_IF_ERROR(WriteFields(tuple_mem, tuple_size, start_row_idx, run_start,
          row_idx, mem_pool, state));
      Tuple* tuple = reinterpret_cast<Tuple*>(
          tuple_mem + (row_idx - start_row_idx) * tuple_size);
      tuple->SetNull(slot_desc_->null_indicator_offset());
      for (const NullIndicatorOffset& offset : field_null_indicators_) {
        tuple->SetNull(offset);
      }
      run_start = row_idx + 1;
    }
    return WriteFields(tuple_mem, tuple_size, start_row_idx, run_start, end_row_idx,
        mem_pool, state);
  }

  Status WriteRawValueBatch(void** raw_values, uint8_t* value_buffer, int byte_size,
      int start_row_idx, int end_row_idx, MemPool* mem_pool,
      RuntimeState* state) override {
    DCHECK(false) << "Structs cannot be converted to raw values.";
    return Status("Arrow conversion not supported for complex types.");
  }

private:
  // Collects the null indicators of all descendant fields, nested structs included.
  void AddFieldNullIndicators(const SlotDescriptor* struct_slot_desc) {
    for (const SlotDescriptor* field :
        struct_slot_desc->children_tuple_descriptor()->slots()) {
      field_null_indicators_.push_back(field->null_indicator_offset());
      if (field->type().IsStructType()) AddFieldNullIndicators(field);
    }
  }

  // Writes the fields of rows [run_start, run_end). 'tuple_mem' starts at
  // 'start_row_idx'.
  Status WriteFields(uint8_t* tuple_mem, int tuple_size, int start_row_idx,
      int run_start, int run_end, MemPool* mem_pool, RuntimeState* state) {
    if (run_start == run_end) return Status::OK();
    uint8_t* run_tuple_mem = tuple_mem + (run_start - start_row_idx) * tuple_size;
    for (const std::unique_ptr<SlotWriter>& field_writer : field_writers_) {
      RETURN_IF_ERROR(field_writer->WriteSlotBatch(
          run_tuple_mem, tuple_size, run_start, run_end, mem_pool, state));
    }
    return Status::OK();
  }

  const SlotDescriptor* slot_desc_;
  std::vector<std::unique_ptr<SlotWriter>> field_writers_;
  std::vector<NullIndicatorOffset> field_null_indicators_;
  const arrow::StructArray* struct_array_ = nullptr;
};

// Creates the writer for 'type' in 'writer'. SetArray() must be called before use.
// 'zero_copy_strings' only affects top-level STRING/VARCHAR/BINARY writers.
Status CreateSlotWriter(const SlotDescriptor* slot_desc, const ColumnType& type,
    RuntimeState* state, std::unique_ptr<SlotWriter>* writer,
    bool zero_copy_strings = false) {
  switch (type.type) {
    case TYPE_CHAR: {
      writer->reset(new CharSlotWriter(slot_desc, type.len));
      break;
    }
    case TYPE_STRING:
    case TYPE_VARCHAR: {
      int max_len = type.type == TYPE_VARCHAR ? type.len : -1;
      if (type.IsBinaryType()) { // byte[]
        writer->reset(new StringSlotWriter<arrow::BinaryArray>(
            slot_desc, max_len, state, zero_copy_strings));
      } else {
        writer->reset(new StringSlotWriter<arrow::StringArray>(
            slot_desc, max_len, state, zero_copy_strings));
      }
      break;
    }
    case TYPE_BOOLEAN: {
      writer->reset(new BaseSlotWriter<bool, arrow::BooleanArray>(slot_desc));
      break;
    }
    case TYPE_DATE: {
      writer->reset(new DateSlotWriter(slot_desc));
      break;
    }
    case TYPE_TINYINT: {
      writer->reset(new BaseSlotWriter<int8_t, arrow::Int8Array>(slot_desc));
      break;
    }
    case TYPE_SMALLINT: {
      writer->reset(new BaseSlotWriter<int16_t, arrow::Int16Array>(slot_desc));
      break;
    }
    case TYPE_INT: {
      writer->reset(new BaseSlotWriter<int32_t, arrow::Int32Array>(slot_desc));
      break;
    }
    case TYPE_BIGINT: {
      writer->reset(new BaseSlotWriter<int64_t, arrow::Int64Array>(slot_desc));
      break;
    }
    case TYPE_FLOAT: {
      writer->reset(new BaseSlotWriter<float, arrow::FloatArray>(slot_desc));
      break;
    }
    case TYPE_DOUBLE: {
      writer->reset(new BaseSlotWriter<double, arrow::DoubleArray>(slot_desc));
      break;
    }
    case TYPE_DECIMAL: {
      switch (type.GetByteSize()) {
        case 4: {
          writer->reset(new DecimalSlotWriter<Decimal4Value>(slot_desc, type));
          break;
        }
        case 8: {
          writer->reset(new DecimalSlotWriter<Decimal8Value>(slot_desc, type));
          break;
        }
        case 16: {
          writer->reset(new DecimalSlotWriter<Decimal16Value>(slot_desc, type));
          break;
        }
        default: {
          DCHECK(false) << "Invalid decimal size: " << type.GetByteSize();
          return Status(Substitute("Invalid decimal size: $0", type.GetByteSize()));
        }
      }
      break;
    }
    case TYPE_TIMESTAMP: {
      writer->reset(new TimestampSlotWriter(slot_desc, state->local_time_zone()));
      break;
    }
    case TYPE_STRUCT:
    case TYPE_ARRAY:
    case TYPE_MAP: {
      // The child writers need the slot descriptors of the children.
      if (slot_desc == nullptr) {
        return Status("Arrow conversion not supported for complex types as raw values.");
      }
      // The children are the item slots of collections, or the fields of structs.
      std::vector<std::unique_ptr<SlotWriter>> child_writers;
      for (const SlotDescriptor* child_desc :
          slot_desc->children_tuple_descriptor()->slots()) {
        std::unique_ptr<SlotWriter> child_writer;
        RETURN_IF_ERROR(
            CreateSlotWriter(child_desc, child_desc->type(), state, &child_writer));
        child_writers.push_back(std::move(child_writer));
      }
      // Item tuples of the planner may contain e.g. a 'pos' slot or only the map keys.
      size_t expected_num_children = type.type == TYPE_ARRAY ? 1 : 2;
      if (!type.IsStructType() && child_writers.size() != expected_num_children) {
        return Status(Substitute("Arrow conversion of $0 requires $1 item slots, found "
            "$2.", type.DebugString(), expected_num_children, child_writers.size()));
      }
      if (type.type == TYPE_ARRAY) {
        writer->reset(new ListSlotWriter(slot_desc, std::move(child_writers[0]), state));
      } else if (type.type == TYPE_MAP) {
        writer->reset(new MapSlotWriter(slot_desc, std::move(child_writers[0]),
            std::move(child_writers[1]), state));
      } else {
        writer->reset(new StructSlotWriter(slot_desc, std::move(child_writers)));
      }
      break;
    }
    default: {
      DCHECK(false) << "Unsupported column type: " << type.type;
      return Status(Substitute(
          "Arrow conversion not supported for type $0.", type.DebugString()));
    }
  }
  return Status::OK();
}

Status ArrowConverter::ConvertArrowArrayToRawValues(const arrow::Array* array,
      void** raw_values, uint8_t* value_buffer, const ColumnType& type, MemPool* mem_pool,
      RuntimeState* state) {
  int num_rows = array->length();
  int value_size = type.GetSlotSize();

  std::unique_ptr<SlotWriter> writer;
  RETURN_IF_ERROR(CreateSlotWriter(nullptr, type, state, &writer));
  RETURN_IF_ERROR(writer->SetArray(array));

  RETURN_IF_ERROR(writer->WriteRawValueBatch(raw_values, value_buffer, value_size,
      0, num_rows, mem_pool, state));

  return Status::OK();
}

namespace {

/// Returns the field reached from 'array' by following the struct field indexes
/// path[begin:]. A row of the result is null if the row of the field or of any struct
/// containing it is null.
Status GetNestedArray(const std::shared_ptr<arrow::Array>& array,
    const SchemaPath& path, int begin, std::shared_ptr<arrow::Array>* result) {
  std::shared_ptr<arrow::Array> current = array;
  for (int i = begin; i < path.size(); ++i) {
    if (current->type_id() != arrow::Type::STRUCT
        || path[i] >= current->type()->num_fields()) {
      return Status(Substitute(
          "Failed to read nested Arrow field: path index $0 out of range for type $1",
          path[i], current->type()->ToString()));
    }
    arrow::Result<std::shared_ptr<arrow::Array>> field =
        static_cast<const arrow::StructArray&>(*current).GetFlattenedField(path[i]);
    if (!field.ok()) {
      return Status(Substitute("Failed to read nested Arrow field: $0",
          field.status().ToString()));
    }
    current = std::move(field).ValueOrDie();
  }
  *result = std::move(current);
  return Status::OK();
}

} // namespace

namespace {

/// Paimon row_id / sequence_number virtual columns read trailing BIGINT system fields
/// that follow the table columns in the Arrow batch.
bool IsPaimonRowTrackingSlot(const SlotDescriptor& slot_desc) {
  return slot_desc.virtual_column_type() == TVirtualColumnType::PAIMON_ROW_ID
      || slot_desc.virtual_column_type()
          == TVirtualColumnType::PAIMON_SEQUENCE_NUMBER;
}

} // namespace

ArrowToTupleConverter::ArrowToTupleConverter(const TupleDescriptor* tuple_desc) :
    tuple_desc_(tuple_desc) {
  DCHECK(tuple_desc != nullptr);
  std::unordered_map<int, int> col_to_column;
  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  bool has_row_id = false;
  bool has_sequence_number = false;
  for (int i = 0; i < slots.size(); ++i) {
    if (IsPaimonRowTrackingSlot(*slots[i])) {
      // Assigned below once the number of table columns is known.
      slot_columns_.push_back(-1);
      if (slots[i]->virtual_column_type() == TVirtualColumnType::PAIMON_ROW_ID) {
        has_row_id = true;
      } else {
        has_sequence_number = true;
      }
      continue;
    }
    // Other virtual columns are not present in the Arrow batch; callers materialize
    // them (e.g. Paimon ROW__KIND).
    if (slots[i]->IsVirtual()) {
      slot_columns_.push_back(-1);
      continue;
    }
    // Slots without a path (unit tests) map one-to-one onto batch columns.
    const int col_key = slots[i]->col_path().empty() ? i : slots[i]->col_path()[0];
    auto it = col_to_column.emplace(col_key, num_columns_).first;
    if (it->second == num_columns_) ++num_columns_;
    slot_columns_.push_back(it->second);
  }
  // Row tracking columns follow the table columns, _ROW_ID first.
  const int row_id_column = has_row_id ? num_columns_++ : -1;
  const int sequence_number_column = has_sequence_number ? num_columns_++ : -1;
  for (int i = 0; i < slots.size(); ++i) {
    if (!IsPaimonRowTrackingSlot(*slots[i])) continue;
    slot_columns_[i] =
        slots[i]->virtual_column_type() == TVirtualColumnType::PAIMON_ROW_ID ?
        row_id_column : sequence_number_column;
  }
}

ArrowToTupleConverter::ArrowToTupleConverter(const TupleDescriptor* tuple_desc,
    const vector<int>& arrow_slot_indices)
    : tuple_desc_(tuple_desc) {
  DCHECK(tuple_desc != nullptr);
  DCHECK(!arrow_slot_indices.empty());
  const int num_slots = static_cast<int>(tuple_desc_->slots().size());
  slot_columns_.assign(num_slots, -1);
  num_columns_ = static_cast<int>(arrow_slot_indices.size());
  for (int col = 0; col < num_columns_; ++col) {
    const int slot_idx = arrow_slot_indices[col];
    DCHECK_GE(slot_idx, 0);
    DCHECK_LT(slot_idx, num_slots);
    slot_columns_[slot_idx] = col;
  }
}

ArrowToTupleConverter::~ArrowToTupleConverter() = default;

Status ArrowToTupleConverter::Init(RuntimeState* state) {
  DCHECK(slot_writers_.empty());
  state_ = state;
  slot_writers_.reserve(tuple_desc_->slots().size());
  for (const SlotDescriptor* slot_desc : tuple_desc_->slots()) {
    if (slot_desc->type().IsComplexType()) {
      slot_writers_.emplace_back();
      continue;
    }
    // Skip virtual slots that are not present as Arrow columns.
    if (slot_desc->IsVirtual() && !IsPaimonRowTrackingSlot(*slot_desc)) {
      slot_writers_.emplace_back();
      continue;
    }
    std::unique_ptr<SlotWriter> writer;
    RETURN_IF_ERROR(CreateSlotWriter(
        slot_desc, slot_desc->type(), state, &writer, zero_copy_strings_));
    slot_writers_.push_back(std::move(writer));
  }
  return Status::OK();
}

Status ArrowToTupleConverter::MaterializeExternalStringSlots(uint8_t* tuple_mem,
    int tuple_size, int start_tuple_idx, int end_tuple_idx, const bool* selected,
    MemPool* mem_pool) {
  if (!zero_copy_strings_ || start_tuple_idx >= end_tuple_idx) return Status::OK();
  DCHECK(tuple_mem != nullptr);
  DCHECK(mem_pool != nullptr);
  DCHECK_GT(tuple_size, 0);
  DCHECK_GE(start_tuple_idx, 0);
  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  for (int i = start_tuple_idx; i < end_tuple_idx; ++i) {
    if (selected != nullptr && !selected[i]) continue;
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
    for (const SlotDescriptor* slot_desc : slots) {
      if (!slot_desc->type().IsVarLenStringType()) continue;
      if (slot_desc->type().type == TYPE_CHAR) continue;
      if (slot_desc->is_nullable() && tuple->IsNull(slot_desc->null_indicator_offset())) {
        continue;
      }
      StringValue* sv =
          reinterpret_cast<StringValue*>(tuple->GetSlot(slot_desc->tuple_offset()));
      if (sv->IsSmall()) continue;
      const int len = sv->Len();
      char* buffer = reinterpret_cast<char*>(mem_pool->TryAllocateUnaligned(len));
      if (UNLIKELY(buffer == nullptr)) {
        string details = Substitute(
            "Failed to allocate $0 bytes for Arrow string materialization.", len);
        return mem_pool->mem_tracker()->MemLimitExceeded(state_, details, len);
      }
      memcpy(buffer, sv->Ptr(), len);
      sv->Assign(buffer, len);
    }
  }
  return Status::OK();
}

Status ArrowToTupleConverter::Convert(const arrow::RecordBatch& record_batch,
    uint8_t* tuple_mem, MemPool* mem_pool) {
  return Convert(record_batch, 0, record_batch.num_rows(), tuple_mem, mem_pool);
}

Status ArrowToTupleConverter::Convert(const arrow::RecordBatch& record_batch,
    int start_row_idx, int end_row_idx, uint8_t* tuple_mem, MemPool* mem_pool) {
  DCHECK_EQ(slot_writers_.size(), tuple_desc_->slots().size()) << "Init() not called";
  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  vector<int> all_slots;
  all_slots.reserve(slots.size());
  for (int i = 0; i < slots.size(); ++i) all_slots.push_back(i);
  return ConvertSlots(record_batch, start_row_idx, end_row_idx, tuple_mem, mem_pool,
      all_slots, /*clear_tuples=*/true);
}

Status ArrowToTupleConverter::ConvertSlots(const arrow::RecordBatch& record_batch,
    int start_row_idx, int end_row_idx, uint8_t* tuple_mem, MemPool* mem_pool,
    const vector<int>& slot_indices, bool clear_tuples) {
  DCHECK_EQ(slot_writers_.size(), tuple_desc_->slots().size()) << "Init() not called";
  DCHECK_LE(0, start_row_idx);
  DCHECK_LE(start_row_idx, end_row_idx);
  DCHECK_LE(end_row_idx, record_batch.num_rows());
  const vector<SlotDescriptor*>& slots = tuple_desc_->slots();
  // Empty projection (e.g. COUNT(*)) only needs the row count. Some readers still return
  // data columns for an empty projection; ignore those columns. The same holds if only
  // virtual columns such as ROW__KIND are selected, as they are not in the Arrow batch.
  if (num_columns_ > 0 && UNLIKELY(record_batch.num_columns() != num_columns_)) {
    return Status(Substitute("Arrow record batch has $0 columns, expected $1.",
        record_batch.num_columns(), num_columns_));
  }
  int tuple_size = tuple_desc_->byte_size();
  int num_rows = end_row_idx - start_row_idx;
  // Clear tuple memory to null. This unsets all null flags, when encountering a non-null
  // value in a slot, the flag doesn't have to be cleared.
  if (clear_tuples) memset(tuple_mem, 0, num_rows * tuple_size);
  for (int i : slot_indices) {
    DCHECK_GE(i, 0);
    DCHECK_LT(i, slots.size());
    if (slots[i]->IsVirtual() && !IsPaimonRowTrackingSlot(*slots[i])) continue;
    std::shared_ptr<arrow::Array> array;
    RETURN_IF_ERROR(GetNestedArray(
        record_batch.column(slot_columns_[i]), slots[i]->col_path(), 1, &array));
    if (slots[i]->type().IsComplexType()) {
      RETURN_IF_ERROR(WriteSlot(
          *array, *slots[i], start_row_idx, num_rows, tuple_mem, tuple_size, mem_pool));
      continue;
    }
    SlotWriter* writer = slot_writers_[i].get();
    DCHECK(writer != nullptr);
    RETURN_IF_ERROR(writer->SetArray(array.get()));
    RETURN_IF_ERROR(writer->WriteSlotBatch(
        tuple_mem, tuple_size, start_row_idx, end_row_idx, mem_pool, state_));
  }
  return Status::OK();
}

Status ArrowToTupleConverter::WriteSlot(const arrow::Array& array,
    const SlotDescriptor& slot_desc, int64_t start_row, int num_rows,
    uint8_t* tuple_mem, int tuple_size, MemPool* pool) {
  switch (slot_desc.type().type) {
    case TYPE_STRUCT:
      if (UNLIKELY(array.type_id() != arrow::Type::STRUCT)) {
        return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
      }
      return WriteStructSlot(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
    case TYPE_ARRAY:
      if (array.type_id() == arrow::Type::LARGE_LIST) {
        return WriteCollectionSlot<arrow::LargeListArray>(
            array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
      }
      if (UNLIKELY(array.type_id() != arrow::Type::LIST)) {
        return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
      }
      return WriteCollectionSlot<arrow::ListArray>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
    case TYPE_MAP:
      if (UNLIKELY(array.type_id() != arrow::Type::MAP)) {
        return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
      }
      return WriteCollectionSlot<arrow::MapArray>(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
    default:
      return WriteScalarSlot(
          array, slot_desc, start_row, num_rows, tuple_mem, tuple_size, pool);
  }
}

Status ArrowToTupleConverter::WriteScalarSlot(const arrow::Array& array,
    const SlotDescriptor& slot_desc, int64_t start_row, int num_rows,
    uint8_t* tuple_mem, int tuple_size, MemPool* pool) {
  std::unique_ptr<SlotWriter> writer;
  RETURN_IF_ERROR(CreateSlotWriter(&slot_desc, slot_desc.type(), state_, &writer));
  RETURN_IF_ERROR(writer->SetArray(&array));
  return writer->WriteSlotBatch(
      tuple_mem, tuple_size, start_row, start_row + num_rows, pool, state_);
}

Status ArrowToTupleConverter::WriteStructSlot(const arrow::Array& array,
    const SlotDescriptor& slot_desc, int64_t start_row, int num_rows,
    uint8_t* tuple_mem, int tuple_size, MemPool* pool) {
  DCHECK_EQ(array.type_id(), arrow::Type::STRUCT);
  if (array.null_count() > 0) {
    if (UNLIKELY(!slot_desc.is_nullable())) {
      return Status("Arrow array contains null values for a non-nullable slot.");
    }
    const NullIndicatorOffset& null_offset = slot_desc.null_indicator_offset();
    for (int i = 0; i < num_rows; ++i) {
      if (array.IsNull(start_row + i)) {
        reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size)->SetNull(null_offset);
      }
    }
  }
  const TupleDescriptor* children_desc = slot_desc.children_tuple_descriptor();
  DCHECK(children_desc != nullptr);
  // The fields of the struct are stored in the tuple of the struct. A field is null
  // where the struct is null, since GetNestedArray() merges the null rows.
  const std::shared_ptr<arrow::Array> struct_array = arrow::MakeArray(array.data());
  const vector<SlotDescriptor*>& children = children_desc->slots();
  const int path_begin = slot_desc.col_path().size();
  // Pathless descriptors (unit tests) map fields by slot order and require the same
  // number of Arrow fields. Path-based descriptors may project a subset of fields.
  const bool pathless = children.empty()
      || children[0]->col_path().size() <= path_begin;
  if (pathless
      && UNLIKELY(struct_array->type()->num_fields() != children.size())) {
    return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
  }
  for (int child_idx = 0; child_idx < children.size(); ++child_idx) {
    const SlotDescriptor* child = children[child_idx];
    std::shared_ptr<arrow::Array> field;
    if (child->col_path().size() > path_begin) {
      RETURN_IF_ERROR(
          GetNestedArray(struct_array, child->col_path(), path_begin, &field));
    } else {
      // Unit-test descriptors have empty paths; select Arrow fields by slot order.
      if (struct_array->type_id() != arrow::Type::STRUCT
          || child_idx >= struct_array->type()->num_fields()) {
        return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
      }
      arrow::Result<std::shared_ptr<arrow::Array>> arrow_field =
          static_cast<const arrow::StructArray&>(*struct_array)
              .GetFlattenedField(child_idx);
      if (!arrow_field.ok()) {
        return Status(ERROR_ARROW_IMPALA_TYPE_MISMATCH);
      }
      field = std::move(arrow_field).ValueOrDie();
    }
    RETURN_IF_ERROR(
        WriteSlot(*field, *child, start_row, num_rows, tuple_mem, tuple_size, pool));
  }
  return Status::OK();
}

template <typename ListArrayT>
Status ArrowToTupleConverter::WriteCollectionSlot(const arrow::Array& array,
    const SlotDescriptor& slot_desc, int64_t start_row, int num_rows,
    uint8_t* tuple_mem, int tuple_size, MemPool* pool) {
  const auto& list_array = static_cast<const ListArrayT&>(array);
  const TupleDescriptor* item_desc = slot_desc.children_tuple_descriptor();
  DCHECK(item_desc != nullptr);
  const int item_size = item_desc->byte_size();
  // The items of all rows are adjacent in the child arrays, so they are written into
  // one buffer of item tuples.
  const int64_t first_item = list_array.value_offset(start_row);
  const int64_t num_items = list_array.value_offset(start_row + num_rows) - first_item;
  uint8_t* items = nullptr;
  if (num_items > 0 && item_size > 0) {
    const int64_t buffer_size = num_items * item_size;
    items = pool->TryAllocate(buffer_size);
    if (UNLIKELY(items == nullptr)) {
      string details = Substitute(
          "Failed to allocate $0 bytes for Arrow collection items.", buffer_size);
      return pool->mem_tracker()->MemLimitExceeded(nullptr, details, buffer_size);
    }
    memset(items, 0, buffer_size);
  }

  const NullIndicatorOffset& null_offset = slot_desc.null_indicator_offset();
  const int slot_offset = slot_desc.tuple_offset();
  for (int i = 0; i < num_rows; ++i) {
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + i * tuple_size);
    const int64_t row = start_row + i;
    if (list_array.IsNull(row)) {
      if (UNLIKELY(!slot_desc.is_nullable())) {
        return Status("Arrow array contains null values for a non-nullable slot.");
      }
      tuple->SetNull(null_offset);
      continue;
    }
    CollectionValue* value =
        reinterpret_cast<CollectionValue*>(tuple->GetSlot(slot_offset));
    value->num_tuples = list_array.value_length(row);
    if (items != nullptr) {
      value->ptr = items + (list_array.value_offset(row) - first_item) * item_size;
    }
  }
  if (items == nullptr) return Status::OK();

  // Item slots are the item or 'pos' of an array, or the key or value of a map,
  // possibly followed by a path to a field of a struct. Unit-test descriptors from
  // DescriptorTableBuilder have empty paths; use slot order then.
  const int item_path_idx = slot_desc.col_path().size();
  const vector<SlotDescriptor*>& item_slots = item_desc->slots();
  for (int item_slot_idx = 0; item_slot_idx < item_slots.size(); ++item_slot_idx) {
    const SlotDescriptor* item_slot = item_slots[item_slot_idx];
    const SchemaPath& path = item_slot->col_path();
    std::shared_ptr<arrow::Array> child;
    if (slot_desc.type().IsMapType()) {
      const auto& map_array = static_cast<const arrow::MapArray&>(array);
      const bool is_key = path.size() > item_path_idx ?
          path[item_path_idx] == SchemaPathConstants::MAP_KEY : item_slot_idx == 0;
      child = is_key ? map_array.keys() : map_array.items();
    } else if (path.size() > item_path_idx
        && path[item_path_idx] == SchemaPathConstants::ARRAY_POS) {
      DCHECK_EQ(path.size(), item_path_idx + 1);
      for (int i = 0; i < num_rows; ++i) {
        const int64_t row = start_row + i;
        if (list_array.IsNull(row)) continue;
        uint8_t* row_items =
            items + (list_array.value_offset(row) - first_item) * item_size;
        for (int64_t pos = 0; pos < list_array.value_length(row); ++pos) {
          Tuple* item = reinterpret_cast<Tuple*>(row_items + pos * item_size);
          *reinterpret_cast<int64_t*>(item->GetSlot(item_slot->tuple_offset())) = pos;
        }
      }
      continue;
    } else {
      child = list_array.values();
    }
    std::shared_ptr<arrow::Array> field;
    if (path.size() > item_path_idx + 1) {
      RETURN_IF_ERROR(GetNestedArray(child, path, item_path_idx + 1, &field));
    } else {
      field = std::move(child);
    }
    RETURN_IF_ERROR(WriteSlot(*field, *item_slot, first_item,
        static_cast<int>(num_items), items, item_size, pool));
  }
  return Status::OK();
}

Status AllocateArrowBuffer(
    MemPool* mem_pool, int64_t size, const char* buffer_name, uint8_t** buffer) {
  // Arrow requires buffers to be at least 8-byte aligned.
  *buffer = mem_pool->TryAllocate(size);
  if (UNLIKELY(*buffer == nullptr)) {
    std::string details = Substitute(
        "Failed to allocate $0 bytes for arrow $1 buffer.", size, buffer_name);
    return mem_pool->mem_tracker()->MemLimitExceeded(nullptr, details, size);
  }
  return Status::OK();
}

template<typename IsNullFn>
Status CreateArrowNullBuffer(std::shared_ptr<arrow::Buffer>& arrow_null_buffer,
    int num_rows, MemPool* mem_pool, IsNullFn is_null_fn) {
  int null_buffer_size = BitUtil::RoundUpNumBytes(num_rows);
  uint8_t* null_buffer;
  RETURN_IF_ERROR(AllocateArrowBuffer(mem_pool, null_buffer_size, "null", &null_buffer));
  memset(null_buffer, 0, null_buffer_size);
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (!is_null_fn(row_idx)) {
      int buffer_idx = row_idx / 8;
      int bit_idx = row_idx % 8;
      null_buffer[buffer_idx] |= (1 << bit_idx);
    }
  }

  arrow_null_buffer = std::make_shared<arrow::Buffer>(null_buffer, null_buffer_size);
  return Status::OK();
}

template<typename IsNullFn, typename GetSlotFn>
Status CreateArrayCustomBuffers(std::shared_ptr<arrow::Array>& array, int num_rows,
    int slot_size, MemPool* mem_pool,
    const std::shared_ptr<arrow::DataType>& arrow_data_type, IsNullFn is_null_fn,
    GetSlotFn get_slot_fn) {
  // Create buffer 0 for null flags.
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;

  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      is_null_fn));

  // Create buffer 1 for values.
  int value_buffer_size = num_rows * slot_size;
  uint8_t* value_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, value_buffer_size, "value", &value_buffer));
  // Null rows are not written, don't expose uninitialized memory for them.
  memset(value_buffer, 0, value_buffer_size);

  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (!is_null_fn(row_idx)) {
      const void* slot = get_slot_fn(row_idx);
      memcpy(value_buffer + row_idx * slot_size, slot, slot_size);
    }
  }
  std::shared_ptr<arrow::Buffer> arrow_value_buffer =
      std::make_shared<arrow::Buffer>(value_buffer, value_buffer_size);

  std::shared_ptr<arrow::ArrayData> arrow_array_data = arrow::ArrayData::Make(
    arrow_data_type, num_rows, {arrow_null_buffer, arrow_value_buffer}
  );

  array = arrow::MakeArray(arrow_array_data);

  return Status::OK();
}

// Arrow stores booleans as bits, while Impala stores them as bytes.
template<typename IsNullFn, typename GetSlotFn>
Status CreateBooleanArray(std::shared_ptr<arrow::Array>& array, int num_rows,
    MemPool* mem_pool, IsNullFn is_null_fn, GetSlotFn get_slot_fn) {
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;
  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      is_null_fn));

  int value_buffer_size = BitUtil::RoundUpNumBytes(num_rows);
  uint8_t* value_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, value_buffer_size, "value", &value_buffer));
  memset(value_buffer, 0, value_buffer_size);
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (!is_null_fn(row_idx) && *static_cast<const bool*>(get_slot_fn(row_idx))) {
      value_buffer[row_idx / 8] |= (1 << (row_idx % 8));
    }
  }
  std::shared_ptr<arrow::Buffer> arrow_value_buffer =
      std::make_shared<arrow::Buffer>(value_buffer, value_buffer_size);

  array = arrow::MakeArray(arrow::ArrayData::Make(
      arrow::boolean(), num_rows, {arrow_null_buffer, arrow_value_buffer}));
  return Status::OK();
}

template<typename IsNullFn, typename GetSlotFn>
Status CreateArrayCustomTimestampBuffers(std::shared_ptr<arrow::Array>& array,
    int num_rows, MemPool* mem_pool, IsNullFn is_null_fn, GetSlotFn get_slot_fn) {
  // Create buffer 0 for null flags.
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;
  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      is_null_fn));

  // Create buffer 1 for values.
  int value_buffer_size = num_rows * sizeof(int64_t);
  uint8_t* value_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, value_buffer_size, "value", &value_buffer));
  // Null rows are not written, don't expose uninitialized memory for them.
  memset(value_buffer, 0, value_buffer_size);

  int64_t* timestamp_values = reinterpret_cast<int64_t*>(value_buffer);
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (!is_null_fn(row_idx)) {
      const void* slot = get_slot_fn(row_idx);
      // Sub-microsecond precision is truncated.
      if (UNLIKELY(!static_cast<const TimestampValue*>(slot)->FloorUtcToUnixTimeMicros(
          timestamp_values + row_idx))) {
        return Status(Substitute("Invalid timestamp in row $0.", row_idx));
      }
    }
  }
  std::shared_ptr<arrow::Buffer> arrow_value_buffer =
      std::make_shared<arrow::Buffer>(value_buffer, value_buffer_size);

  std::shared_ptr<arrow::ArrayData> arrow_array_data = arrow::ArrayData::Make(
    arrow::timestamp(arrow::TimeUnit::MICRO), num_rows,
    {arrow_null_buffer, arrow_value_buffer});

  array = arrow::MakeArray(arrow_array_data);

  return Status::OK();
}

// Creates a variable length array, e.g. utf8 or binary. 'get_value_fn' returns the
// bytes of a non-null row, and is called twice for each row.
template<typename IsNullFn, typename GetValueFn>
Status CreateVarLenArray(std::shared_ptr<arrow::Array>& array, int num_rows,
    const std::shared_ptr<arrow::DataType>& arrow_data_type, MemPool* mem_pool,
    IsNullFn is_null_fn, GetValueFn get_value_fn) {
  // Create buffer 0 for null flags.
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;
  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      is_null_fn));

  // Create buffer 1 for value offsets.
  int offset_buffer_size = (num_rows + 1) * sizeof(int32_t);
  uint8_t* offset_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, offset_buffer_size, "offset", &offset_buffer));

  int32_t* offsets = reinterpret_cast<int32_t*>(offset_buffer);
  int64_t offset = 0;
  offsets[0] = 0;
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (!is_null_fn(row_idx)) offset += get_value_fn(row_idx).size();
    if (UNLIKELY(offset > std::numeric_limits<int32_t>::max())) {
      return Status(Substitute("Total size of variable length values exceeds the "
          "$0 byte limit of arrow arrays at row $1.",
          std::numeric_limits<int32_t>::max(), row_idx));
    }
    offsets[row_idx + 1] = offset;
  }
  std::shared_ptr<arrow::Buffer> arrow_offset_buffer =
      std::make_shared<arrow::Buffer>(offset_buffer, offset_buffer_size);

  // Create buffer 2 for values.
  int value_buffer_size = offset;
  uint8_t* value_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, value_buffer_size, "value", &value_buffer));

  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (is_null_fn(row_idx)) continue;
    std::string_view value = get_value_fn(row_idx);
    if (!value.empty()) {
      memcpy(value_buffer + offsets[row_idx], value.data(), value.size());
    }
  }
  std::shared_ptr<arrow::Buffer> arrow_value_buffer =
      std::make_shared<arrow::Buffer>(value_buffer, value_buffer_size);

  array = arrow::MakeArray(arrow::ArrayData::Make(arrow_data_type, num_rows,
      {arrow_null_buffer, arrow_offset_buffer, arrow_value_buffer}));
  return Status::OK();
}

// Decimals are written as Arrow Decimal128 (little-endian two's complement), matching
// what Arrow->Impala DecimalSlotWriter reads.
template<typename DecimalType, typename IsNullFn, typename GetSlotFn>
Status CreateDecimalArray(std::shared_ptr<arrow::Array>& array, int num_rows,
    const ColumnType& type, MemPool* mem_pool, IsNullFn is_null_fn,
    GetSlotFn get_slot_fn) {
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;
  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      is_null_fn));

  constexpr int ARROW_WIDTH = 16; // Arrow Decimal128
  int value_buffer_size = num_rows * ARROW_WIDTH;
  uint8_t* value_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, value_buffer_size, "value", &value_buffer));
  // Null rows are not written; zero-fill so they do not expose uninitialized memory.
  memset(value_buffer, 0, value_buffer_size);

  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (is_null_fn(row_idx)) continue;
    const DecimalType* value = static_cast<const DecimalType*>(get_slot_fn(row_idx));
    // Sign-extend Impala's 4/8/16-byte storage into a 128-bit little-endian value.
    int128_t unscaled = static_cast<int128_t>(value->value());
    memcpy(value_buffer + row_idx * ARROW_WIDTH, &unscaled, ARROW_WIDTH);
  }
  std::shared_ptr<arrow::Buffer> arrow_value_buffer =
      std::make_shared<arrow::Buffer>(value_buffer, value_buffer_size);

  array = arrow::MakeArray(arrow::ArrayData::Make(
      arrow::decimal128(type.precision, type.scale), num_rows,
      {arrow_null_buffer, arrow_value_buffer}));
  return Status::OK();
}

using NullFn = std::function<bool(int)>;
using SlotFn = std::function<const void*(int)>;
using TupleFn = std::function<const Tuple*(int)>;

template<typename GetTupleFn>
Status CreateArrowArrayFromTuples(std::shared_ptr<arrow::Array>& arrow_array,
    int num_rows, GetTupleFn get_tuple_fn, const SlotDescriptor* slot_desc,
    MemPool* mem_pool);

// Creates the arrays of all slots of 'tuple_desc', the children of a collection or a
// struct.
template<typename GetTupleFn>
Status CreateChildArrays(const TupleDescriptor* tuple_desc, int num_rows,
    GetTupleFn get_tuple_fn, MemPool* mem_pool,
    std::vector<std::shared_ptr<arrow::Array>>* child_arrays) {
  child_arrays->reserve(tuple_desc->slots().size());
  for (const SlotDescriptor* slot_desc : tuple_desc->slots()) {
    std::shared_ptr<arrow::Array> child_array;
    RETURN_IF_ERROR(CreateArrowArrayFromTuples(
        child_array, num_rows, get_tuple_fn, slot_desc, mem_pool));
    child_arrays->push_back(std::move(child_array));
  }
  return Status::OK();
}

// Allocates an array of 'num_tuples' tuple pointers from 'mem_pool'. It is nullptr if
// 'num_tuples' is 0.
Status AllocateTuplePointers(
    int64_t num_tuples, MemPool* mem_pool, const Tuple*** tuples) {
  *tuples = nullptr;
  if (num_tuples == 0) return Status::OK();
  uint8_t* buffer;
  RETURN_IF_ERROR(AllocateArrowBuffer(
      mem_pool, num_tuples * sizeof(const Tuple*), "tuple pointer", &buffer));
  *tuples = reinterpret_cast<const Tuple**>(buffer);
  return Status::OK();
}

// The item tuples of all rows are collected into one flat array of pointers, which is
// converted into the child arrays of the list or map.
Status CreateCollectionArray(std::shared_ptr<arrow::Array>& arrow_array, int num_rows,
    const SlotDescriptor* slot_desc, MemPool* mem_pool, const NullFn& is_null_fn,
    const SlotFn& get_slot_fn) {
  // Create buffer 0 for null flags.
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;
  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      is_null_fn));

  // Create buffer 1 for item offsets.
  int offset_buffer_size = (num_rows + 1) * sizeof(int32_t);
  uint8_t* offset_buffer;
  RETURN_IF_ERROR(
      AllocateArrowBuffer(mem_pool, offset_buffer_size, "offset", &offset_buffer));

  int32_t* offsets = reinterpret_cast<int32_t*>(offset_buffer);
  int64_t num_items = 0;
  offsets[0] = 0;
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (!is_null_fn(row_idx)) {
      num_items += static_cast<const CollectionValue*>(get_slot_fn(row_idx))->num_tuples;
    }
    if (UNLIKELY(num_items > std::numeric_limits<int32_t>::max())) {
      return Status(Substitute("Total number of collection items exceeds the $0 limit "
          "of arrow arrays at row $1.", std::numeric_limits<int32_t>::max(), row_idx));
    }
    offsets[row_idx + 1] = num_items;
  }
  std::shared_ptr<arrow::Buffer> arrow_offset_buffer =
      std::make_shared<arrow::Buffer>(offset_buffer, offset_buffer_size);

  const TupleDescriptor* item_tuple_desc = slot_desc->children_tuple_descriptor();
  DCHECK(item_tuple_desc != nullptr);
  // Item tuples of the planner may contain e.g. a 'pos' slot or only the map keys.
  size_t expected_num_children = slot_desc->type().type == TYPE_ARRAY ? 1 : 2;
  if (UNLIKELY(item_tuple_desc->slots().size() != expected_num_children)) {
    return Status(Substitute("Arrow conversion of $0 requires $1 item slots, found $2.",
        slot_desc->type().DebugString(), expected_num_children,
        item_tuple_desc->slots().size()));
  }
  int item_tuple_size = item_tuple_desc->byte_size();

  const Tuple** item_tuples;
  RETURN_IF_ERROR(AllocateTuplePointers(num_items, mem_pool, &item_tuples));
  int64_t item_idx = 0;
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    if (is_null_fn(row_idx)) continue;
    const CollectionValue* coll_value =
        static_cast<const CollectionValue*>(get_slot_fn(row_idx));
    for (int i = 0; i < coll_value->num_tuples; ++i) {
      item_tuples[item_idx++] =
          reinterpret_cast<const Tuple*>(coll_value->ptr + i * item_tuple_size);
    }
  }
  std::vector<std::shared_ptr<arrow::Array>> child_arrays;
  RETURN_IF_ERROR(CreateChildArrays(item_tuple_desc, num_items,
      [item_tuples](int idx) { return item_tuples[idx]; }, mem_pool, &child_arrays));

  if (slot_desc->type().type == TYPE_ARRAY) {
    arrow_array = std::make_shared<arrow::ListArray>(
        arrow::list(child_arrays[0]->type()), num_rows, arrow_offset_buffer,
        child_arrays[0], arrow_null_buffer);
  } else {
    DCHECK_EQ(slot_desc->type().type, TYPE_MAP);
    // The MapArray constructor aborts unless the cached null count of the keys is 0,
    // null_count() computes it.
    if (UNLIKELY(child_arrays[0]->null_count() != 0)) {
      return Status("Arrow maps cannot have null keys.");
    }
    arrow_array = std::make_shared<arrow::MapArray>(
        arrow::map(child_arrays[0]->type(), child_arrays[1]->type()), num_rows,
        arrow_offset_buffer, child_arrays[0], child_arrays[1], arrow_null_buffer);
  }
  return Status::OK();
}

// 'slot_desc' is needed for complex types, it is nullptr for raw values.
template<typename IsNullFn, typename GetSlotFn>
Status CreateArrowArray(std::shared_ptr<arrow::Array>& arrow_array, int num_rows,
    const ColumnType& type, const SlotDescriptor* slot_desc, MemPool* mem_pool,
    IsNullFn is_null_fn, GetSlotFn get_slot_fn) {
  std::shared_ptr<arrow::DataType> arrow_data_type;
  switch (type.type) {
    case TYPE_CHAR: {
      // The value keeps the padding of the CHAR slot.
      int len = type.len;
      auto get_value_fn = [&get_slot_fn, len](int row_idx) {
        return std::string_view(static_cast<const char*>(get_slot_fn(row_idx)), len);
      };
      return CreateVarLenArray(arrow_array, num_rows, arrow::utf8(), mem_pool,
          is_null_fn, get_value_fn);
    }
    case TYPE_STRING:
    case TYPE_VARCHAR: {
      auto get_value_fn = [&get_slot_fn](int row_idx) {
        const StringValue* value =
            static_cast<const StringValue*>(get_slot_fn(row_idx));
        return std::string_view(value->Ptr(), value->Len());
      };
      return CreateVarLenArray(arrow_array, num_rows,
          type.IsBinaryType() ? arrow::binary() : arrow::utf8(), mem_pool, is_null_fn,
          get_value_fn);
    }
    case TYPE_BOOLEAN: {
      return CreateBooleanArray(arrow_array, num_rows, mem_pool, is_null_fn, get_slot_fn);
    }
    case TYPE_DATE: {
      arrow_data_type = arrow::date32();
      break;
    }
    case TYPE_TINYINT: {
      arrow_data_type = arrow::int8();
      break;
    }
    case TYPE_SMALLINT: {
      arrow_data_type = arrow::int16();
      break;
    }
    case TYPE_INT: {
      arrow_data_type = arrow::int32();
      break;
    }
    case TYPE_BIGINT: {
      arrow_data_type = arrow::int64();
      break;
    }
    case TYPE_FLOAT: {
      arrow_data_type = arrow::float32();
      break;
    }
    case TYPE_DOUBLE: {
      arrow_data_type = arrow::float64();
      break;
    }
    case TYPE_DECIMAL: {
      switch (type.GetByteSize()) {
        case 4:
          return CreateDecimalArray<Decimal4Value>(arrow_array, num_rows, type, mem_pool,
              is_null_fn, get_slot_fn);
        case 8:
          return CreateDecimalArray<Decimal8Value>(arrow_array, num_rows, type, mem_pool,
              is_null_fn, get_slot_fn);
        case 16:
          return CreateDecimalArray<Decimal16Value>(arrow_array, num_rows, type,
              mem_pool, is_null_fn, get_slot_fn);
        default:
          DCHECK(false) << "Invalid decimal size: " << type.GetByteSize();
          return Status(Substitute("Invalid decimal size: $0", type.GetByteSize()));
      }
    }
    case TYPE_TIMESTAMP: {
      return CreateArrayCustomTimestampBuffers(arrow_array, num_rows, mem_pool,
          is_null_fn, get_slot_fn);
    }
    case TYPE_ARRAY:
    case TYPE_STRUCT:
    case TYPE_MAP: {
      // Structs are converted in CreateArrowArrayFromTuples(), so only raw values
      // without a slot descriptor get here.
      if (slot_desc == nullptr) {
        return Status("Arrow conversion not supported for complex types.");
      }
      DCHECK_NE(type.type, TYPE_STRUCT);
      return CreateCollectionArray(arrow_array, num_rows, slot_desc, mem_pool,
          is_null_fn, get_slot_fn);
    }
    default: {
      DCHECK(false) << "Unsupported column type: " << type.type;
      return Status(Substitute("Unsupported column type: $0", type.DebugString()));
    }
  }

  DCHECK(arrow_data_type != nullptr);
  return CreateArrayCustomBuffers(arrow_array, num_rows, type.GetSlotSize(), mem_pool,
      arrow_data_type, is_null_fn, get_slot_fn);
}

// Fields are stored in the struct's tuple. The tuples of the rows are collected into a
// flat array of pointers, which is nullptr for null structs as their fields may be
// uninitialized.
Status CreateStructArray(std::shared_ptr<arrow::Array>& arrow_array, int num_rows,
    const TupleFn& get_tuple_fn, const SlotDescriptor* slot_desc, MemPool* mem_pool) {
  const Tuple** field_tuples;
  RETURN_IF_ERROR(AllocateTuplePointers(num_rows, mem_pool, &field_tuples));
  NullIndicatorOffset null_indicator_offset = slot_desc->null_indicator_offset();
  for (int row_idx = 0; row_idx < num_rows; ++row_idx) {
    const Tuple* tuple = get_tuple_fn(row_idx);
    bool is_null = tuple == nullptr || tuple->IsNull(null_indicator_offset);
    field_tuples[row_idx] = is_null ? nullptr : tuple;
  }
  std::shared_ptr<arrow::Buffer> arrow_null_buffer;
  RETURN_IF_ERROR(CreateArrowNullBuffer(arrow_null_buffer, num_rows, mem_pool,
      [field_tuples](int row_idx) { return field_tuples[row_idx] == nullptr; }));

  const TupleDescriptor* fields_tuple_desc = slot_desc->children_tuple_descriptor();
  DCHECK(fields_tuple_desc != nullptr);
  std::vector<std::shared_ptr<arrow::Array>> field_arrays;
  RETURN_IF_ERROR(CreateChildArrays(fields_tuple_desc, num_rows,
      [field_tuples](int row_idx) { return field_tuples[row_idx]; }, mem_pool,
      &field_arrays));
  std::vector<std::string> field_names;
  for (int field_idx = 0; field_idx < field_arrays.size(); ++field_idx) {
    field_names.push_back(Substitute("field$0", field_idx));
  }

  arrow::Result<std::shared_ptr<arrow::StructArray>> result =
      arrow::StructArray::Make(field_arrays, field_names, arrow_null_buffer);
  if (UNLIKELY(!result.ok())) return Status(result.status().message());
  arrow_array = result.ValueOrDie();
  return Status::OK();
}

template<typename GetTupleFn>
Status CreateArrowArrayFromTuples(std::shared_ptr<arrow::Array>& arrow_array,
    int num_rows, GetTupleFn get_tuple_fn, const SlotDescriptor* slot_desc,
    MemPool* mem_pool) {
  if (slot_desc->type().type == TYPE_STRUCT) {
    return CreateStructArray(arrow_array, num_rows,
        [&get_tuple_fn](int row_idx) { return get_tuple_fn(row_idx); }, slot_desc,
        mem_pool);
  }

  NullIndicatorOffset null_indicator_offset = slot_desc->null_indicator_offset();
  auto is_null_fn = [&get_tuple_fn, &null_indicator_offset](int row_idx) {
    const Tuple* tuple = get_tuple_fn(row_idx);
    return tuple == nullptr || tuple->IsNull(null_indicator_offset);
  };

  int tuple_offset = slot_desc->tuple_offset();
  auto get_slot_fn = [&get_tuple_fn, tuple_offset](int row_idx) {
    return get_tuple_fn(row_idx)->GetSlot(tuple_offset);
  };

  return CreateArrowArray(arrow_array, num_rows, slot_desc->type(), slot_desc,
      mem_pool, is_null_fn, get_slot_fn);
}

Status ArrowConverter::ConvertRowBatchToArrowRecordBatch(const RowBatch* row_batch,
    std::shared_ptr<arrow::RecordBatch>& record_batch, MemPool* mem_pool) {
  // Make arrow schema based on tuple descriptor.
  const RowDescriptor* row_desc = row_batch->row_desc();
  if (UNLIKELY(row_desc->num_tuples_no_inline() != 1)) {
    return Status(Substitute("Arrow conversion requires rows with exactly 1 tuple, "
        "got $0.", row_desc->num_tuples_no_inline()));
  }

  TupleDescriptor* tuple_desc = row_desc->tuple_descriptors()[0];
  auto get_tuple_fn = [row_batch](int row_idx) {
    return row_batch->GetRow(row_idx)->GetTuple(0);
  };
  std::vector<std::shared_ptr<arrow::Field>> arrow_fields;
  arrow_fields.reserve(tuple_desc->slots().size());
  std::vector<std::shared_ptr<arrow::Array>> arrow_arrays;
  arrow_arrays.reserve(tuple_desc->slots().size());

  for (int slot_idx = 0; slot_idx < tuple_desc->slots().size(); ++slot_idx) {
    const SlotDescriptor* slot_desc = tuple_desc->slots()[slot_idx];
    std::shared_ptr<arrow::Array> arrow_array;

    RETURN_IF_ERROR(CreateArrowArrayFromTuples(arrow_array, row_batch->num_rows(),
        get_tuple_fn, slot_desc, mem_pool));

    arrow_fields.push_back(arrow::field(Substitute("field$0", slot_idx),
        arrow_array->type()));
    arrow_arrays.push_back(arrow_array);
  }

  std::shared_ptr<arrow::Schema> arrow_schema = arrow::schema(arrow_fields);
  record_batch = arrow::RecordBatch::Make(arrow_schema, row_batch->num_rows(),
      arrow_arrays);

  return Status::OK();
}

Status ArrowConverter::ConvertRawValuesToArrowArray(const void** raw_values,
      int num_rows, std::shared_ptr<arrow::Array>& arrow_array, const ColumnType& type,
      MemPool* mem_pool) {
  auto is_null_fn = [raw_values](int row_idx) {
    return raw_values[row_idx] == nullptr;
  };
  auto get_slot_fn = [raw_values](int row_idx) {
    return raw_values[row_idx];
  };

  return CreateArrowArray(arrow_array, num_rows, type, nullptr, mem_pool, is_null_fn,
      get_slot_fn);
}

}
