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

#include <algorithm>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <gutil/strings/substitute.h>

#include "common/object-pool.h"
#include "exprs/scalar-expr-evaluator.h"
#include "exprs/slot-ref.h"
#include "exprs/timezone_db.h"
#include "gen-cpp/Descriptors_types.h"
#include "gen-cpp/Planner_types.h"
#include "gen-cpp/control_service.pb.h"
#include "rpc/thrift-util.h"
#include "runtime/collection-value.h"
#include "runtime/date-value.h"
#include "runtime/decimal-value.h"
#include "runtime/descriptors.h"
#include "runtime/fragment-state.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/runtime-state.h"
#include "runtime/string-value.h"
#include "runtime/test-env.h"
#include "runtime/timestamp-value.h"
#include "runtime/timestamp-value.inline.h"
#include "runtime/tuple-row.h"
#include "runtime/tuple.h"
#include "testutil/gtest-util.h"
#include "util/bit-util.h"

#include "common/names.h"

namespace impala {

static Status FromArrow(const arrow::Status& st) {
  return st.ok() ? Status::OK() : Status(st.ToString());
}

class PaimonRowBatchConverterTest : public testing::Test {
 protected:
  PaimonRowBatchConverterTest()
    : mem_pool_(&tracker_), expr_perm_pool_(&tracker_), expr_results_pool_(&tracker_) {}

  ~PaimonRowBatchConverterTest() {
    for (ScalarExprEvaluator* eval : evals_) eval->Close(runtime_state_.get());
    for (ScalarExpr* expr : exprs_) expr->Close();
    if (fragment_state_ != nullptr) fragment_state_->ReleaseResources();
    if (runtime_state_ != nullptr) runtime_state_->ReleaseResources();
    mem_pool_.FreeAll();
    expr_perm_pool_.FreeAll();
    expr_results_pool_.FreeAll();
  }

  virtual void SetUp() override {
    test_env_.reset(new TestEnv());
    ASSERT_OK(test_env_->Init());
  }

  /// Creates a tuple with one nullable slot per type and a SlotRef evaluator per slot.
  void Init(const vector<ColumnType>& types) {
    vector<TSlotDescriptor> slots;
    int offset = 0;
    for (int i = 0; i < types.size(); ++i) {
      TSlotDescriptor slot;
      slot.__set_id(i);
      slot.__set_parent(0);
      slot.__set_slotType(types[i].ToThrift());
      slot.__set_materializedPath(vector<int>(1, i));
      slot.__set_byteOffset(offset);
      slot.__set_slotIdx(i);
      slots.push_back(slot);
      offset += BitUtil::RoundUp(types[i].GetSlotSize(), 16);
    }
    const int num_null_bytes = BitUtil::Ceil(types.size(), 8);
    for (int i = 0; i < types.size(); ++i) {
      slots[i].__set_nullIndicatorByte(offset + i / 8);
      slots[i].__set_nullIndicatorBit(i % 8);
    }
    TDescriptorTable thrift_tbl;
    thrift_tbl.__set_slotDescriptors(slots);
    AddTuple(&thrift_tbl, offset + num_null_bytes, num_null_bytes);
    CreateDescTbl(thrift_tbl);
    for (SlotDescriptor* slot_desc : tuple_desc_->slots()) {
      SlotRef* expr = obj_pool_.Add(new SlotRef(slot_desc));
      ASSERT_OK(expr->Init(*row_desc_, true, fragment_state_));
      exprs_.push_back(expr);
      ScalarExprEvaluator* eval;
      ASSERT_OK(ScalarExprEvaluator::Create(*expr, runtime_state_.get(), &obj_pool_,
          &expr_perm_pool_, &expr_results_pool_, &eval));
      ASSERT_OK(eval->Open(runtime_state_.get()));
      evals_.push_back(eval);
    }
  }

  /// Adds a tuple descriptor with the next tuple id to 'tbl'.
  static void AddTuple(TDescriptorTable* tbl, int byte_size, int num_null_bytes) {
    TTupleDescriptor tuple;
    tuple.__set_id(tbl->tupleDescriptors.size());
    tuple.__set_byteSize(byte_size);
    tuple.__set_numNullBytes(num_null_bytes);
    tbl->tupleDescriptors.push_back(tuple);
  }

  /// Adds a slot descriptor with the next slot id to 'tbl'. 'item_tuple' is the item
  /// tuple of a collection slot or the tuple of the fields of a struct slot.
  static void AddSlot(TDescriptorTable* tbl, int parent, const ColumnType& type,
      int offset, int null_byte, int null_bit, int item_tuple = -1) {
    TSlotDescriptor slot;
    slot.__set_id(tbl->slotDescriptors.size());
    slot.__set_parent(parent);
    slot.__set_slotType(type.ToThrift());
    slot.__set_materializedPath(vector<int>());
    slot.__set_byteOffset(offset);
    slot.__set_nullIndicatorByte(null_byte);
    slot.__set_nullIndicatorBit(null_bit);
    slot.__set_slotIdx(tbl->slotDescriptors.size());
    if (item_tuple >= 0) slot.__set_itemTupleId(item_tuple);
    tbl->slotDescriptors.push_back(slot);
    tbl->__isset.slotDescriptors = true;
  }

  /// Creates the descriptor table and the runtime state. Rows consist of tuple 0.
  void CreateDescTbl(const TDescriptorTable& thrift_tbl) {
    TDescriptorTableSerialized serialized;
    ThriftSerializer serializer(false);
    ASSERT_OK(serializer.SerializeToString(&thrift_tbl, &serialized.thrift_desc_tbl));
    ASSERT_OK(DescriptorTbl::Create(&obj_pool_, serialized, &desc_tbl_));
    tuple_desc_ = desc_tbl_->GetTupleDescriptor(0);
    row_desc_.reset(new RowDescriptor(tuple_desc_, false));
    runtime_state_.reset(new RuntimeState(TQueryCtx(), test_env_->exec_env(), desc_tbl_));
    fragment_state_ = obj_pool_.Add(new FragmentState(runtime_state_->query_state(),
        *obj_pool_.Add(new TPlanFragment()), *obj_pool_.Add(new PlanFragmentCtxPB())));
  }

  /// Returns a collection of 'n' item tuples of 'item_desc' filled by 'fill'.
  template <typename FillFn>
  CollectionValue MakeCollection(const TupleDescriptor* item_desc, int n,
      const FillFn& fill) {
    const int size = item_desc->byte_size();
    CollectionValue coll;
    coll.ptr = mem_pool_.Allocate(std::max(1, n * size));
    memset(coll.ptr, 0, std::max(1, n * size));
    coll.num_tuples = n;
    for (int i = 0; i < n; ++i) fill(reinterpret_cast<Tuple*>(coll.ptr + i * size), i);
    return coll;
  }

  StringValue MakeString(const string& s) {
    char* ptr = reinterpret_cast<char*>(mem_pool_.Allocate(std::max<int>(1, s.size())));
    memcpy(ptr, s.data(), s.size());
    return StringValue(ptr, s.size());
  }

  /// Adds a row whose slot values are set by 'fill'.
  template <typename FillFn>
  void AddRow(const FillFn& fill) {
    Tuple* tuple = Tuple::Create(tuple_desc_->byte_size(), &mem_pool_);
    fill(tuple);
    TupleRow* row = reinterpret_cast<TupleRow*>(mem_pool_.Allocate(sizeof(Tuple*)));
    row->SetTuple(0, tuple);
    rows_.push_back(row);
  }

  void* Slot(Tuple* tuple, int i) { return tuple->GetSlot(SlotOffset(i)); }
  int SlotOffset(int i) { return tuple_desc_->slots()[i]->tuple_offset(); }
  void SetNull(Tuple* tuple, int i) {
    tuple->SetNull(tuple_desc_->slots()[i]->null_indicator_offset());
  }

  PaimonRowBatchConverter::Field MakeField(const string& name, int idx,
      const ColumnType& type, int ts_precision = -1, bool is_ltz = false) {
    PaimonRowBatchConverter::Field field;
    field.name = name;
    field.expr_idx = idx;
    field.type = type;
    PaimonRowBatchConverter::TypeNodeInfo info;
    info.timestamp_precision = ts_precision;
    info.is_timestamp_ltz = is_ltz;
    field.nodes.push_back(info);
    return field;
  }

  /// Returns a field of a complex type read from the slot 'slot_idx' of tuple 0.
  PaimonRowBatchConverter::Field MakeComplexField(const string& name, int slot_idx,
      vector<PaimonRowBatchConverter::TypeNodeInfo> nodes) {
    PaimonRowBatchConverter::Field field;
    field.name = name;
    field.expr_idx = slot_idx;
    field.slot_desc = tuple_desc_->slots()[slot_idx];
    field.tuple_idx = 0;
    field.type = field.slot_desc->type();
    field.nodes = std::move(nodes);
    return field;
  }

  ObjectPool obj_pool_;
  DescriptorTbl* desc_tbl_ = nullptr;
  boost::scoped_ptr<TestEnv> test_env_;
  std::unique_ptr<RuntimeState> runtime_state_;
  FragmentState* fragment_state_ = nullptr;
  MemTracker tracker_;
  MemPool mem_pool_;
  MemPool expr_perm_pool_;
  MemPool expr_results_pool_;
  TupleDescriptor* tuple_desc_ = nullptr;
  std::unique_ptr<RowDescriptor> row_desc_;
  vector<ScalarExpr*> exprs_;
  vector<ScalarExprEvaluator*> evals_;
  vector<TupleRow*> rows_;
};

TEST_F(PaimonRowBatchConverterTest, Primitives) {
  vector<ColumnType> types = {ColumnType(TYPE_BOOLEAN), ColumnType(TYPE_TINYINT),
      ColumnType(TYPE_SMALLINT), ColumnType(TYPE_INT), ColumnType(TYPE_BIGINT),
      ColumnType(TYPE_FLOAT), ColumnType(TYPE_DOUBLE)};
  Init(types);
  AddRow([this](Tuple* t) {
    *reinterpret_cast<bool*>(Slot(t, 0)) = true;
    *reinterpret_cast<int8_t*>(Slot(t, 1)) = -8;
    *reinterpret_cast<int16_t*>(Slot(t, 2)) = 1600;
    *reinterpret_cast<int32_t*>(Slot(t, 3)) = -320000;
    *reinterpret_cast<int64_t*>(Slot(t, 4)) = 6400000000L;
    *reinterpret_cast<float*>(Slot(t, 5)) = 1.5f;
    *reinterpret_cast<double*>(Slot(t, 6)) = -2.25;
  });
  AddRow([this, &types](Tuple* t) {
    for (int i = 0; i < types.size(); ++i) SetNull(t, i);
  });

  vector<PaimonRowBatchConverter::Field> fields;
  vector<int> field_idxs;
  for (int i = 0; i < types.size(); ++i) {
    fields.push_back(MakeField("f" + std::to_string(i), i, types[i]));
    field_idxs.push_back(i);
  }
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, rows_, field_idxs, arrow::default_memory_pool(),
      &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  ASSERT_EQ(2, out->length());
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  EXPECT_TRUE(s.field(0)->type()->Equals(arrow::boolean()));
  EXPECT_TRUE(static_cast<const arrow::BooleanArray&>(*s.field(0)).Value(0));
  EXPECT_EQ(-8, static_cast<const arrow::Int8Array&>(*s.field(1)).Value(0));
  EXPECT_EQ(1600, static_cast<const arrow::Int16Array&>(*s.field(2)).Value(0));
  EXPECT_EQ(-320000, static_cast<const arrow::Int32Array&>(*s.field(3)).Value(0));
  EXPECT_EQ(6400000000L, static_cast<const arrow::Int64Array&>(*s.field(4)).Value(0));
  EXPECT_EQ(1.5f, static_cast<const arrow::FloatArray&>(*s.field(5)).Value(0));
  EXPECT_EQ(-2.25, static_cast<const arrow::DoubleArray&>(*s.field(6)).Value(0));
  for (int i = 0; i < types.size(); ++i) {
    EXPECT_TRUE(s.field(i)->IsValid(0)) << i;
    EXPECT_TRUE(s.field(i)->IsNull(1)) << i;
  }
}

TEST_F(PaimonRowBatchConverterTest, StringsDecimalsAndDates) {
  vector<ColumnType> types = {ColumnType(TYPE_STRING), ColumnType::CreateVarcharType(10),
      ColumnType::CreateCharType(4), ColumnType::CreateDecimalType(9, 2),
      ColumnType::CreateDecimalType(38, 5), ColumnType(TYPE_DATE),
      ColumnType::CreateBinaryType()};
  Init(types);
  string str = "hello";
  string varchar = "vc";
  string bin("\x00\x01\x02", 3);
  AddRow([&, this](Tuple* t) {
    *reinterpret_cast<StringValue*>(Slot(t, 0)) =
        StringValue(const_cast<char*>(str.data()), str.size());
    *reinterpret_cast<StringValue*>(Slot(t, 1)) =
        StringValue(const_cast<char*>(varchar.data()), varchar.size());
    memcpy(Slot(t, 2), "ab  ", 4);
    *reinterpret_cast<Decimal4Value*>(Slot(t, 3)) = Decimal4Value(-12345);
    Decimal16Value d16(static_cast<__int128_t>(123456789012345678L) * 1000000);
    memcpy(Slot(t, 4), &d16, sizeof(d16));
    *reinterpret_cast<DateValue*>(Slot(t, 5)) = DateValue(2024, 2, 29);
    *reinterpret_cast<StringValue*>(Slot(t, 6)) =
        StringValue(const_cast<char*>(bin.data()), bin.size());
  });

  vector<PaimonRowBatchConverter::Field> fields;
  vector<int> field_idxs;
  for (int i = 0; i < types.size(); ++i) {
    fields.push_back(MakeField("f" + std::to_string(i), i, types[i]));
    field_idxs.push_back(i);
  }
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  EXPECT_TRUE(converter.arrow_type(0)->Equals(arrow::utf8()));
  EXPECT_TRUE(converter.arrow_type(1)->Equals(arrow::utf8()));
  EXPECT_TRUE(converter.arrow_type(2)->Equals(arrow::utf8()));
  EXPECT_TRUE(converter.arrow_type(3)->Equals(arrow::decimal128(9, 2)));
  EXPECT_TRUE(converter.arrow_type(4)->Equals(arrow::decimal128(38, 5)));
  EXPECT_TRUE(converter.arrow_type(5)->Equals(arrow::date32()));
  EXPECT_TRUE(converter.arrow_type(6)->Equals(arrow::binary()));
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, rows_, field_idxs, arrow::default_memory_pool(),
      &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  EXPECT_EQ("hello", static_cast<const arrow::StringArray&>(*s.field(0)).GetString(0));
  EXPECT_EQ("vc", static_cast<const arrow::StringArray&>(*s.field(1)).GetString(0));
  EXPECT_EQ("ab  ", static_cast<const arrow::StringArray&>(*s.field(2)).GetString(0));
  EXPECT_EQ("-123.45",
      static_cast<const arrow::Decimal128Array&>(*s.field(3)).FormatValue(0));
  EXPECT_EQ("1234567890123456780.00000",
      static_cast<const arrow::Decimal128Array&>(*s.field(4)).FormatValue(0));
  int32_t days;
  ASSERT_TRUE(DateValue(2024, 2, 29).ToDaysSinceEpoch(&days));
  EXPECT_EQ(days, static_cast<const arrow::Date32Array&>(*s.field(5)).Value(0));
  EXPECT_EQ(bin, static_cast<const arrow::BinaryArray&>(*s.field(6)).GetString(0));
}

TEST_F(PaimonRowBatchConverterTest, Timestamps) {
  vector<ColumnType> types(5, ColumnType(TYPE_TIMESTAMP));
  Init(types);
  TimestampValue ts = TimestampValue::ParseSimpleDateFormat(
      "2024-01-02 03:04:05.123456789");
  ASSERT_TRUE(ts.HasDateAndTime());
  AddRow([&, this](Tuple* t) {
    for (int i = 0; i < types.size(); ++i) {
      *reinterpret_cast<TimestampValue*>(Slot(t, i)) = ts;
    }
  });
  vector<PaimonRowBatchConverter::Field> fields = {
      MakeField("s", 0, types[0], 0), MakeField("ms", 1, types[1], 3),
      MakeField("us", 2, types[2], 6), MakeField("ns", 3, types[3], 9),
      MakeField("ltz", 4, types[4], 6, true)};
  ASSERT_OK(TimezoneDatabase::LoadZoneInfoBeTestOnly(
      Substitute("$0/testdata/tzdb_tiny", getenv("IMPALA_HOME"))));
  const Timezone* tz = TimezoneDatabase::FindTimezone("CET");
  ASSERT_TRUE(tz != nullptr);
  PaimonRowBatchConverter converter(fields, tz);
  ASSERT_OK(converter.Init());
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, rows_, {0, 1, 2, 3, 4},
      arrow::default_memory_pool(), &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  const int64_t secs = 1704164645L;
  auto value = [&s](int i) {
    return static_cast<const arrow::TimestampArray&>(*s.field(i)).Value(0);
  };
  EXPECT_EQ(secs, value(0));
  EXPECT_EQ(secs * 1000 + 123, value(1));
  EXPECT_EQ(secs * 1000000 + 123456, value(2));
  EXPECT_EQ(secs * 1000000000 + 123456789, value(3));
  // CET is UTC+1 in January.
  EXPECT_EQ((secs - 3600) * 1000000 + 123456, value(4));
}

TEST_F(PaimonRowBatchConverterTest, SubsetAndUnsupported) {
  vector<ColumnType> types = {ColumnType(TYPE_INT), ColumnType(TYPE_BIGINT)};
  Init(types);
  for (int i = 0; i < 3; ++i) {
    AddRow([this, i](Tuple* t) {
      *reinterpret_cast<int32_t*>(Slot(t, 0)) = i;
      *reinterpret_cast<int64_t*>(Slot(t, 1)) = i * 10;
    });
  }
  vector<PaimonRowBatchConverter::Field> fields = {
      MakeField("a", 0, types[0]), MakeField("b", 1, types[1])};
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  vector<TupleRow*> subset = {rows_[2], rows_[0]};
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals_, subset, {1}, arrow::default_memory_pool(), &out));
  const auto& s = static_cast<const arrow::StructArray&>(*out);
  ASSERT_EQ(1, s.num_fields());
  EXPECT_EQ("b", s.type()->field(0)->name());
  EXPECT_EQ(20, static_cast<const arrow::Int64Array&>(*s.field(0)).Value(0));
  EXPECT_EQ(0, static_cast<const arrow::Int64Array&>(*s.field(0)).Value(1));

  PaimonRowBatchConverter bad_precision(
      {MakeField("t", 0, ColumnType(TYPE_TIMESTAMP), 4)},
      &TimezoneDatabase::GetUtcTimezone());
  EXPECT_FALSE(bad_precision.Init().ok());
}

static ColumnType ArrayType(const ColumnType& item) {
  ColumnType type;
  type.type = TYPE_ARRAY;
  type.children.push_back(item);
  return type;
}

static ColumnType MapType(const ColumnType& key, const ColumnType& value) {
  ColumnType type;
  type.type = TYPE_MAP;
  type.children.push_back(key);
  type.children.push_back(value);
  return type;
}

static ColumnType StructType(
    const vector<string>& names, const vector<ColumnType>& children) {
  ColumnType type;
  type.type = TYPE_STRUCT;
  type.field_names = names;
  type.children = children;
  for (int i = 0; i < names.size(); ++i) type.field_ids.push_back(i + 1);
  return type;
}

TEST_F(PaimonRowBatchConverterTest, Collections) {
  const ColumnType array_type = ArrayType(ColumnType(TYPE_INT));
  const ColumnType map_type = MapType(ColumnType(TYPE_STRING), ColumnType(TYPE_INT));
  // Tuple 0: ARRAY<INT> at 0, MAP<STRING,INT> at 16, null indicators at 32.
  // Tuple 1: array items, INT at 0, null indicators at 4.
  // Tuple 2: map entries, STRING key at 0, INT value at 12, null indicators at 16.
  TDescriptorTable tbl;
  AddTuple(&tbl, 33, 1);
  AddTuple(&tbl, 5, 1);
  AddTuple(&tbl, 17, 1);
  AddSlot(&tbl, 0, array_type, 0, 32, 0, 1);
  AddSlot(&tbl, 1, ColumnType(TYPE_INT), 0, 4, 0);
  AddSlot(&tbl, 0, map_type, 16, 32, 1, 2);
  AddSlot(&tbl, 2, ColumnType(TYPE_STRING), 0, 16, 0);
  AddSlot(&tbl, 2, ColumnType(TYPE_INT), 12, 16, 1);
  CreateDescTbl(tbl);
  const TupleDescriptor* items = desc_tbl_->GetTupleDescriptor(1);
  const TupleDescriptor* entries = desc_tbl_->GetTupleDescriptor(2);
  const SlotDescriptor* item = items->slots()[0];
  const SlotDescriptor* key = entries->slots()[0];
  const SlotDescriptor* value = entries->slots()[1];

  auto set_array = [&, this](Tuple* t, const vector<int>& values, int null_idx) {
    *reinterpret_cast<CollectionValue*>(Slot(t, 0)) = MakeCollection(items,
        values.size(), [&](Tuple* it, int i) {
          if (i == null_idx) {
            it->SetNull(item->null_indicator_offset());
          } else {
            *reinterpret_cast<int32_t*>(it->GetSlot(item->tuple_offset())) = values[i];
          }
        });
  };
  auto set_map = [&, this](Tuple* t, const vector<string>& keys, int null_key_idx,
                     int null_value_idx) {
    *reinterpret_cast<CollectionValue*>(Slot(t, 1)) = MakeCollection(entries,
        keys.size(), [&, this](Tuple* it, int i) {
          if (i == null_key_idx) {
            it->SetNull(key->null_indicator_offset());
          } else {
            *reinterpret_cast<StringValue*>(it->GetSlot(key->tuple_offset())) =
                MakeString(keys[i]);
          }
          if (i == null_value_idx) {
            it->SetNull(value->null_indicator_offset());
          } else {
            *reinterpret_cast<int32_t*>(it->GetSlot(value->tuple_offset())) = i + 1;
          }
        });
  };
  // ([1, NULL, 3], {"a": 1, "b": NULL}), ([], NULL), (NULL, {})
  AddRow([&](Tuple* t) {
    set_array(t, {1, 0, 3}, 1);
    set_map(t, {"a", "b"}, -1, 1);
  });
  AddRow([&, this](Tuple* t) {
    set_array(t, {}, -1);
    SetNull(t, 1);
  });
  AddRow([&, this](Tuple* t) {
    SetNull(t, 0);
    set_map(t, {}, -1, -1);
  });

  vector<PaimonRowBatchConverter::Field> fields = {
      MakeComplexField("arr", 0, {{}, {}}), MakeComplexField("m", 1, {{}, {}, {}})};
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  EXPECT_TRUE(converter.arrow_type(0)->Equals(arrow::list(arrow::int32())));
  EXPECT_TRUE(converter.arrow_type(1)->Equals(arrow::map(arrow::utf8(), arrow::int32())));
  vector<ScalarExprEvaluator*> evals(2, nullptr);
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals, rows_, {0, 1}, arrow::default_memory_pool(), &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  const auto& s = static_cast<const arrow::StructArray&>(*out);

  const auto& list = static_cast<const arrow::ListArray&>(*s.field(0));
  const auto& list_values = static_cast<const arrow::Int32Array&>(*list.values());
  ASSERT_EQ(3, list.length());
  EXPECT_EQ(3, list.value_length(0));
  EXPECT_EQ(1, list_values.Value(list.value_offset(0)));
  EXPECT_TRUE(list_values.IsNull(list.value_offset(0) + 1));
  EXPECT_EQ(3, list_values.Value(list.value_offset(0) + 2));
  EXPECT_TRUE(list.IsValid(1));
  EXPECT_EQ(0, list.value_length(1));
  EXPECT_TRUE(list.IsNull(2));

  const auto& map = static_cast<const arrow::MapArray&>(*s.field(1));
  const auto& map_keys = static_cast<const arrow::StringArray&>(*map.keys());
  const auto& map_items = static_cast<const arrow::Int32Array&>(*map.items());
  ASSERT_EQ(3, map.length());
  EXPECT_EQ(2, map.value_length(0));
  EXPECT_EQ("a", map_keys.GetString(map.value_offset(0)));
  EXPECT_EQ(1, map_items.Value(map.value_offset(0)));
  EXPECT_EQ("b", map_keys.GetString(map.value_offset(0) + 1));
  EXPECT_TRUE(map_items.IsNull(map.value_offset(0) + 1));
  EXPECT_TRUE(map.IsNull(1));
  EXPECT_TRUE(map.IsValid(2));
  EXPECT_EQ(0, map.value_length(2));

  // NULL map keys cannot be written.
  AddRow([&](Tuple* t) {
    SetNull(t, 0);
    set_map(t, {"", "c"}, 0, -1);
  });
  Status status = converter.ConvertField(1, nullptr, {rows_.back()},
      arrow::default_memory_pool(), &out);
  EXPECT_FALSE(status.ok());
  EXPECT_STR_CONTAINS(status.GetDetail(), "NULL map key");
}

TEST_F(PaimonRowBatchConverterTest, Structs) {
  const ColumnType string_array = ArrayType(ColumnType(TYPE_STRING));
  const ColumnType s_type =
      StructType({"a", "b"}, {ColumnType(TYPE_INT), string_array});
  const ColumnType item_type =
      StructType({"x", "ts"}, {ColumnType(TYPE_INT), ColumnType(TYPE_TIMESTAMP)});
  const ColumnType arr_type = ArrayType(item_type);
  // Tuple 0: STRUCT<a:INT,b:ARRAY<STRING>> with fields a at 0 and b at 8,
  //     ARRAY<STRUCT<x:INT,ts:TIMESTAMP>> at 24, null indicators at 40.
  // Tuple 1: fields of the struct, stored in tuple 0.
  // Tuple 2: items of b, STRING at 0, null indicators at 12.
  // Tuple 3: items of the array, a struct with fields x at 0 and ts at 8, null
  //     indicators at 24.
  // Tuple 4: fields of the array item struct, stored in tuple 3.
  TDescriptorTable tbl;
  AddTuple(&tbl, 41, 1);
  AddTuple(&tbl, 0, 0);
  AddTuple(&tbl, 13, 1);
  AddTuple(&tbl, 25, 1);
  AddTuple(&tbl, 0, 0);
  AddSlot(&tbl, 0, s_type, 0, 40, 0, 1);
  AddSlot(&tbl, 1, ColumnType(TYPE_INT), 0, 40, 1);
  AddSlot(&tbl, 1, string_array, 8, 40, 2, 2);
  AddSlot(&tbl, 2, ColumnType(TYPE_STRING), 0, 12, 0);
  AddSlot(&tbl, 0, arr_type, 24, 40, 3, 3);
  AddSlot(&tbl, 3, item_type, 0, 24, 0, 4);
  AddSlot(&tbl, 4, ColumnType(TYPE_INT), 0, 24, 1);
  AddSlot(&tbl, 4, ColumnType(TYPE_TIMESTAMP), 8, 24, 2);
  CreateDescTbl(tbl);
  const TupleDescriptor* s_fields = desc_tbl_->GetTupleDescriptor(1);
  const SlotDescriptor* a_slot = s_fields->slots()[0];
  const SlotDescriptor* b_slot = s_fields->slots()[1];
  const TupleDescriptor* b_items = desc_tbl_->GetTupleDescriptor(2);
  const SlotDescriptor* b_item = b_items->slots()[0];
  const SlotDescriptor* arr_slot = tuple_desc_->slots()[1];
  const TupleDescriptor* arr_items = desc_tbl_->GetTupleDescriptor(3);
  const SlotDescriptor* item_slot = arr_items->slots()[0];
  const TupleDescriptor* item_fields = desc_tbl_->GetTupleDescriptor(4);
  const SlotDescriptor* x_slot = item_fields->slots()[0];
  const SlotDescriptor* ts_slot = item_fields->slots()[1];

  TimestampValue ts = TimestampValue::ParseSimpleDateFormat("2024-01-02 03:04:05.5");
  ASSERT_TRUE(ts.HasDateAndTime());
  // ({a: 7, b: ["p", NULL]}, [{x: 1, ts: ts}, NULL, {x: NULL, ts: NULL}])
  AddRow([&, this](Tuple* t) {
    *reinterpret_cast<int32_t*>(t->GetSlot(a_slot->tuple_offset())) = 7;
    *reinterpret_cast<CollectionValue*>(t->GetSlot(b_slot->tuple_offset())) =
        MakeCollection(b_items, 2, [&, this](Tuple* it, int i) {
          if (i == 1) {
            it->SetNull(b_item->null_indicator_offset());
          } else {
            *reinterpret_cast<StringValue*>(it->GetSlot(b_item->tuple_offset())) =
                MakeString("p");
          }
        });
    *reinterpret_cast<CollectionValue*>(t->GetSlot(arr_slot->tuple_offset())) =
        MakeCollection(arr_items, 3, [&](Tuple* it, int i) {
          if (i == 0) {
            *reinterpret_cast<int32_t*>(it->GetSlot(x_slot->tuple_offset())) = 1;
            *reinterpret_cast<TimestampValue*>(it->GetSlot(ts_slot->tuple_offset())) =
                ts;
          } else if (i == 1) {
            it->SetNull(item_slot->null_indicator_offset());
          } else {
            it->SetNull(x_slot->null_indicator_offset());
            it->SetNull(ts_slot->null_indicator_offset());
          }
        });
  });
  // ({a: NULL, b: NULL}, NULL)
  AddRow([&, this](Tuple* t) {
    t->SetNull(a_slot->null_indicator_offset());
    t->SetNull(b_slot->null_indicator_offset());
    SetNull(t, 1);
  });
  // (NULL, [])
  AddRow([&, this](Tuple* t) {
    SetNull(t, 0);
    *reinterpret_cast<CollectionValue*>(t->GetSlot(arr_slot->tuple_offset())) =
        MakeCollection(arr_items, 0, [](Tuple*, int) {});
  });

  PaimonRowBatchConverter::TypeNodeInfo ts_info;
  ts_info.timestamp_precision = 3;
  vector<PaimonRowBatchConverter::Field> fields = {
      MakeComplexField("s", 0, {{}, {}, {}, {}}),
      MakeComplexField("arr", 1, {{}, {}, {}, ts_info})};
  PaimonRowBatchConverter converter(fields, &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(converter.Init());
  EXPECT_TRUE(converter.arrow_type(0)->Equals(arrow::struct_({
      arrow::field("a", arrow::int32()),
      arrow::field("b", arrow::list(arrow::utf8()))})));
  EXPECT_TRUE(converter.arrow_type(1)->Equals(arrow::list(arrow::struct_({
      arrow::field("x", arrow::int32()),
      arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI))}))));
  vector<ScalarExprEvaluator*> evals(2, nullptr);
  std::shared_ptr<arrow::Array> out;
  ASSERT_OK(converter.Convert(evals, rows_, {0, 1}, arrow::default_memory_pool(), &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  const auto& s = static_cast<const arrow::StructArray&>(*out);

  const auto& st = static_cast<const arrow::StructArray&>(*s.field(0));
  const auto& a = static_cast<const arrow::Int32Array&>(*st.field(0));
  const auto& b = static_cast<const arrow::ListArray&>(*st.field(1));
  const auto& b_values = static_cast<const arrow::StringArray&>(*b.values());
  EXPECT_TRUE(st.IsValid(0));
  EXPECT_EQ(7, a.Value(0));
  EXPECT_EQ(2, b.value_length(0));
  EXPECT_EQ("p", b_values.GetString(b.value_offset(0)));
  EXPECT_TRUE(b_values.IsNull(b.value_offset(0) + 1));
  EXPECT_TRUE(st.IsValid(1));
  EXPECT_TRUE(a.IsNull(1));
  EXPECT_TRUE(b.IsNull(1));
  EXPECT_TRUE(st.IsNull(2));

  const auto& arr = static_cast<const arrow::ListArray&>(*s.field(1));
  const auto& items = static_cast<const arrow::StructArray&>(*arr.values());
  const auto& x = static_cast<const arrow::Int32Array&>(*items.field(0));
  const auto& ts_values = static_cast<const arrow::TimestampArray&>(*items.field(1));
  EXPECT_EQ(3, arr.value_length(0));
  const int off = arr.value_offset(0);
  EXPECT_EQ(1, x.Value(off));
  EXPECT_EQ(1704164645L * 1000 + 500, ts_values.Value(off));
  EXPECT_TRUE(items.IsNull(off + 1));
  EXPECT_TRUE(items.IsValid(off + 2));
  EXPECT_TRUE(x.IsNull(off + 2));
  EXPECT_TRUE(ts_values.IsNull(off + 2));
  EXPECT_TRUE(arr.IsNull(1));
  EXPECT_TRUE(arr.IsValid(2));
  EXPECT_EQ(0, arr.value_length(2));

  // A NULL literal produces NULL values.
  PaimonRowBatchConverter::Field null_field = fields[0];
  null_field.slot_desc = nullptr;
  PaimonRowBatchConverter null_converter({null_field},
      &TimezoneDatabase::GetUtcTimezone());
  ASSERT_OK(null_converter.Init());
  ASSERT_OK(null_converter.ConvertField(0, nullptr, rows_,
      arrow::default_memory_pool(), &out));
  ASSERT_OK(FromArrow(out->ValidateFull()));
  EXPECT_EQ(3, out->null_count());

  // The number of type nodes must match the type.
  PaimonRowBatchConverter bad_nodes({MakeComplexField("s", 0, {{}, {}})},
      &TimezoneDatabase::GetUtcTimezone());
  EXPECT_FALSE(bad_nodes.Init().ok());
}

} // namespace impala
