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

#include <iostream>

#include <arrow/api.h>

#include "common/init.h"
#include "exec/arrow-converter.h"
#include "runtime/descriptors.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "runtime/query-state.h"
#include "runtime/row-batch.h"
#include "runtime/test-env.h"
#include "runtime/tuple-row.h"
#include "service/fe-support.h"
#include "testutil/desc-tbl-builder.h"
#include "util/benchmark.h"

#include "common/names.h"

using namespace impala;

// Benchmark tests for converting arrow record batch into impala tuple batch.

// Machine Info: Intel(R) Core(TM) i9-14900K
// Arrow To Impala:
// Function  iters/ms   10%ile   50%ile   90%ile     10%ile     50%ile     90%ile
//                                                (relative) (relative) (relative)
// -------------------------------------------------------------------------------
//     Int8           1.14e+03 1.17e+03  1.2e+03         1X         1X         1X
//    Int16           1.08e+03  1.1e+03 1.14e+03     0.945X     0.947X     0.947X
//    Int32           1.07e+03 1.09e+03 1.11e+03     0.934X     0.939X     0.927X
//    Int64           1.07e+03 1.09e+03 1.11e+03     0.936X     0.935X     0.924X
//    Mixed                271      277      281     0.238X     0.237X     0.234X
//
// Arrow To Arrow:
// Function  iters/ms   10%ile   50%ile   90%ile     10%ile     50%ile     90%ile
//                                                (relative) (relative) (relative)
// -------------------------------------------------------------------------------
//     Int8           5.51e+03 5.56e+03 5.64e+03         1X         1X         1X
//    Int16            5.4e+03 5.45e+03 5.53e+03     0.979X     0.979X     0.981X
//    Int32           5.24e+03 5.31e+03 5.36e+03      0.95X     0.954X      0.95X
//    Int64           4.91e+03 4.95e+03 5.01e+03     0.891X     0.891X     0.889X
//    Mixed           1.44e+03 1.46e+03 1.48e+03     0.261X     0.262X     0.263X

// Impala To Arrow:
// Function  iters/ms   10%ile   50%ile   90%ile     10%ile     50%ile     90%ile
//                                                (relative) (relative) (relative)
// -------------------------------------------------------------------------------
//      Int8                531      538      547         1X         1X         1X
//     Int16                481      504      514     0.907X     0.936X     0.939X
//     Int32                435      451      460     0.819X     0.837X     0.841X
//     Int64                357      372      385     0.672X     0.692X     0.703X
//     Mixed               97.7     99.9      102     0.184X     0.186X     0.187X

constexpr int NUM_ROWS = 1024;

template<typename T, typename BuilderT>
static arrow::Status BuildArrowArray(std::shared_ptr<arrow::Array>& array) {
  BuilderT builder;
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    ARROW_RETURN_NOT_OK(builder.Append((T)row_idx));
  }
  ARROW_ASSIGN_OR_RAISE(array, builder.Finish());

  return arrow::Status::OK();
}

// Zeroed, so that all null indicators are cleared.
static uint8_t* AllocateTuples(MemPool* mem_pool, const TupleDescriptor* tuple_desc) {
  int size = NUM_ROWS * tuple_desc->byte_size();
  uint8_t* tuple_mem = mem_pool->Allocate(size);
  memset(tuple_mem, 0, size);
  return tuple_mem;
}

template<typename T>
static void FillRowBatchSlot(uint8_t* tuple_mem, int tuple_size,
    SlotDescriptor* slot_desc) {
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + row_idx * tuple_size);
    void* slot = tuple->GetSlot(slot_desc->tuple_offset());
    *reinterpret_cast<T*>(slot) = (T)row_idx;
  }
}

static RowBatch* CreateRowBatch(ObjectPool* obj_pool, RowDescriptor* row_desc,
    MemTracker* tracker, uint8_t* tuple_mem, int tuple_size) {
  RowBatch* batch = obj_pool->Add(new RowBatch(row_desc, NUM_ROWS, tracker));
  for (int row_idx = 0; row_idx < NUM_ROWS; ++row_idx) {
    batch->AddRow();
    TupleRow* row = batch->GetRow(row_idx);
    Tuple* tuple = reinterpret_cast<Tuple*>(tuple_mem + row_idx * tuple_size);
    row->SetTuple(0, tuple);
    batch->CommitLastRow();
  }
  return batch;
}

struct ArrowToImpalaBenchmarkData {
  std::shared_ptr<arrow::RecordBatch> record_batch;
  ArrowToTupleConverter converter;
  uint8_t* tuple_mem;
  MemPool* mem_pool;

  ArrowToImpalaBenchmarkData(const std::shared_ptr<arrow::RecordBatch>& record_batch,
      const TupleDescriptor* tuple_desc, uint8_t* tuple_mem, MemPool* mem_pool)
    : record_batch(record_batch), converter(tuple_desc), tuple_mem(tuple_mem),
      mem_pool(mem_pool) {
  }
};

void TestArrowToImpalaIntConversion(int batch_size, void* d) {
  ArrowToImpalaBenchmarkData* data = static_cast<ArrowToImpalaBenchmarkData*>(d);
  for (int i = 0; i < batch_size; ++i) {
    Status status = data->converter.Convert(
        *data->record_batch, data->tuple_mem, data->mem_pool);

    if (UNLIKELY(!status.ok())) {
      cout << "Could not convert arrow record batch to tuple batch: "
          << status.GetDetail() << endl;
      return;
    }
  }
}

// Make a copy of an arrow record batch, to compare performance with conversion.
struct ArrowCopyBenchmarkData {
  std::shared_ptr<arrow::RecordBatch> record_batch;

  ArrowCopyBenchmarkData(const std::shared_ptr<arrow::RecordBatch>& record_batch)
      : record_batch(record_batch) {
  }
};

static arrow::Result<std::shared_ptr<arrow::RecordBatch>> CopyArrowRecordBatch(
    const std::shared_ptr<arrow::RecordBatch>& record_batch) {
  // Make a deep copy of all columns.
  std::vector<std::shared_ptr<arrow::Array>> new_columns;
  new_columns.reserve(record_batch->num_columns());
  for (int column_idx = 0; column_idx < record_batch->num_columns(); ++column_idx) {
    const std::shared_ptr<arrow::ArrayData>& array_data =
        record_batch->column(column_idx)->data();
    std::vector<std::shared_ptr<arrow::Buffer>> new_buffers;
    new_buffers.reserve(array_data->buffers.size());
    for (const std::shared_ptr<arrow::Buffer>& buffer : array_data->buffers) {
      if (buffer == nullptr) {
        new_buffers.push_back(nullptr);
        continue;
      }

      ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Buffer> new_buffer,
          arrow::AllocateBuffer(buffer->size()));
      memcpy(new_buffer->mutable_data(), buffer->data(), buffer->size());
      new_buffers.push_back(std::move(new_buffer));
    }
    std::shared_ptr<arrow::ArrayData> new_array_data = arrow::ArrayData::Make(
        array_data->type, array_data->length, new_buffers, array_data->null_count,
        array_data->offset);
    new_columns.push_back(arrow::MakeArray(new_array_data));
  }
  return arrow::RecordBatch::Make(record_batch->schema(), record_batch->num_rows(),
      new_columns);
}

void TestArrowToArrowCopy(int batch_size, void* d) {
  ArrowCopyBenchmarkData* data = static_cast<ArrowCopyBenchmarkData*>(d);
  for (int i = 0; i < batch_size; ++i) {
    arrow::Result<std::shared_ptr<arrow::RecordBatch>> result =
        CopyArrowRecordBatch(data->record_batch);
    if (UNLIKELY(!result.ok())) {
      cout << "Could not copy arrow record batch: " << result.status().ToString() << endl;
      return;
    }
  }
}

struct ImpalaToArrowBenchmarkData {
  RowBatch* row_batch;
  MemPool* mem_pool;

  ImpalaToArrowBenchmarkData(RowBatch* row_batch, MemPool* mem_pool) :
      row_batch(row_batch), mem_pool(mem_pool) {
  }
};

void TestImpalaToArrowIntConversion(int batch_size, void* d) {
  ImpalaToArrowBenchmarkData* data = static_cast<ImpalaToArrowBenchmarkData*>(d);
  for (int i = 0; i < batch_size; ++i) {
    std::shared_ptr<arrow::RecordBatch> arrow_record_batch;
    Status status = ArrowConverter::ConvertRowBatchToArrowRecordBatch(data->row_batch,
        arrow_record_batch, data->mem_pool);

    if (UNLIKELY(!status.ok())) {
      cout << "Could not convert tuple batch to arrow record batch.";
      return;
    }
    // The record batch is discarded, so its memory can be reused.
    data->mem_pool->Clear();
  }
}

int main(int argc, char** argv) {
  auto common_runtime_ctx =
      impala::InitCommonRuntime(argc, argv, true, impala::TestInfo::BE_TEST);
  cout << Benchmark::GetMachineInfo() << endl;
  impala::InitFeSupport();

  Status status;
  RuntimeState* state;
  TestEnv test_env;
  status = test_env.Init();
  if (!status.ok()) {
    cout << "Could not init TestEnv";
    return -1;
  }
  status = test_env.CreateQueryState(0, nullptr, &state);
  if (!status.ok()) {
    cout << "Could not create RuntimeState";
    return -1;
  }
  QueryState* qs = state->query_state();

  MemTracker tracker;
  MemPool mem_pool(&tracker);

  arrow::Status arrow_status;
  vector<TTupleId> tuple_ids(1, static_cast<TTupleId>(0));
  vector<bool> nullable_tuples(1, false);

  std::shared_ptr<arrow::Array> int8_array;
  arrow_status = BuildArrowArray<int8_t, arrow::Int8Builder>(int8_array);
  if (!arrow_status.ok()) {
    cout << "Could not create arrow int8 array.";
    return -1;
  }
  std::shared_ptr<arrow::Field> int8_field = arrow::field("field_int8", arrow::int8());
  std::shared_ptr<arrow::Schema> int8_schema = arrow::schema({int8_field});
  std::shared_ptr<arrow::RecordBatch> int8_record_batch = arrow::RecordBatch::Make(
      int8_schema, NUM_ROWS, {int8_array});
  DescriptorTblBuilder int8_tbl_builder(test_env.exec_env()->frontend(), qs->obj_pool());
  int8_tbl_builder.DeclareTuple() << TYPE_TINYINT;
  RowDescriptor* int8_row_desc = qs->obj_pool()->Add(
      new RowDescriptor(*int8_tbl_builder.Build(), tuple_ids, nullable_tuples));
  TupleDescriptor* int8_tuple_desc = int8_row_desc->tuple_descriptors()[0];

  std::shared_ptr<arrow::Array> int16_array;
  arrow_status = BuildArrowArray<int16_t, arrow::Int16Builder>(int16_array);
  if (!arrow_status.ok()) {
    cout << "Could not create arrow int16 array.";
    return -1;
  }
  std::shared_ptr<arrow::Field> int16_field = arrow::field("field_int16", arrow::int16());
  std::shared_ptr<arrow::Schema> int16_schema = arrow::schema({int16_field});
  std::shared_ptr<arrow::RecordBatch> int16_record_batch = arrow::RecordBatch::Make(
      int16_schema, NUM_ROWS, {int16_array});
  DescriptorTblBuilder int16_tbl_builder(test_env.exec_env()->frontend(), qs->obj_pool());
  int16_tbl_builder.DeclareTuple() << TYPE_SMALLINT;
  RowDescriptor* int16_row_desc = qs->obj_pool()->Add(
      new RowDescriptor(*int16_tbl_builder.Build(), tuple_ids, nullable_tuples));
  TupleDescriptor* int16_tuple_desc = int16_row_desc->tuple_descriptors()[0];

  std::shared_ptr<arrow::Array> int32_array;
  arrow_status = BuildArrowArray<int32_t, arrow::Int32Builder>(int32_array);
  if (!arrow_status.ok()) {
    cout << "Could not create arrow int32 array.";
    return -1;
  }
  std::shared_ptr<arrow::Field> int32_field = arrow::field("field_int32", arrow::int32());
  std::shared_ptr<arrow::Schema> int32_schema = arrow::schema({int32_field});
  std::shared_ptr<arrow::RecordBatch> int32_record_batch = arrow::RecordBatch::Make(
      int32_schema, NUM_ROWS, {int32_array});
  DescriptorTblBuilder int32_tbl_builder(test_env.exec_env()->frontend(), qs->obj_pool());
  int32_tbl_builder.DeclareTuple() << TYPE_INT;
  RowDescriptor* int32_row_desc = qs->obj_pool()->Add(
      new RowDescriptor(*int32_tbl_builder.Build(), tuple_ids, nullable_tuples));
  TupleDescriptor* int32_tuple_desc = int32_row_desc->tuple_descriptors()[0];

  std::shared_ptr<arrow::Array> int64_array;
  arrow_status = BuildArrowArray<int64_t, arrow::Int64Builder>(int64_array);
  if (!arrow_status.ok()) {
    cout << "Could not create arrow int64 array.";
    return -1;
  }
  std::shared_ptr<arrow::Field> int64_field = arrow::field("field_int64", arrow::int64());
  std::shared_ptr<arrow::Schema> int64_schema = arrow::schema({int64_field});
  std::shared_ptr<arrow::RecordBatch> int64_record_batch = arrow::RecordBatch::Make(
      int64_schema, NUM_ROWS, {int64_array});
  DescriptorTblBuilder int64_tbl_builder(test_env.exec_env()->frontend(), qs->obj_pool());
  int64_tbl_builder.DeclareTuple() << TYPE_BIGINT;
  RowDescriptor* int64_row_desc = qs->obj_pool()->Add(
      new RowDescriptor(*int64_tbl_builder.Build(), tuple_ids, nullable_tuples));
  TupleDescriptor* int64_tuple_desc = int64_row_desc->tuple_descriptors()[0];

  std::shared_ptr<arrow::Schema> mixed_schema = arrow::schema({int8_field, int16_field,
      int32_field, int64_field});
  std::shared_ptr<arrow::RecordBatch> mixed_record_batch = arrow::RecordBatch::Make(
      mixed_schema, NUM_ROWS, {int8_array, int16_array, int32_array, int64_array});
  DescriptorTblBuilder mixed_tbl_builder(test_env.exec_env()->frontend(), qs->obj_pool());
  mixed_tbl_builder.DeclareTuple() << TYPE_TINYINT << TYPE_SMALLINT << TYPE_INT
      << TYPE_BIGINT;
  RowDescriptor* mixed_row_desc = qs->obj_pool()->Add(
      new RowDescriptor(*mixed_tbl_builder.Build(), tuple_ids, nullable_tuples));
  TupleDescriptor* mixed_tuple_desc = mixed_row_desc->tuple_descriptors()[0];

  // Allocate enough memory for tuples to fit in each case.
  uint8_t* tuple_mem = mem_pool.Allocate(NUM_ROWS * 4 * sizeof(int64_t));

  ArrowToImpalaBenchmarkData arrow_to_impala_int8_data(int8_record_batch, int8_tuple_desc,
      tuple_mem, &mem_pool);
  ArrowToImpalaBenchmarkData arrow_to_impala_int16_data(int16_record_batch,
      int16_tuple_desc, tuple_mem, &mem_pool);
  ArrowToImpalaBenchmarkData arrow_to_impala_int32_data(int32_record_batch,
      int32_tuple_desc, tuple_mem, &mem_pool);
  ArrowToImpalaBenchmarkData arrow_to_impala_int64_data(int64_record_batch,
      int64_tuple_desc, tuple_mem, &mem_pool);
  ArrowToImpalaBenchmarkData arrow_to_impala_mixed_data(mixed_record_batch,
      mixed_tuple_desc, tuple_mem, &mem_pool);
  for (ArrowToImpalaBenchmarkData* data :
      {&arrow_to_impala_int8_data, &arrow_to_impala_int16_data,
       &arrow_to_impala_int32_data, &arrow_to_impala_int64_data,
       &arrow_to_impala_mixed_data}) {
    status = data->converter.Init(state);
    if (!status.ok()) {
      cout << "Could not init converter: " << status.GetDetail() << endl;
      return -1;
    }
  }

  Benchmark arrow_to_impala_suite("Arrow To Impala");
  arrow_to_impala_suite.AddBenchmark("Int8", TestArrowToImpalaIntConversion,
      &arrow_to_impala_int8_data);
  arrow_to_impala_suite.AddBenchmark("Int16", TestArrowToImpalaIntConversion,
      &arrow_to_impala_int16_data);
  arrow_to_impala_suite.AddBenchmark("Int32", TestArrowToImpalaIntConversion,
      &arrow_to_impala_int32_data);
  arrow_to_impala_suite.AddBenchmark("Int64", TestArrowToImpalaIntConversion,
      &arrow_to_impala_int64_data);
  arrow_to_impala_suite.AddBenchmark("Mixed", TestArrowToImpalaIntConversion,
      &arrow_to_impala_mixed_data);
  cout << arrow_to_impala_suite.Measure() << endl;

  ArrowCopyBenchmarkData arrow_int8_data(int8_record_batch);
  ArrowCopyBenchmarkData arrow_int16_data(int16_record_batch);
  ArrowCopyBenchmarkData arrow_int32_data(int32_record_batch);
  ArrowCopyBenchmarkData arrow_int64_data(int64_record_batch);
  ArrowCopyBenchmarkData arrow_mixed_data(mixed_record_batch);

  Benchmark arrow_to_arrow_suite("Arrow To Arrow");
  arrow_to_arrow_suite.AddBenchmark("Int8", TestArrowToArrowCopy, &arrow_int8_data);
  arrow_to_arrow_suite.AddBenchmark("Int16", TestArrowToArrowCopy, &arrow_int16_data);
  arrow_to_arrow_suite.AddBenchmark("Int32", TestArrowToArrowCopy, &arrow_int32_data);
  arrow_to_arrow_suite.AddBenchmark("Int64", TestArrowToArrowCopy, &arrow_int64_data);
  arrow_to_arrow_suite.AddBenchmark("Mixed", TestArrowToArrowCopy, &arrow_mixed_data);
  cout << arrow_to_arrow_suite.Measure() << endl;

  ObjectPool obj_pool;
  // Separate pool for the arrow buffers, as it is cleared after each conversion.
  MemPool arrow_mem_pool(&tracker);
  uint8_t* int8_tuple_mem = AllocateTuples(&mem_pool, int8_tuple_desc);
  FillRowBatchSlot<int8_t>(int8_tuple_mem, int8_tuple_desc->byte_size(),
      int8_tuple_desc->slots()[0]);
  RowBatch* int8_row_batch = CreateRowBatch(&obj_pool, int8_row_desc, &tracker,
     int8_tuple_mem, int8_tuple_desc->byte_size());
  ImpalaToArrowBenchmarkData impala_to_arrow_int8_data(int8_row_batch, &arrow_mem_pool);

  uint8_t* int16_tuple_mem = AllocateTuples(&mem_pool, int16_tuple_desc);
  FillRowBatchSlot<int16_t>(int16_tuple_mem, int16_tuple_desc->byte_size(),
      int16_tuple_desc->slots()[0]);
  RowBatch* int16_row_batch = CreateRowBatch(&obj_pool, int16_row_desc, &tracker,
     int16_tuple_mem, int16_tuple_desc->byte_size());
  ImpalaToArrowBenchmarkData impala_to_arrow_int16_data(int16_row_batch, &arrow_mem_pool);

  uint8_t* int32_tuple_mem = AllocateTuples(&mem_pool, int32_tuple_desc);
  FillRowBatchSlot<int32_t>(int32_tuple_mem, int32_tuple_desc->byte_size(),
      int32_tuple_desc->slots()[0]);
  RowBatch* int32_row_batch = CreateRowBatch(&obj_pool, int32_row_desc, &tracker,
     int32_tuple_mem, int32_tuple_desc->byte_size());
  ImpalaToArrowBenchmarkData impala_to_arrow_int32_data(int32_row_batch, &arrow_mem_pool);

  uint8_t* int64_tuple_mem = AllocateTuples(&mem_pool, int64_tuple_desc);
  FillRowBatchSlot<int64_t>(int64_tuple_mem, int64_tuple_desc->byte_size(),
      int64_tuple_desc->slots()[0]);
  RowBatch* int64_row_batch = CreateRowBatch(&obj_pool, int64_row_desc, &tracker,
     int64_tuple_mem, int64_tuple_desc->byte_size());
  ImpalaToArrowBenchmarkData impala_to_arrow_int64_data(int64_row_batch, &arrow_mem_pool);

  uint8_t* mixed_tuple_mem = AllocateTuples(&mem_pool, mixed_tuple_desc);
  FillRowBatchSlot<int8_t>(mixed_tuple_mem, mixed_tuple_desc->byte_size(),
      mixed_tuple_desc->slots()[0]);
  FillRowBatchSlot<int16_t>(mixed_tuple_mem, mixed_tuple_desc->byte_size(),
      mixed_tuple_desc->slots()[1]);
  FillRowBatchSlot<int32_t>(mixed_tuple_mem, mixed_tuple_desc->byte_size(),
      mixed_tuple_desc->slots()[2]);
  FillRowBatchSlot<int64_t>(mixed_tuple_mem, mixed_tuple_desc->byte_size(),
      mixed_tuple_desc->slots()[3]);
  RowBatch* mixed_row_batch = CreateRowBatch(&obj_pool, mixed_row_desc, &tracker,
      mixed_tuple_mem, mixed_tuple_desc->byte_size());
  ImpalaToArrowBenchmarkData impala_to_arrow_mixed_data(mixed_row_batch, &arrow_mem_pool);

  Benchmark impala_to_arrow_suite("Impala To Arrow");
  impala_to_arrow_suite.AddBenchmark("Int8", TestImpalaToArrowIntConversion,
      &impala_to_arrow_int8_data);
  impala_to_arrow_suite.AddBenchmark("Int16", TestImpalaToArrowIntConversion,
      &impala_to_arrow_int16_data);
  impala_to_arrow_suite.AddBenchmark("Int32", TestImpalaToArrowIntConversion,
      &impala_to_arrow_int32_data);
  impala_to_arrow_suite.AddBenchmark("Int64", TestImpalaToArrowIntConversion,
      &impala_to_arrow_int64_data);
  impala_to_arrow_suite.AddBenchmark("Mixed", TestImpalaToArrowIntConversion,
      &impala_to_arrow_mixed_data);
  cout << impala_to_arrow_suite.Measure() << endl;

  arrow_mem_pool.FreeAll();
  mem_pool.FreeAll();
  return 0;
}