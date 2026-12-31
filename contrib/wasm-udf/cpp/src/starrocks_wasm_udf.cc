// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The module's interface with the BE:
//   sr_alloc(len) -> ptr        a buffer of len bytes for the input, or 0 if there is no memory for it
//   sr_free(ptr, len)           releases the input and the output once the BE has read the output
//   <symbol>(ptr, len) -> addr  runs the UDF over the Arrow IPC stream at ptr; addr holds three u32:
//                               [status, out_ptr, out_len], status 0 with an Arrow IPC stream of one
//                               column, or status 1 with an error message.

#include "starrocks_wasm_udf.h"

#include <cstdlib>
#include <cstring>

#include "nanoarrow/nanoarrow.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"

namespace starrocks_wasm_udf::internal {
namespace {

uint32_t g_result[3];

void keep_input(ArrowBufferAllocator*, uint8_t*, int64_t) {
    // The input belongs to the BE, which frees it with sr_free.
}

ArrowErrorCode run(uint8_t* data, int64_t len, ArrowType result_type, Function function, ArrowBuffer* output,
                   ArrowError* error) {
    nanoarrow::UniqueBuffer input;
    ArrowBufferSetAllocator(input.get(), ArrowBufferDeallocator(keep_input, nullptr));
    input->data = data;
    input->size_bytes = len;
    input->capacity_bytes = len;

    nanoarrow::ipc::UniqueInputStream input_stream;
    NANOARROW_RETURN_NOT_OK(ArrowIpcInputStreamInitBuffer(input_stream.get(), input.get()));
    nanoarrow::UniqueArrayStream reader;
    NANOARROW_RETURN_NOT_OK(ArrowIpcArrayStreamReaderInit(reader.get(), input_stream.get(), nullptr));
    nanoarrow::UniqueSchema args_schema;
    NANOARROW_RETURN_NOT_OK(ArrowArrayStreamGetSchema(reader.get(), args_schema.get(), error));
    nanoarrow::UniqueArray args;
    NANOARROW_RETURN_NOT_OK(ArrowArrayStreamGetNext(reader.get(), args.get(), error));
    if (args->release == nullptr) {
        ArrowErrorSet(error, "the input has no record batch");
        return EINVAL;
    }
    nanoarrow::UniqueArrayView args_view;
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewInitFromSchema(args_view.get(), args_schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewSetArray(args_view.get(), args.get(), error));

    // One nullable column, as the BE reads it.
    nanoarrow::UniqueSchema schema;
    ArrowSchemaInit(schema.get());
    NANOARROW_RETURN_NOT_OK(ArrowSchemaSetTypeStruct(schema.get(), 1));
    NANOARROW_RETURN_NOT_OK(ArrowSchemaSetType(schema->children[0], result_type));
    NANOARROW_RETURN_NOT_OK(ArrowSchemaSetName(schema->children[0], "result"));
    nanoarrow::UniqueArray batch;
    NANOARROW_RETURN_NOT_OK(ArrowArrayInitFromSchema(batch.get(), schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowArrayStartAppending(batch.get()));
    NANOARROW_RETURN_NOT_OK(function(args_view.get(), batch->children[0], error));
    if (batch->children[0]->length != args_view->length) {
        ArrowErrorSet(error, "the UDF returned %ld values for %ld rows", static_cast<long>(batch->children[0]->length),
                      static_cast<long>(args_view->length));
        return EINVAL;
    }
    batch->length = args_view->length;
    NANOARROW_RETURN_NOT_OK(ArrowArrayFinishBuildingDefault(batch.get(), error));

    nanoarrow::UniqueArrayView batch_view;
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewInitFromSchema(batch_view.get(), schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowArrayViewSetArray(batch_view.get(), batch.get(), error));
    nanoarrow::ipc::UniqueOutputStream output_stream;
    NANOARROW_RETURN_NOT_OK(ArrowIpcOutputStreamInitBuffer(output_stream.get(), output));
    nanoarrow::ipc::UniqueWriter writer;
    NANOARROW_RETURN_NOT_OK(ArrowIpcWriterInit(writer.get(), output_stream.get()));
    NANOARROW_RETURN_NOT_OK(ArrowIpcWriterWriteSchema(writer.get(), schema.get(), error));
    NANOARROW_RETURN_NOT_OK(ArrowIpcWriterWriteArrayView(writer.get(), batch_view.get(), error));
    return ArrowIpcWriterWriteArrayView(writer.get(), nullptr, error);
}

} // namespace

uint32_t evaluate(uint32_t ptr, uint32_t len, ArrowType result_type, Function function) {
    nanoarrow::UniqueBuffer output;
    ArrowError error;
    error.message[0] = '\0';
    ArrowErrorCode code = run(reinterpret_cast<uint8_t*>(static_cast<uintptr_t>(ptr)), len, result_type, function,
                              output.get(), &error);
    if (code == NANOARROW_OK) {
        // The BE frees the output with sr_free: hand over the buffer, which is malloc'd.
        g_result[0] = 0;
        g_result[1] = static_cast<uint32_t>(reinterpret_cast<uintptr_t>(output->data));
        g_result[2] = static_cast<uint32_t>(output->size_bytes);
        output->data = nullptr;
        output->size_bytes = 0;
        output->capacity_bytes = 0;
    } else {
        const char* message = error.message[0] != '\0' ? error.message : std::strerror(code);
        size_t size = std::strlen(message);
        void* copy = std::malloc(size + 1);
        if (copy != nullptr) {
            std::memcpy(copy, message, size);
        }
        g_result[0] = 1;
        g_result[1] = static_cast<uint32_t>(reinterpret_cast<uintptr_t>(copy));
        g_result[2] = copy != nullptr ? static_cast<uint32_t>(size) : 0;
    }
    return static_cast<uint32_t>(reinterpret_cast<uintptr_t>(g_result));
}

} // namespace starrocks_wasm_udf::internal

extern "C" __attribute__((export_name("sr_alloc"))) uint32_t sr_alloc(uint32_t len) {
    // 0 tells the BE there is no memory; malloc(0) may return 0 even when there is.
    return static_cast<uint32_t>(reinterpret_cast<uintptr_t>(std::malloc(len > 0 ? len : 1)));
}

extern "C" __attribute__((export_name("sr_free"))) void sr_free(uint32_t ptr, uint32_t) {
    std::free(reinterpret_cast<void*>(static_cast<uintptr_t>(ptr)));
}
