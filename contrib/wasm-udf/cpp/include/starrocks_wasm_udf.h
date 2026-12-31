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

// Write a StarRocks WebAssembly UDF in C++: write a function over a batch of rows and export it with
// STARROCKS_WASM_UDF. The library does the rest of the module's interface with the BE: it exports memory
// management, reads the arguments from Arrow and writes the result back.
//
//   static ArrowErrorCode add_one(const ArrowArrayView* args, ArrowArray* result, ArrowError* error) {
//       const ArrowArrayView* x = args->children[0];
//       for (int64_t i = 0; i < args->length; i++) {
//           NANOARROW_RETURN_NOT_OK(ArrowArrayViewIsNull(x, i)
//                                           ? ArrowArrayAppendNull(result, 1)
//                                           : ArrowArrayAppendInt(result, ArrowArrayViewGetIntUnsafe(x, i) + 1));
//       }
//       return NANOARROW_OK;
//   }
//   STARROCKS_WASM_UDF(add_one, add_one, NANOARROW_TYPE_INT64)
//
// The arrays are nanoarrow's: https://arrow.apache.org/nanoarrow/

#pragma once

#include <cstdint>

#include "nanoarrow/nanoarrow.h"

namespace starrocks_wasm_udf {

// A UDF over one batch of rows. args has one child per argument of the function, args->length rows each.
// The function appends one value to result per row: args->length values in all. To fail the query it
// returns an error code (such as EINVAL) and describes the error in error with ArrowErrorSet.
using Function = ArrowErrorCode (*)(const ArrowArrayView* args, ArrowArray* result, ArrowError* error);

namespace internal {
// Runs function over the Arrow IPC stream of len bytes at ptr and returns where the result is.
uint32_t evaluate(uint32_t ptr, uint32_t len, ArrowType result_type, Function function);
} // namespace internal

} // namespace starrocks_wasm_udf

// Exports function as the symbol of a CREATE FUNCTION: "symbol" = "<symbol>". result_type is the Arrow type
// of the values function appends, such as NANOARROW_TYPE_INT64 for BIGINT or NANOARROW_TYPE_STRING for
// STRING.
// clang-format off
#define STARROCKS_WASM_UDF(symbol, function, result_type)                                 \
    extern "C" __attribute__((export_name(#symbol)))                                      \
    uint32_t starrocks_wasm_udf_##symbol(uint32_t ptr, uint32_t len) {                    \
        return ::starrocks_wasm_udf::internal::evaluate(ptr, len, result_type, function); \
    }
// clang-format on
