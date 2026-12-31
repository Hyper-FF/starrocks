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

// Example UDFs, built into udfs.wasm. Each one returns NULL for a NULL argument.

#include <cctype>
#include <string>

#include "starrocks_wasm_udf.h"

// add_one(BIGINT) -> BIGINT
static ArrowErrorCode add_one(const ArrowArrayView* args, ArrowArray* result, ArrowError*) {
    const ArrowArrayView* x = args->children[0];
    for (int64_t i = 0; i < args->length; i++) {
        if (ArrowArrayViewIsNull(x, i)) {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendNull(result, 1));
        } else {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendInt(result, ArrowArrayViewGetIntUnsafe(x, i) + 1));
        }
    }
    return NANOARROW_OK;
}
STARROCKS_WASM_UDF(add_one, add_one, NANOARROW_TYPE_INT64)

// upper_ascii(STRING) -> STRING: upper-cases ASCII letters and leaves other bytes as they are.
static ArrowErrorCode upper_ascii(const ArrowArrayView* args, ArrowArray* result, ArrowError*) {
    const ArrowArrayView* s = args->children[0];
    std::string upper;
    for (int64_t i = 0; i < args->length; i++) {
        if (ArrowArrayViewIsNull(s, i)) {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendNull(result, 1));
            continue;
        }
        ArrowStringView value = ArrowArrayViewGetStringUnsafe(s, i);
        upper.assign(value.data, value.size_bytes);
        for (char& c : upper) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        NANOARROW_RETURN_NOT_OK(
                ArrowArrayAppendString(result, ArrowStringView{upper.data(), static_cast<int64_t>(upper.size())}));
    }
    return NANOARROW_OK;
}
STARROCKS_WASM_UDF(upper_ascii, upper_ascii, NANOARROW_TYPE_STRING)

// concat2(STRING, STRING) -> STRING
static ArrowErrorCode concat2(const ArrowArrayView* args, ArrowArray* result, ArrowError*) {
    const ArrowArrayView* a = args->children[0];
    const ArrowArrayView* b = args->children[1];
    std::string both;
    for (int64_t i = 0; i < args->length; i++) {
        if (ArrowArrayViewIsNull(a, i) || ArrowArrayViewIsNull(b, i)) {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendNull(result, 1));
            continue;
        }
        ArrowStringView x = ArrowArrayViewGetStringUnsafe(a, i);
        ArrowStringView y = ArrowArrayViewGetStringUnsafe(b, i);
        both.assign(x.data, x.size_bytes).append(y.data, y.size_bytes);
        NANOARROW_RETURN_NOT_OK(
                ArrowArrayAppendString(result, ArrowStringView{both.data(), static_cast<int64_t>(both.size())}));
    }
    return NANOARROW_OK;
}
STARROCKS_WASM_UDF(concat2, concat2, NANOARROW_TYPE_STRING)

// checked_div(BIGINT, BIGINT) -> BIGINT: fails the query on a division by zero.
static ArrowErrorCode checked_div(const ArrowArrayView* args, ArrowArray* result, ArrowError* error) {
    const ArrowArrayView* a = args->children[0];
    const ArrowArrayView* b = args->children[1];
    for (int64_t i = 0; i < args->length; i++) {
        if (ArrowArrayViewIsNull(a, i) || ArrowArrayViewIsNull(b, i)) {
            NANOARROW_RETURN_NOT_OK(ArrowArrayAppendNull(result, 1));
            continue;
        }
        int64_t divisor = ArrowArrayViewGetIntUnsafe(b, i);
        if (divisor == 0) {
            ArrowErrorSet(error, "checked_div: division by zero");
            return EINVAL;
        }
        NANOARROW_RETURN_NOT_OK(ArrowArrayAppendInt(result, ArrowArrayViewGetIntUnsafe(a, i) / divisor));
    }
    return NANOARROW_OK;
}
STARROCKS_WASM_UDF(checked_div, checked_div, NANOARROW_TYPE_INT64)
