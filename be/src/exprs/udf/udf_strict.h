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

#pragma once

#include <cstddef>
#include <functional>
#include <string_view>

#include "column/column.h"
#include "common/statusor.h"
#include "types/type_descriptor.h"

namespace starrocks {

// Evaluates a batch of a scalar UDF.
using UdfBatchCall = std::function<StatusOr<ColumnPtr>(const Columns& columns, size_t num_rows)>;

// Evaluates a UDF created with "strict" = "true" (TFunction.strict): a row with a NULL
// argument gets a NULL result, and `call` never sees it.
//
// `call` gets only the rows whose arguments are all non-NULL, as columns that are not nullable, so that a UDF
// receives no NULL at all; constant arguments stay constant. When no argument holds a NULL, `call` gets `columns`
// unchanged, and when every row holds one, it is not called.
StatusOr<ColumnPtr> call_strict_udf(const TypeDescriptor& return_type, const Columns& columns, size_t num_rows,
                                    const UdfBatchCall& call);

// Sets `null_rows` (1 = NULL) to the rows that have a NULL in any of `columns`, and returns true; when no row
// has one, leaves `null_rows` empty and returns false.
bool find_rows_with_null_argument(const Column* const* columns, size_t num_columns, size_t num_rows, Filter* null_rows);

// The rows of `columns` that `null_rows` (from find_rows_with_null_argument) does not mark, as columns that are
// not nullable; constant columns stay constant.
Columns select_rows_without_null(const Column* const* columns, size_t num_columns, const Filter& null_rows);

// Whether a row of the UDF argument `column` is NULL.
bool udf_argument_has_null(const Column* column);

// The error for a NULL given to function `name`, which is not strict, for argument `arg` (0-based) that its
// Java method `method` takes as a primitive type (int, ...).
Status null_for_primitive_parameter(std::string_view name, std::string_view method, size_t arg);

} // namespace starrocks
