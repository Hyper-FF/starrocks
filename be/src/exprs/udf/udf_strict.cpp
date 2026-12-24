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

#include "exprs/udf/udf_strict.h"

#include <fmt/format.h>

#include <vector>

#include "base/simd/simd.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/const_column.h"
#include "column/nullable_column.h"
#include "exprs/function_helper.h"
#include "gutil/casts.h"

namespace starrocks {

bool find_rows_with_null_argument(const Column* const* columns, size_t num_columns, size_t num_rows,
                                  Filter* null_rows) {
    null_rows->clear();
    for (size_t c = 0; c < num_columns; ++c) {
        const Column* column = columns[c];
        if (column->only_null()) {
            null_rows->assign(num_rows, 1);
            return true;
        }
        if (column->is_constant() || !column->is_nullable() || !column->has_null()) {
            continue;
        }
        const auto nulls = down_cast<const NullableColumn*>(column)->immutable_null_column_data();
        if (null_rows->empty()) {
            null_rows->assign(num_rows, 0);
        }
        for (size_t i = 0; i < num_rows; ++i) {
            (*null_rows)[i] |= nulls[i];
        }
    }
    if (!null_rows->empty() && SIMD::count_nonzero(*null_rows) == 0) {
        null_rows->clear();
    }
    return !null_rows->empty();
}

Columns select_rows_without_null(const Column* const* columns, size_t num_columns, const Filter& null_rows) {
    std::vector<uint32_t> kept_rows;
    kept_rows.reserve(null_rows.size());
    for (uint32_t i = 0; i < null_rows.size(); ++i) {
        if (!null_rows[i]) {
            kept_rows.push_back(i);
        }
    }
    Columns kept;
    kept.reserve(num_columns);
    for (size_t c = 0; c < num_columns; ++c) {
        const Column* column = columns[c];
        if (column->is_constant()) {
            ColumnPtr value = down_cast<const ConstColumn*>(column)->data_column();
            if (value->is_nullable()) {
                value = down_cast<const NullableColumn*>(value.get())->data_column();
            }
            kept.emplace_back(ConstColumn::create(value, kept_rows.size()));
        } else {
            const Column* data = ColumnHelper::get_data_column(column);
            auto selected = data->clone_empty();
            selected->append_selective(*data, kept_rows);
            kept.emplace_back(std::move(selected));
        }
    }
    return kept;
}

StatusOr<ColumnPtr> call_strict_udf(const TypeDescriptor& return_type, const Columns& columns, size_t num_rows,
                                    const UdfBatchCall& call) {
    std::vector<const Column*> raw_columns;
    raw_columns.reserve(columns.size());
    for (const auto& column : columns) {
        raw_columns.push_back(column.get());
    }
    // null_rows[i] is 1 when row i has a NULL argument.
    Filter null_rows;
    if (!find_rows_with_null_argument(raw_columns.data(), raw_columns.size(), num_rows, &null_rows)) {
        return call(columns, num_rows);
    }
    const size_t num_nulls = SIMD::count_nonzero(null_rows);
    if (num_nulls == num_rows) {
        return ColumnHelper::create_const_null_column(num_rows);
    }

    // The rows without a NULL argument, without their (all zero) null flags.
    const size_t num_kept = num_rows - num_nulls;
    Columns kept = select_rows_without_null(raw_columns.data(), raw_columns.size(), null_rows);

    ASSIGN_OR_RETURN(auto result, call(kept, num_kept));
    result = ColumnHelper::unfold_const_column(return_type, num_kept, result);
    if (result->size() != num_kept) {
        return Status::InternalError(
                fmt::format("UDF returned {} rows for {} rows without NULL arguments", result->size(), num_kept));
    }

    // Put the results back in place, in runs of rows with and without a NULL argument.
    auto output = FunctionHelper::create_column(return_type, true);
    output->reserve(num_rows);
    for (size_t start = 0, from = 0; start < num_rows;) {
        size_t end = start + 1;
        while (end < num_rows && null_rows[end] == null_rows[start]) {
            ++end;
        }
        if (null_rows[start]) {
            output->append_nulls(end - start);
        } else {
            output->append(*result, from, end - start);
            from += end - start;
        }
        start = end;
    }
    return output;
}

bool udf_argument_has_null(const Column* column) {
    if (column->only_null()) {
        return true;
    }
    if (column->is_constant() || !column->is_nullable() || !column->has_null()) {
        return false;
    }
    // has_null() can stay true after the NULL rows are filtered out.
    return down_cast<const NullableColumn*>(column)->null_count() > 0;
}

Status null_for_primitive_parameter(std::string_view name, std::string_view method, size_t arg) {
    return Status::InvalidArgument(
            fmt::format("{} got NULL for argument {}, which its {} method takes as a primitive type. Use the boxed "
                        "type (for example Integer for int) to accept NULL, or create the function with "
                        "\"strict\" = \"true\"",
                        name, arg + 1, method));
}

} // namespace starrocks
