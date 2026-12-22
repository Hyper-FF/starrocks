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

#include "exprs/arrow_function_call.h"

#include <memory>
#include <mutex>

#include "base/format.h"
#include "base/time/time.h"
#include "column/chunk.h"
#include "column/column.h"
#include "column/column_helper.h"
#include "column/vectorized_fwd.h"
#include "common/runtime_profile.h"
#include "exprs/expr_context.h"
#include "exprs/function_context.h"
#include "exprs/udf/java/jni_arrow_func_call_stub.h"
#include "exprs/udf/python/callstub.h"
#include "exprs/udf/wasm/wasm_udf.h"
#include "gen_cpp/Types_types.h"
#include "platform/user_function_cache.h"
#include "runtime/current_thread.h"
#include "runtime/java/java_runtime.h"
#include "runtime/runtime_state.h"

namespace starrocks {

struct ArrowCallStubCtx {
    DriverUDFCallStubPools stubs;
    // WebAssembly UDFs: the module, loaded by a background pool while the fragment's drivers wait for it.
    std::shared_ptr<WasmModuleHandle> wasm_module;
    std::once_flag wasm_module_reported;
};

ArrowFunctionCallExpr::ArrowFunctionCallExpr(const TExprNode& node) : Expr(node) {}

StatusOr<ColumnPtr> ArrowFunctionCallExpr::evaluate_checked(ExprContext* context, Chunk* chunk) {
    Columns columns(children().size());
    size_t num_rows = chunk != nullptr ? chunk->num_rows() : 1;
    for (int i = 0; i < _children.size(); ++i) {
        ASSIGN_OR_RETURN(columns[i], _children[i]->evaluate_checked(context, chunk));
        columns[i] = ColumnHelper::unfold_const_column(_children[i]->type(), num_rows, columns[i]);
    }

    FunctionContext* function_context = context->fn_context(_fn_context_index);
    return _call_stub_ctx->stubs.evaluate(
            CurrentThread::current().get_driver_id(),
            [&](int32_t driver_id) { return _build_stub(driver_id, function_context); }, columns, num_rows);
}

Status ArrowFunctionCallExpr::prepare(RuntimeState* state, ExprContext* context) {
    _runtime_state = state;
    // init Expr::prepare
    RETURN_IF_ERROR(Expr::prepare(state, context));
    DCHECK(_fn.__isset.fid);

    FunctionContext::TypeDesc return_type = _type;
    std::vector<FunctionContext::TypeDesc> args_types;

    args_types.reserve(_children.size());
    for (Expr* child : _children) {
        args_types.push_back(child->type());
    }

    _fn_context_index = context->register_func(state, return_type, args_types);
    context->fn_context(_fn_context_index)->set_is_udf(true);

    return Status::OK();
}

Status ArrowFunctionCallExpr::open(RuntimeState* state, ExprContext* context,
                                   FunctionContext::FunctionStateScope scope) {
    RETURN_IF_ERROR(Expr::open(state, context, scope));
    // Arrow-input Java UDFs run their evaluate() in the JVM; make sure the JVM is up.
    if (_fn.binary_type == TFunctionBinaryType::SRJAR) {
        RETURN_IF_ERROR(detect_java_runtime());
    }
    FunctionContext* fn_ctx = context->fn_context(_fn_context_index);
    Columns const_columns;
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        const_columns.reserve(_children.size());
        for (const auto& child : _children) {
            ASSIGN_OR_RETURN(auto&& child_col, child->evaluate_const(context))
            const_columns.emplace_back(std::move(child_col));
        }
        fn_ctx->set_constant_columns(std::move(const_columns));
    }
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto function_cache = UserFunctionCache::instance();
        UserFunctionCache::FunctionCacheDesc desc(_fn.fid, _fn.hdfs_location, _fn.checksum, _fn.binary_type,
                                                  _fn.cloud_configuration);
        if (_fn.binary_type == TFunctionBinaryType::WASM) {
            if (!wasm_udf_supported()) {
                return Status::NotSupported("this BE was built without WebAssembly UDF support (WITH_WASM_UDF=OFF)");
            }
            // Download it here, like any other UDF; compile it in the background, for which the fragment's drivers
            // wait in PRECONDITION_BLOCK. Preparing the fragment must not wait: it runs in the RPC that delivers it.
            RETURN_IF_ERROR(function_cache->get_libpath(desc, &_lib_path));
            ASSIGN_OR_RETURN(auto handle, acquire_wasm_udf_module(_lib_path));
            if (handle->is_ready()) {
                // A module that failed to load a moment ago fails this query now.
                RETURN_IF_ERROR(handle->module().status());
            } else {
                state->async_preconditions().add(handle);
            }
            _call_stub_ctx = std::make_shared<ArrowCallStubCtx>();
            _call_stub_ctx->wasm_module = std::move(handle);
            return Status::OK();
        }
        if (_fn.hdfs_location != "inline") {
            if (_fn.binary_type == TFunctionBinaryType::PYTHON && !_fn.service_url.empty()) {
                // External-worker mode: don't download the zip on the BE (the remote worker can't
                // see BE-local paths). Hand the original location (e.g. an http(s) URL) to the
                // worker, which downloads and zipimports it itself.
                _lib_path = _fn.hdfs_location;
            } else {
                RETURN_IF_ERROR(function_cache->get_libpath(desc, &_lib_path));
            }
        } else {
            _lib_path = "inline";
        }
        _call_stub_ctx = std::make_shared<ArrowCallStubCtx>();
    }
    return Status::OK();
}

void ArrowFunctionCallExpr::close(RuntimeState* state, ExprContext* context,
                                  FunctionContext::FunctionStateScope scope) {
    Expr::close(state, context, scope);
}

bool ArrowFunctionCallExpr::is_constant() const {
    return false;
}

std::unique_ptr<UDFCallStub> ArrowFunctionCallExpr::_build_stub(int32_t driver_id, FunctionContext* context) {
    auto binary_type = _fn.binary_type;
    if (binary_type == TFunctionBinaryType::SRJAR) {
        return create_jni_arrow_call_stub(context, _runtime_state, _lib_path, _fn.scalar_fn.symbol);
    }
    if (binary_type == TFunctionBinaryType::PYTHON) {
        PyFunctionDescriptor py_func_desc;
        py_func_desc.symbol = _fn.scalar_fn.symbol;
        py_func_desc.location = _lib_path;
        py_func_desc.input_type = _fn.input_type;
        py_func_desc.input_types = context->get_arg_types();
        py_func_desc.return_type = context->get_return_type();
        py_func_desc.content = _fn.content;
        py_func_desc.service_url = _fn.service_url;
        py_func_desc.checksum = _fn.checksum;
        py_func_desc.driver_id = driver_id;
        return build_py_call_stub(context, py_func_desc);
    }
    if (binary_type == TFunctionBinaryType::WASM) {
        auto& handle = _call_stub_ctx->wasm_module;
        // Ready, unless this expression runs where no driver waited for it (it was opened after its
        // drivers were submitted): then wait here, until the query is cancelled or times out.
        auto module = [&]() -> StatusOr<std::shared_ptr<WasmUdfModule>> {
            if (handle->is_ready()) {
                return handle->module();
            }
            const int64_t timeout_ms = int64_t{_runtime_state->query_options().query_timeout} * 1000;
            const int64_t start_ms = MonotonicMillis();
            constexpr int64_t kCancelCheckMs = 100;
            while (true) {
                auto result = handle->wait(kCancelCheckMs);
                if (handle->is_ready()) {
                    return result;
                }
                if (int64_t waited_ms = MonotonicMillis() - start_ms; waited_ms >= timeout_ms) {
                    return Status::TimedOut(fmt::format("WebAssembly UDF module {} is still loading after {} ms",
                                                        handle->name(), waited_ms));
                }
                if (_runtime_state->is_cancelled()) {
                    return Status::Cancelled("query cancelled while its WebAssembly UDF module was loading");
                }
            }
        }();
        if (!module.ok()) {
            return create_error_call_stub(module.status());
        }
        std::call_once(_call_stub_ctx->wasm_module_reported, [&] {
            _runtime_state->runtime_profile()->add_info_string(fmt::format("WasmUdfModule({})", _fn.scalar_fn.symbol),
                                                               handle->origin());
        });
        return create_wasm_call_stub(context, std::move(module).value(), _fn.scalar_fn.symbol);
    }
#ifndef __APPLE__
    return create_error_call_stub(Status::NotFound(fmt::format("unsupported function type:{}", binary_type)));
#else
    return nullptr;
#endif
}

} // namespace starrocks
