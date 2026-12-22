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

#include <memory>
#include <string>

#include "common/statusor.h"
#include "exprs/function_context.h"
#include "exprs/udf/udf_call_stub.h"

// WebAssembly scalar UDFs.
//
// A UDF is a core wasm module (wasm32, optionally importing WASI preview 1) that exchanges Arrow IPC
// streams with the BE through its linear memory. The module exports:
//
//   memory                          its linear memory
//   sr_alloc(len: i32) -> i32       returns a buffer of len bytes; the BE writes the input there
//   sr_free(ptr: i32, len: i32)     releases a buffer returned by sr_alloc or by the UDF
//   <symbol>(ptr: i32, len: i32) -> i32
//                                   evaluates one batch: the input is an Arrow IPC stream holding one
//                                   record batch whose columns are the arguments; the result is the
//                                   address of three little-endian u32 [status, out_ptr, out_len].
//                                   status 0: out is an Arrow IPC stream with one record batch of one
//                                   column, the results, as many rows as the input.
//                                   status != 0: out is a UTF-8 error message.
//
// The BE frees the input and the output with sr_free once it has copied the output out.
//
// The module runs in-process, isolated by wasm itself: it can reach nothing but its own memory and
// the WASI calls the BE grants, which are none (no files, no environment, no network; stdio is
// discarded). One instance serves one caller at a time; concurrent callers get their own instances
// from the expr's UDFCallStubPool.
namespace starrocks {

// A compiled module, shared by every instance of a function on this BE: compiling takes seconds for a
// module of a few MB, instantiating takes microseconds.
class WasmUdfModule;

// Whether this BE was built with WebAssembly UDF support (WITH_WASM_UDF).
bool wasm_udf_supported();

// Compiles the module in the .wasm file `path` and checks that it exports the functions above.
StatusOr<std::shared_ptr<WasmUdfModule>> compile_wasm_udf_module(const std::string& path);

// A stub running `symbol` in a new instance of `module`.
std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmUdfModule> module,
                                                   const std::string& symbol);

} // namespace starrocks
