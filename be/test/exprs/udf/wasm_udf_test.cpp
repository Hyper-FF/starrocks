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

#include "exprs/udf/wasm/wasm_udf.h"

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "common/config_udf_fwd.h"
#include "exprs/function_context.h"
#include "types/type_descriptor.h"

#ifdef STARROCKS_WITH_WASM_UDF
#include <wasmtime.h>

#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#endif

namespace starrocks {

#ifdef STARROCKS_WITH_WASM_UDF

namespace {

// The parts of the ABI every test module shares: a memory, a bump allocator that frees everything at
// once (the BE frees each call's buffers before the next call), and a no-op host-visible state.
constexpr const char* kPrelude = R"(
  (memory (export "memory") 1)
  (global $bump (mut i32) (i32.const 1024))
  (func (export "sr_alloc") (param $len i32) (result i32)
    (local $p i32)
    (local.set $p (global.get $bump))
    (global.set $bump (i32.add (local.get $p) (local.get $len)))
    (block $fits
      (br_if $fits (i32.le_u (global.get $bump) (i32.mul (memory.size) (i32.const 65536))))
      (br_if $fits (i32.ne (memory.grow (i32.add (i32.shr_u (local.get $len) (i32.const 16)) (i32.const 1)))
                           (i32.const -1)))
      unreachable)
    (local.get $p))
  (func (export "sr_free") (param i32 i32) (global.set $bump (i32.const 1024)))
  ;; Writes the result descriptor [status, ptr, len] at address 0 and returns its address.
  (func $result (param $status i32) (param $ptr i32) (param $len i32) (result i32)
    (i32.store (i32.const 0) (local.get $status))
    (i32.store (i32.const 4) (local.get $ptr))
    (i32.store (i32.const 8) (local.get $len))
    (i32.const 0))
  (data (i32.const 16) "the input was rejected")
)";

// Each function is one test's UDF; the module exports all of them.
constexpr const char* kFunctions = R"(
  ;; Returns its input: a batch of one column is also a valid result for a UDF of that column's type.
  (func (export "echo") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 0) (local.get $p) (local.get $l)))
  (func (export "fail") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 1) (i32.const 16) (i32.const 22)))
  (func (export "trap") (param $p i32) (param $l i32) (result i32)
    unreachable)
  (func (export "spin") (param $p i32) (param $l i32) (result i32)
    (loop $forever (br $forever))
    (i32.const 0))
  ;; Grows the memory by 32 MiB, then echoes. memory.grow returns -1 when the store limit refuses it.
  (func (export "grow") (param $p i32) (param $l i32) (result i32)
    (if (i32.eq (memory.grow (i32.const 512)) (i32.const -1)) (then unreachable))
    (call $result (i32.const 0) (local.get $p) (local.get $l)))
  (func (export "out_of_bounds") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 0) (i32.const 0x7ffffff0) (i32.const 64)))
  (func (export "garbage") (param $p i32) (param $l i32) (result i32)
    (call $result (i32.const 0) (i32.const 16) (i32.const 22)))
  (func (export "bad_signature") (param $p i32) (result i32)
    (i32.const 0))
)";

std::string wat_to_wasm(const std::string& wat) {
    wasm_byte_vec_t bytes;
    wasmtime_error_t* err = wasmtime_wat2wasm(wat.data(), wat.size(), &bytes);
    if (err != nullptr) {
        wasm_byte_vec_t msg;
        wasmtime_error_message(err, &msg);
        std::string m(msg.data, msg.size);
        wasm_byte_vec_delete(&msg);
        wasmtime_error_delete(err);
        ADD_FAILURE() << "bad test module: " << m;
        return {};
    }
    std::string out(bytes.data, bytes.size);
    wasm_byte_vec_delete(&bytes);
    return out;
}

class WasmUdfTest : public ::testing::Test {
protected:
    void SetUp() override {
        _dir = std::filesystem::temp_directory_path() /
               ("wasm_udf_test_" + std::to_string(::getpid()) + "_" +
                ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(_dir);
        _saved_max_memory_mb = config::wasm_udf_max_memory_mb;
        _saved_timeout_ms = config::wasm_udf_call_timeout_ms;
        _ctx.reset(FunctionContext::create_test_context({TypeDescriptor(TYPE_BIGINT)}, TypeDescriptor(TYPE_BIGINT)));
    }

    void TearDown() override {
        config::wasm_udf_max_memory_mb = _saved_max_memory_mb;
        config::wasm_udf_call_timeout_ms = _saved_timeout_ms;
        std::filesystem::remove_all(_dir);
    }

    std::string write_module(const std::string& wat, const std::string& name = "udf.wasm") {
        auto path = (_dir / name).string();
        std::ofstream(path, std::ios::binary) << wat_to_wasm(wat);
        return path;
    }

    std::shared_ptr<WasmUdfModule> compile(const std::string& wat) {
        auto module = compile_wasm_udf_module(write_module(wat));
        EXPECT_TRUE(module.ok()) << module.status();
        return module.ok() ? module.value() : nullptr;
    }

    std::shared_ptr<WasmUdfModule> udf_module() {
        return compile(std::string("(module") + kPrelude + kFunctions + ")");
    }

    static Columns bigint_input(size_t num_rows) {
        auto column = Int64Column::create();
        auto nulls = NullColumn::create();
        for (size_t i = 0; i < num_rows; ++i) {
            column->append(static_cast<int64_t>(i) * 3);
            nulls->append(i % 7 == 0);
        }
        return {NullableColumn::create(std::move(column), std::move(nulls))};
    }

    std::filesystem::path _dir;
    std::unique_ptr<FunctionContext> _ctx;
    int64_t _saved_max_memory_mb = 0;
    int64_t _saved_timeout_ms = 0;
};

TEST_F(WasmUdfTest, supported) {
    ASSERT_TRUE(wasm_udf_supported());
}

TEST_F(WasmUdfTest, echo_round_trips_values_and_nulls) {
    auto module = udf_module();
    ASSERT_NE(module, nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
    // Two batches: the stub's instance is reused, and its allocator state carries over.
    for (size_t rows : {4096, 3}) {
        auto input = bigint_input(rows);
        ASSIGN_OR_ASSERT_FAIL(auto result, stub->evaluate(input, rows));
        ASSERT_EQ(rows, result->size());
        for (size_t i = 0; i < rows; ++i) {
            ASSERT_EQ(input[0]->get(i).is_null(), result->get(i).is_null()) << i;
            if (!result->is_null(i)) {
                ASSERT_EQ(static_cast<int64_t>(i) * 3, result->get(i).get_int64()) << i;
            }
        }
    }
}

TEST_F(WasmUdfTest, instances_run_concurrently) {
    auto module = udf_module();
    ASSERT_NE(module, nullptr);
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            auto stub = create_wasm_call_stub(_ctx.get(), module, "echo");
            auto input = bigint_input(1024);
            for (int i = 0; i < 50; ++i) {
                auto result = stub->evaluate(input, 1024);
                if (!result.ok() || result.value()->size() != 1024) {
                    ++failures;
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    ASSERT_EQ(0, failures.load());
}

TEST_F(WasmUdfTest, error_status_fails_with_the_udf_message) {
    auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "fail");
    auto result = stub->evaluate(bigint_input(10), 10);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().message().find("the input was rejected") != std::string::npos) << result.status();
}

TEST_F(WasmUdfTest, trap_fails_the_call_not_the_process) {
    auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "trap");
    auto result = stub->evaluate(bigint_input(10), 10);
    ASSERT_FALSE(result.ok());
    ASSERT_TRUE(result.status().message().find("trapped") != std::string::npos) << result.status();
}

TEST_F(WasmUdfTest, long_call_times_out) {
    config::wasm_udf_call_timeout_ms = 100;
    auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "spin");
    auto start = std::chrono::steady_clock::now();
    auto result = stub->evaluate(bigint_input(10), 10);
    auto elapsed = std::chrono::steady_clock::now() - start;
    ASSERT_TRUE(result.status().is_time_out()) << result.status();
    ASSERT_LT(elapsed, std::chrono::seconds(10));
}

TEST_F(WasmUdfTest, memory_limit_and_accounting) {
    MemTracker* tracker = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker();
    ASSERT_NE(tracker, nullptr);
    int64_t before = tracker->consumption();

    config::wasm_udf_max_memory_mb = 16;
    {
        auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "grow");
        auto result = stub->evaluate(bigint_input(10), 10);
        ASSERT_FALSE(result.ok());
        ASSERT_TRUE(result.status().message().find("trapped") != std::string::npos) << result.status();
    }
    ASSERT_EQ(before, tracker->consumption());

    config::wasm_udf_max_memory_mb = 64;
    {
        auto stub = create_wasm_call_stub(_ctx.get(), udf_module(), "grow");
        ASSERT_OK(stub->evaluate(bigint_input(10), 10).status());
        // The 32 MiB the call grew, and the initial page, stay charged while the instance lives.
        ASSERT_GE(tracker->consumption() - before, 32LL << 20);
    }
    ASSERT_EQ(before, tracker->consumption());
}

TEST_F(WasmUdfTest, bad_results_are_errors) {
    auto module = udf_module();
    for (const char* symbol : {"out_of_bounds", "garbage"}) {
        auto stub = create_wasm_call_stub(_ctx.get(), module, symbol);
        auto result = stub->evaluate(bigint_input(10), 10);
        ASSERT_FALSE(result.ok()) << symbol;
    }
}

TEST_F(WasmUdfTest, missing_or_mistyped_symbol) {
    auto module = udf_module();
    for (const char* symbol : {"no_such_function", "bad_signature", "memory"}) {
        auto stub = create_wasm_call_stub(_ctx.get(), module, symbol);
        auto result = stub->evaluate(bigint_input(10), 10);
        ASSERT_FALSE(result.ok()) << symbol;
        ASSERT_TRUE(result.status().message().find(symbol) != std::string::npos) << result.status();
    }
}

TEST_F(WasmUdfTest, invalid_modules) {
    // Not wasm at all.
    auto path = (_dir / "junk.wasm").string();
    std::ofstream(path) << "not a module";
    ASSERT_FALSE(compile_wasm_udf_module(path).ok());
    ASSERT_FALSE(compile_wasm_udf_module((_dir / "missing.wasm").string()).ok());

    // No sr_alloc / sr_free.
    auto st = compile_wasm_udf_module(write_module(R"((module (memory (export "memory") 1)))", "no_abi.wasm"));
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.status().message().find("sr_alloc") != std::string::npos) << st.status();

    // Imports something the BE does not provide.
    st = compile_wasm_udf_module(write_module(
            std::string("(module (import \"env\" \"host_fn\" (func))") + kPrelude + ")", "bad_import.wasm"));
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.status().message().find("WASI") != std::string::npos) << st.status();
}

TEST_F(WasmUdfTest, reactor_initialize_runs_first) {
    auto module = compile(std::string("(module") + kPrelude + R"(
      (global $ready (mut i32) (i32.const 0))
      (func (export "_initialize") (global.set $ready (i32.const 1)))
      (func (export "probe") (param $p i32) (param $l i32) (result i32)
        (if (i32.eqz (global.get $ready)) (then unreachable))
        (call $result (i32.const 0) (local.get $p) (local.get $l)))
    ))");
    ASSERT_NE(module, nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "probe");
    ASSERT_OK(stub->evaluate(bigint_input(10), 10).status());
}

TEST_F(WasmUdfTest, wasi_grants_nothing) {
    // A WASI module links, but cannot open files: there are no preopened directories.
    auto module = compile(std::string(R"((module
      (import "wasi_snapshot_preview1" "fd_prestat_get" (func $prestat (param i32 i32) (result i32)))
    )") + kPrelude + R"(
      ;; Fails the call unless fd 3, the first preopen, does not exist (errno 8, EBADF).
      (func (export "probe") (param $p i32) (param $l i32) (result i32)
        (if (i32.ne (call $prestat (i32.const 3) (i32.const 512)) (i32.const 8)) (then unreachable))
        (call $result (i32.const 0) (local.get $p) (local.get $l)))
    ))");
    ASSERT_NE(module, nullptr);
    auto stub = create_wasm_call_stub(_ctx.get(), module, "probe");
    ASSERT_OK(stub->evaluate(bigint_input(10), 10).status());
}

} // namespace

#else // STARROCKS_WITH_WASM_UDF

TEST(WasmUdfTest, not_built) {
    ASSERT_FALSE(wasm_udf_supported());
    auto module = compile_wasm_udf_module("/nonexistent.wasm");
    ASSERT_TRUE(module.status().is_not_supported()) << module.status();
}

#endif // STARROCKS_WITH_WASM_UDF

} // namespace starrocks
