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

#ifdef STARROCKS_WITH_WASM_UDF

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/reader.h>
#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>
#include <fmt/format.h>
#include <wasi.h>
#include <wasmtime.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iterator>
#include <thread>
#include <vector>

#include "base/utility/arrow_utils.h"
#include "common/config_udf_fwd.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"

namespace starrocks {

namespace {

constexpr const char* kMemoryExport = "memory";
constexpr const char* kAllocExport = "sr_alloc";
constexpr const char* kFreeExport = "sr_free";
constexpr const char* kInitializeExport = "_initialize";

// The epoch advances on this period; call deadlines are counted in its ticks.
constexpr int64_t kEpochTickMs = 10;
// Room for one linear memory before it must move to grow. Without a guard region (see make_engine)
// a reservation smaller than 4 GiB costs explicit bounds checks either way; this only bounds the
// address space an instance takes, which the default (4 GiB plus guard) makes 4 GiB per instance.
constexpr uint64_t kMemoryReservation = 256ULL << 20;
// A UDF error message longer than this is cut, so a broken module cannot flood the query's error.
constexpr size_t kMaxErrorMessageBytes = 4096;

std::string take_message(wasmtime_error_t* error, wasm_trap_t* trap) {
    wasm_byte_vec_t msg{};
    if (error != nullptr) {
        wasmtime_error_message(error, &msg);
        wasmtime_error_delete(error);
    } else if (trap != nullptr) {
        wasm_trap_message(trap, &msg);
        wasm_trap_delete(trap);
    }
    std::string s(msg.data, msg.size);
    // wasm_trap_message includes the terminating NUL in the vector.
    while (!s.empty() && s.back() == '\0') {
        s.pop_back();
    }
    if (msg.data != nullptr) {
        wasm_byte_vec_delete(&msg);
    }
    return s;
}

// The engine every module is compiled for. Its settings fit wasm into the BE process:
// - no signal-based traps: out-of-bounds accesses are caught by explicit checks, so wasmtime installs
//   no SIGSEGV handler next to the BE's crash handler and the JVM's;
// - no guard region and a bounded reservation (kMemoryReservation): an instance takes hundreds of MB
//   of address space instead of more than 4 GiB;
// - single-threaded compilation: no wasmtime thread pool inside the BE, and the compiler's memory is
//   allocated and freed on the calling thread, so it stays on one mem tracker;
// - epoch interruption: a call that runs past wasm_udf_call_timeout_ms is stopped.
class WasmEngine {
public:
    static WasmEngine& instance() {
        // Never destroyed: modules cached by UserFunctionCache may outlive any static destructor.
        static auto* engine = new WasmEngine();
        return *engine;
    }

    wasm_engine_t* get() const { return _engine; }

    // A deadline for the store's next call, from wasm_udf_call_timeout_ms.
    static uint64_t deadline_ticks() {
        int64_t timeout_ms = config::wasm_udf_call_timeout_ms;
        if (timeout_ms <= 0) {
            return 1ULL << 62;
        }
        return static_cast<uint64_t>((timeout_ms + kEpochTickMs - 1) / kEpochTickMs) + 1;
    }

private:
    WasmEngine() {
        wasm_config_t* config = wasm_config_new();
        wasmtime_config_signals_based_traps_set(config, false);
        wasmtime_config_memory_guard_size_set(config, 0);
        wasmtime_config_memory_reservation_set(config, kMemoryReservation);
        wasmtime_config_parallel_compilation_set(config, false);
        wasmtime_config_epoch_interruption_set(config, true);
        _engine = wasm_engine_new_with_config(config);
        _ticker = std::thread([engine = _engine] {
            while (true) {
                std::this_thread::sleep_for(std::chrono::milliseconds(kEpochTickMs));
                wasmtime_engine_increment_epoch(engine);
            }
        });
        _ticker.detach();
    }

    wasm_engine_t* _engine = nullptr;
    std::thread _ticker;
};

bool export_kind_is(const wasm_exporttype_vec_t& exports, const char* name, wasm_externkind_t kind) {
    size_t len = strlen(name);
    for (size_t i = 0; i < exports.size; ++i) {
        const wasm_name_t* n = wasm_exporttype_name(exports.data[i]);
        if (n->size == len && memcmp(n->data, name, len) == 0) {
            return wasm_externtype_kind(wasm_exporttype_type(exports.data[i])) == kind;
        }
    }
    return false;
}

// Whether `func` takes `params` i32s and returns `results` i32s.
bool has_i32_signature(wasmtime_context_t* cx, const wasmtime_func_t& func, size_t params, size_t results) {
    wasm_functype_t* type = wasmtime_func_type(cx, &func);
    const wasm_valtype_vec_t* p = wasm_functype_params(type);
    const wasm_valtype_vec_t* r = wasm_functype_results(type);
    bool ok = p->size == params && r->size == results;
    for (size_t i = 0; ok && i < p->size; ++i) {
        ok = wasm_valtype_kind(p->data[i]) == WASM_I32;
    }
    for (size_t i = 0; ok && i < r->size; ++i) {
        ok = wasm_valtype_kind(r->data[i]) == WASM_I32;
    }
    wasm_functype_delete(type);
    return ok;
}

} // namespace

class WasmUdfModule {
public:
    WasmUdfModule(wasmtime_module_t* module, wasmtime_instance_pre_t* pre) : _module(module), _pre(pre) {}
    ~WasmUdfModule() {
        wasmtime_instance_pre_delete(_pre);
        wasmtime_module_delete(_module);
    }
    WasmUdfModule(const WasmUdfModule&) = delete;
    WasmUdfModule& operator=(const WasmUdfModule&) = delete;

    // Linked once against WASI; instantiating it in a store only runs the module's start function.
    const wasmtime_instance_pre_t* instance_pre() const { return _pre; }

private:
    wasmtime_module_t* _module;
    wasmtime_instance_pre_t* _pre;
};

bool wasm_udf_supported() {
    return true;
}

StatusOr<std::shared_ptr<WasmUdfModule>> compile_wasm_udf_module(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return Status::InternalError(fmt::format("cannot open WebAssembly UDF module {}", path));
    }
    std::vector<uint8_t> bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());

    // The module is shared by every query that uses the function for as long as this BE caches it:
    // charge it to the process, not to the query that happened to compile it.
    MemTracker* process_tracker = RuntimeEnv::GetInstance()->process_mem_tracker();
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(process_tracker);

    wasm_engine_t* engine = WasmEngine::instance().get();
    wasmtime_module_t* module = nullptr;
    if (wasmtime_error_t* err = wasmtime_module_new(engine, bytes.data(), bytes.size(), &module)) {
        return Status::InvalidArgument(
                fmt::format("invalid WebAssembly UDF module {}: {}", path, take_message(err, nullptr)));
    }

    wasm_exporttype_vec_t exports;
    wasmtime_module_exports(module, &exports);
    bool has_memory = export_kind_is(exports, kMemoryExport, WASM_EXTERN_MEMORY);
    bool has_alloc = export_kind_is(exports, kAllocExport, WASM_EXTERN_FUNC);
    bool has_free = export_kind_is(exports, kFreeExport, WASM_EXTERN_FUNC);
    wasm_exporttype_vec_delete(&exports);
    if (!has_memory || !has_alloc || !has_free) {
        wasmtime_module_delete(module);
        return Status::InvalidArgument(
                fmt::format("WebAssembly UDF module {} must export a memory '{}' and functions '{}' and '{}'", path,
                            kMemoryExport, kAllocExport, kFreeExport));
    }

    // Grant WASI preview 1 so that modules built for wasm32-wasip1 (Rust std, wasi-sdk, Go) link; what
    // each store's WASI context allows is decided at instantiation, and it allows nothing.
    wasmtime_linker_t* linker = wasmtime_linker_new(engine);
    wasmtime_error_t* err = wasmtime_linker_define_wasi(linker);
    wasmtime_instance_pre_t* pre = nullptr;
    if (err == nullptr) {
        err = wasmtime_linker_instantiate_pre(linker, module, &pre);
    }
    wasmtime_linker_delete(linker);
    if (err != nullptr) {
        wasmtime_module_delete(module);
        return Status::InvalidArgument(
                fmt::format("WebAssembly UDF module {} imports something other than WASI preview 1: {}", path,
                            take_message(err, nullptr)));
    }
    return std::make_shared<WasmUdfModule>(module, pre);
}

namespace {

class WasmArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    WasmArrowFuncCallStub(FunctionContext* ctx, std::shared_ptr<WasmUdfModule> module, std::string symbol)
            : AbstractArrowFuncCallStub(ctx), _module(std::move(module)), _symbol(std::move(symbol)) {}

    ~WasmArrowFuncCallStub() override {
        if (_store != nullptr) {
            wasmtime_store_delete(_store);
        }
        _account_linear_memory(0);
    }

    Status init() {
        _store = wasmtime_store_new(WasmEngine::instance().get(), nullptr, nullptr);
        _cx = wasmtime_store_context(_store);
        int64_t max_memory = config::wasm_udf_max_memory_mb << 20;
        // Bound linear memory; leave the other limits (tables, instances) at their defaults.
        wasmtime_store_limiter(_store, max_memory > 0 ? max_memory : -1, -1, -1, -1, -1);
        // Nothing is granted: no preopened directories, environment or arguments, and stdio goes nowhere.
        if (wasmtime_error_t* err = wasmtime_context_set_wasi(_cx, wasi_config_new())) {
            return Status::InternalError(
                    fmt::format("cannot set up WASI for WebAssembly UDF {}: {}", _symbol, take_message(err, nullptr)));
        }
        wasmtime_context_set_epoch_deadline(_cx, WasmEngine::deadline_ticks());
        wasm_trap_t* trap = nullptr;
        wasmtime_error_t* err = wasmtime_instance_pre_instantiate(_module->instance_pre(), _cx, &_instance, &trap);
        if (err != nullptr || trap != nullptr) {
            return Status::RuntimeError(
                    fmt::format("cannot instantiate WebAssembly UDF {}: {}", _symbol, take_message(err, trap)));
        }

        wasmtime_extern_t item;
        if (!_get_export(kMemoryExport, &item) || item.kind != WASMTIME_EXTERN_MEMORY) {
            return Status::InvalidArgument(fmt::format("WebAssembly UDF module exports no memory '{}'", kMemoryExport));
        }
        _memory = item.of.memory;
        // A WASI reactor (wasi-sdk C/C++, Rust cdylib) runs its static constructors in _initialize,
        // which must be called once before any other export.
        if (_get_export(kInitializeExport, &item) && item.kind == WASMTIME_EXTERN_FUNC) {
            if (!has_i32_signature(_cx, item.of.func, 0, 0)) {
                return Status::InvalidArgument("WebAssembly UDF function '_initialize' must take and return nothing");
            }
            RETURN_IF_ERROR(_call(item.of.func, {}, nullptr));
        }
        RETURN_IF_ERROR(_get_func(kAllocExport, 1, 1, &_alloc_fn));
        RETURN_IF_ERROR(_get_func(kFreeExport, 2, 0, &_free_fn));
        RETURN_IF_ERROR(_get_func(_symbol.c_str(), 2, 1, &_eval_fn));
        _account_linear_memory(wasmtime_memory_data_size(_cx, &_memory));
        return Status::OK();
    }

protected:
    StatusOr<std::shared_ptr<RecordBatch>> do_evaluate(RecordBatch&& batch) override {
        auto status_or = _evaluate(batch);
        // Account for the memory the call made the instance grow, whatever its outcome.
        _account_linear_memory(wasmtime_memory_data_size(_cx, &_memory));
        return status_or;
    }

private:
    StatusOr<std::shared_ptr<RecordBatch>> _evaluate(const RecordBatch& batch) {
        ASSIGN_OR_RETURN(auto input, _serialize(batch));
        const auto in_len = static_cast<int32_t>(input->size());
        if (static_cast<int64_t>(in_len) != input->size()) {
            return Status::InvalidArgument(
                    fmt::format("WebAssembly UDF {} input batch of {} bytes exceeds 2 GiB", _symbol, input->size()));
        }

        // A fresh budget for every call: wasm_udf_call_timeout_ms is per batch.
        wasmtime_context_set_epoch_deadline(_cx, WasmEngine::deadline_ticks());

        int32_t in_ptr = 0;
        RETURN_IF_ERROR(_call(_alloc_fn, {in_len}, &in_ptr));
        RETURN_IF_ERROR(_check_range(in_ptr, in_len, "sr_alloc returned"));
        // Read the base only now: sr_alloc may have grown, and so moved, the memory.
        memcpy(wasmtime_memory_data(_cx, &_memory) + static_cast<uint32_t>(in_ptr), input->data(), in_len);

        int32_t ret = 0;
        RETURN_IF_ERROR(_call(_eval_fn, {in_ptr, in_len}, &ret));
        RETURN_IF_ERROR(_check_range(ret, 3 * sizeof(uint32_t), "result descriptor"));
        uint32_t desc[3];
        memcpy(desc, wasmtime_memory_data(_cx, &_memory) + static_cast<uint32_t>(ret), sizeof(desc));
        const uint32_t status = desc[0];
        const auto out_ptr = static_cast<int32_t>(desc[1]);
        const auto out_len = static_cast<int32_t>(desc[2]);
        RETURN_IF_ERROR(_check_range(out_ptr, out_len, "result buffer"));

        std::shared_ptr<arrow::Buffer> output;
        if (status == 0) {
            auto allocated = arrow::AllocateBuffer(out_len);
            RETURN_IF_ERROR(to_status(allocated.status()));
            output = std::move(allocated).ValueUnsafe();
            memcpy(output->mutable_data(), wasmtime_memory_data(_cx, &_memory) + static_cast<uint32_t>(out_ptr),
                   out_len);
        }
        std::string message;
        if (status != 0) {
            const char* p =
                    reinterpret_cast<const char*>(wasmtime_memory_data(_cx, &_memory)) + static_cast<uint32_t>(out_ptr);
            message.assign(p, std::min<size_t>(out_len, kMaxErrorMessageBytes));
        }
        RETURN_IF_ERROR(_call(_free_fn, {in_ptr, in_len}, nullptr));
        RETURN_IF_ERROR(_call(_free_fn, {out_ptr, out_len}, nullptr));

        if (status != 0) {
            return Status::RuntimeError(fmt::format("WebAssembly UDF {} failed: {}", _symbol, message));
        }
        return _deserialize(std::move(output), batch.num_rows());
    }

    StatusOr<std::shared_ptr<arrow::Buffer>> _serialize(const RecordBatch& batch) {
        auto sink = arrow::io::BufferOutputStream::Create();
        RETURN_IF_ERROR(to_status(sink.status()));
        auto writer = arrow::ipc::MakeStreamWriter(*sink, batch.schema());
        RETURN_IF_ERROR(to_status(writer.status()));
        RETURN_IF_ERROR(to_status((*writer)->WriteRecordBatch(batch)));
        RETURN_IF_ERROR(to_status((*writer)->Close()));
        auto buffer = (*sink)->Finish();
        RETURN_IF_ERROR(to_status(buffer.status()));
        return *buffer;
    }

    StatusOr<std::shared_ptr<RecordBatch>> _deserialize(std::shared_ptr<arrow::Buffer> output, int64_t num_rows) {
        auto reader = arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(output));
        if (!reader.ok()) {
            return Status::RuntimeError(fmt::format("WebAssembly UDF {} returned an invalid Arrow IPC stream: {}",
                                                    _symbol, reader.status().ToString()));
        }
        std::shared_ptr<RecordBatch> result;
        auto st = (*reader)->ReadNext(&result);
        if (!st.ok()) {
            return Status::RuntimeError(
                    fmt::format("WebAssembly UDF {} returned an invalid Arrow IPC stream: {}", _symbol, st.ToString()));
        }
        if (result == nullptr || result->num_columns() != 1 || result->num_rows() != num_rows) {
            return Status::RuntimeError(fmt::format(
                    "WebAssembly UDF {} must return one record batch of one column and {} rows, got {} columns and "
                    "{} rows",
                    _symbol, num_rows, result == nullptr ? 0 : result->num_columns(),
                    result == nullptr ? 0 : result->num_rows()));
        }
        return result;
    }

    Status _call(const wasmtime_func_t& fn, std::initializer_list<int32_t> args, int32_t* result) {
        wasmtime_val_t params[2];
        size_t n = 0;
        for (int32_t a : args) {
            params[n].kind = WASMTIME_I32;
            params[n++].of.i32 = a;
        }
        wasmtime_val_t ret;
        wasm_trap_t* trap = nullptr;
        wasmtime_error_t* err = wasmtime_func_call(_cx, &fn, params, n, &ret, result != nullptr ? 1 : 0, &trap);
        if (err == nullptr && trap == nullptr) {
            if (result != nullptr) {
                *result = ret.of.i32;
            }
            return Status::OK();
        }
        wasmtime_trap_code_t code;
        bool interrupted = trap != nullptr && wasmtime_trap_code(trap, &code) && code == WASMTIME_TRAP_CODE_INTERRUPT;
        std::string message = take_message(err, trap);
        if (interrupted) {
            return Status::TimedOut(fmt::format("WebAssembly UDF {} ran longer than wasm_udf_call_timeout_ms ({} ms)",
                                                _symbol, config::wasm_udf_call_timeout_ms));
        }
        return Status::RuntimeError(fmt::format("WebAssembly UDF {} trapped: {}", _symbol, message));
    }

    Status _check_range(int32_t ptr, int64_t len, const char* what) {
        uint64_t end = static_cast<uint64_t>(static_cast<uint32_t>(ptr)) + static_cast<uint64_t>(len);
        if (len < 0 || end > wasmtime_memory_data_size(_cx, &_memory)) {
            return Status::RuntimeError(fmt::format("WebAssembly UDF {}: {} [{}, +{}) is outside its memory", _symbol,
                                                    what, static_cast<uint32_t>(ptr), len));
        }
        return Status::OK();
    }

    bool _get_export(const char* name, wasmtime_extern_t* item) {
        return wasmtime_instance_export_get(_cx, &_instance, name, strlen(name), item);
    }

    Status _get_func(const char* name, size_t params, size_t results, wasmtime_func_t* fn) {
        wasmtime_extern_t item;
        if (!_get_export(name, &item) || item.kind != WASMTIME_EXTERN_FUNC) {
            return Status::InvalidArgument(fmt::format("WebAssembly UDF module exports no function '{}'", name));
        }
        if (!has_i32_signature(_cx, item.of.func, params, results)) {
            return Status::InvalidArgument(
                    fmt::format("WebAssembly UDF function '{}' must take {} i32 parameters and return {} i32 results",
                                name, params, results));
        }
        *fn = item.of.func;
        return Status::OK();
    }

    // Linear memory is mapped by wasmtime, not allocated through the malloc hook, so no mem tracker
    // sees it on its own. Charge it to the process-level wasm_udf tracker; a memory never shrinks, so
    // the charge only grows until the stub is destroyed. The tracker, not the query's, because the stub
    // is pooled and may be destroyed on any thread.
    void _account_linear_memory(size_t bytes) {
        MemTracker* tracker = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker();
        if (tracker == nullptr) {
            return;
        }
        auto now = static_cast<int64_t>(bytes);
        if (now > _accounted) {
            tracker->consume(now - _accounted);
        } else if (now < _accounted) {
            tracker->release(_accounted - now);
        }
        _accounted = now;
    }

    std::shared_ptr<WasmUdfModule> _module;
    const std::string _symbol;
    wasmtime_store_t* _store = nullptr;
    wasmtime_context_t* _cx = nullptr;
    wasmtime_instance_t _instance{};
    wasmtime_memory_t _memory{};
    wasmtime_func_t _alloc_fn{};
    wasmtime_func_t _free_fn{};
    wasmtime_func_t _eval_fn{};
    int64_t _accounted = 0;
};

} // namespace

std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmUdfModule> module,
                                                   const std::string& symbol) {
    auto stub = std::make_unique<WasmArrowFuncCallStub>(ctx, std::move(module), symbol);
    Status st = stub->init();
    if (!st.ok()) {
        return create_error_call_stub(std::move(st));
    }
    return stub;
}

} // namespace starrocks

#else // STARROCKS_WITH_WASM_UDF

namespace starrocks {

class WasmUdfModule {};

bool wasm_udf_supported() {
    return false;
}

static Status not_built() {
    return Status::NotSupported("this BE was built without WebAssembly UDF support (WITH_WASM_UDF=OFF)");
}

StatusOr<std::shared_ptr<WasmUdfModule>> compile_wasm_udf_module(const std::string& path) {
    return not_built();
}

std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmUdfModule> module,
                                                   const std::string& symbol) {
    return create_error_call_stub(not_built());
}

} // namespace starrocks

#endif // STARROCKS_WITH_WASM_UDF
