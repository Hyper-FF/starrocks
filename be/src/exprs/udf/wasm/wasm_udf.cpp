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

#include <fmt/format.h>

#include "runtime/wasm_udf_metrics.h"

namespace starrocks {

namespace {

[[maybe_unused]] WasmUdfMetrics& wasm_udf_metrics() {
    return WasmUdfMetrics::instance();
}

} // namespace

bool WasmModuleHandle::is_ready() const {
    return _ready.load(std::memory_order_acquire);
}

bool WasmModuleHandle::add_ready_callback(std::function<void()> callback) {
    std::lock_guard guard(_lock);
    if (_ready.load(std::memory_order_relaxed)) {
        return false;
    }
    _callbacks.emplace_back(std::move(callback));
    return true;
}

void WasmModuleHandle::set_result(StatusOr<std::shared_ptr<WasmUdfModule>> result, std::string origin) {
    std::vector<std::function<void()>> callbacks;
    {
        std::lock_guard guard(_lock);
        DCHECK(!_ready.load(std::memory_order_relaxed));
        if (result.ok()) {
            _module = std::move(result).value();
        } else {
            _status = result.status();
        }
        _origin = std::move(origin);
        _ready.store(true, std::memory_order_release);
        callbacks.swap(_callbacks);
    }
    _ready_cv.notify_all();
    for (auto& callback : callbacks) {
        callback();
    }
}

StatusOr<std::shared_ptr<WasmUdfModule>> WasmModuleHandle::module() const {
    std::lock_guard guard(_lock);
    if (!_ready.load(std::memory_order_relaxed)) {
        return Status::InternalError(fmt::format("WebAssembly UDF module {} is not loaded yet", _name));
    }
    if (!_status.ok()) {
        return _status;
    }
    return _module;
}

StatusOr<std::shared_ptr<WasmUdfModule>> WasmModuleHandle::wait(int64_t timeout_ms) {
    {
        std::unique_lock lock(_lock);
        if (!_ready_cv.wait_for(lock, std::chrono::milliseconds(std::max<int64_t>(timeout_ms, 0)),
                                [this] { return _ready.load(std::memory_order_relaxed); })) {
            return Status::TimedOut(
                    fmt::format("WebAssembly UDF module {} is still loading after {} ms", _name, timeout_ms));
        }
    }
    return module();
}

std::string WasmModuleHandle::origin() const {
    std::lock_guard guard(_lock);
    return _origin;
}

} // namespace starrocks

#ifdef STARROCKS_WITH_WASM_UDF

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/reader.h>
#include <arrow/ipc/writer.h>
#include <arrow/record_batch.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <wasi.h>
#include <wasmtime.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <sstream>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "base/crypto/sha.h"
#include "base/time/time.h"
#include "base/utility/arrow_utils.h"
#include "base/utility/defer_op.h"
#include "common/config_path_fwd.h"
#include "common/config_udf_fwd.h"
#include "common/thread/threadpool.h"
#include "runtime/current_thread.h"
#include "runtime/mem_tracker.h"
#include "runtime/runtime_env.h"
#include "runtime/runtime_state.h"

namespace starrocks {

namespace {

constexpr const char* kMemoryExport = "memory";
constexpr const char* kAllocExport = "sr_alloc";
constexpr const char* kFreeExport = "sr_free";
constexpr const char* kInitializeExport = "_initialize";

// The epoch advances on this period.
constexpr int64_t kEpochTickMs = 10;
// A running call stops this often, in epoch ticks, to see whether its query was cancelled
// or the call has run past wasm_udf_call_timeout_ms.
constexpr uint64_t kCheckTicks = 5;
// Room for one linear memory before it must move to grow. Without a guard region (see make_engine)
// a reservation smaller than 4 GiB costs explicit bounds checks either way; this only bounds the
// address space an instance takes, which the default (4 GiB plus guard) makes 4 GiB per instance.
constexpr uint64_t kMemoryReservation = 256ULL << 20;
// The most bytes of arguments in one call. A call holds its input, its output and the module's working
// copies in the instance's linear memory, which wasm_udf_max_memory_mb bounds (1 GiB by default), and
// some guest Arrow libraries refuse larger IPC messages (arrow-go: 256 MiB).
constexpr size_t kMaxBatchBytes = 64ULL << 20;
// A UDF error message longer than this is cut, so a broken module cannot flood the query's error.
constexpr size_t kMaxErrorMessageBytes = 4096;
// A compiled module on disk is only valid for the engine that compiled it: the wasmtime version and the
// engine settings below. Bump the suffix when those settings change.
constexpr const char* kCompiledModuleTag = "wasmtime-" WASMTIME_VERSION "-sr1";
// A module that failed to load is not retried by queries that come within this time.
constexpr int64_t kRetryFailedModuleAfterMs = 60 * 1000;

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

// A trap's message is a wasm backtrace of up to hundreds of lines followed by the cause ("Caused by:
// wasm trap: call stack exhausted"); a client shows only its start. Puts the cause first and keeps
// the innermost frames.
std::string summarize_trap(const std::string& message) {
    constexpr size_t kMaxFrames = 5;
    std::string cause = message;
    if (size_t at = message.rfind("Caused by:"); at != std::string::npos) {
        cause = message.substr(at + strlen("Caused by:"));
    }
    auto trim = [](std::string& t) {
        size_t b = t.find_first_not_of(" \t\n");
        size_t e = t.find_last_not_of(" \t\n");
        t = b == std::string::npos ? std::string() : t.substr(b, e - b + 1);
    };
    trim(cause);
    if (cause.rfind("wasm trap: ", 0) == 0) {
        cause = cause.substr(strlen("wasm trap: "));
    }
    // Frames look like "    3:   0x1c2 - module.wasm!function".
    std::vector<std::string> frames;
    size_t num_frames = 0;
    std::istringstream lines(message);
    for (std::string line; std::getline(lines, line);) {
        size_t colon = line.find(':');
        size_t dash = line.find(" - ");
        if (colon == std::string::npos || dash == std::string::npos || dash < colon) {
            continue;
        }
        std::string index = line.substr(0, colon);
        trim(index);
        if (index.empty() || index.find_first_not_of("0123456789") != std::string::npos) {
            continue;
        }
        ++num_frames;
        if (frames.size() < kMaxFrames) {
            std::string frame = line.substr(dash + 3);
            trim(frame);
            frames.push_back(std::move(frame));
        }
    }
    if (frames.empty()) {
        return cause;
    }
    std::string summary = cause + " (wasm backtrace: " + fmt::format("{}", fmt::join(frames, ", "));
    if (num_frames > frames.size()) {
        summary += fmt::format(", ... {} more frames", num_frames - frames.size());
    }
    return summary + ")";
}

// The engine every module is compiled for. Its settings fit wasm into the BE process:
// - no signal-based traps: out-of-bounds accesses are caught by explicit checks, so wasmtime installs
//   no SIGSEGV handler next to the BE's crash handler and the JVM's;
// - no guard region and a bounded reservation (kMemoryReservation): an instance takes hundreds of MB
//   of address space instead of more than 4 GiB;
// - parallel compilation: one module's functions compile on wasmtime's own threads (about 9x faster for
//   a module of 15 MB). Those threads have no mem tracker, so the process tracker gets what they allocate,
//   as it gets what the compiling thread allocates (see WasmModuleService::_load);
// - epoch interruption: a call that runs past wasm_udf_call_timeout_ms is stopped.
class WasmEngine {
public:
    static WasmEngine& instance() {
        // Never destroyed: modules cached by UserFunctionCache may outlive any static destructor.
        static auto* engine = new WasmEngine();
        return *engine;
    }

    wasm_engine_t* get() const { return _engine; }

private:
    WasmEngine() {
        wasm_config_t* config = wasm_config_new();
        wasmtime_config_signals_based_traps_set(config, false);
        wasmtime_config_memory_guard_size_set(config, 0);
        wasmtime_config_memory_reservation_set(config, kMemoryReservation);
        wasmtime_config_parallel_compilation_set(config, true);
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
    // `code_bytes`: the size of its compiled code, which wasmtime maps outside the malloc hook.
    WasmUdfModule(wasmtime_module_t* module, wasmtime_instance_pre_t* pre, int64_t code_bytes)
            : _module(module), _pre(pre), _code_bytes(code_bytes) {
        if (MemTracker* tracker = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker(); tracker != nullptr) {
            tracker->consume(_code_bytes);
        }
    }
    ~WasmUdfModule() {
        wasmtime_instance_pre_delete(_pre);
        wasmtime_module_delete(_module);
        if (MemTracker* tracker = RuntimeEnv::GetInstance()->wasm_udf_mem_tracker(); tracker != nullptr) {
            tracker->release(_code_bytes);
        }
    }
    WasmUdfModule(const WasmUdfModule&) = delete;
    WasmUdfModule& operator=(const WasmUdfModule&) = delete;

    // Linked once against WASI; instantiating it in a store only runs the module's start function.
    const wasmtime_instance_pre_t* instance_pre() const { return _pre; }
    int64_t code_bytes() const { return _code_bytes; }

private:
    wasmtime_module_t* _module;
    wasmtime_instance_pre_t* _pre;
    const int64_t _code_bytes;
};

bool wasm_udf_supported() {
    return true;
}

namespace {

StatusOr<std::vector<uint8_t>> read_module_file(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return Status::InternalError(fmt::format("cannot open WebAssembly UDF module {}", path));
    }
    return std::vector<uint8_t>((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

// Checks that `module`, compiled or loaded from `path`, exports what the ABI needs, and links it against
// WASI. Takes `module` over, also on failure.
StatusOr<std::shared_ptr<WasmUdfModule>> make_udf_module(wasmtime_module_t* module, const std::string& path,
                                                         int64_t code_bytes) {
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
    wasmtime_linker_t* linker = wasmtime_linker_new(WasmEngine::instance().get());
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
    return std::make_shared<WasmUdfModule>(module, pre, code_bytes);
}

StatusOr<wasmtime_module_t*> compile_module_bytes(const std::vector<uint8_t>& bytes, const std::string& path) {
    wasmtime_module_t* module = nullptr;
    if (wasmtime_error_t* err =
                wasmtime_module_new(WasmEngine::instance().get(), bytes.data(), bytes.size(), &module)) {
        return Status::InvalidArgument(
                fmt::format("invalid WebAssembly UDF module {}: {}", path, take_message(err, nullptr)));
    }
    return module;
}

} // namespace

StatusOr<std::shared_ptr<WasmUdfModule>> compile_wasm_udf_module(const std::string& path) {
    ASSIGN_OR_RETURN(auto bytes, read_module_file(path));
    // The module is shared by every query that uses the function for as long as this BE caches it:
    // charge it to the process, not to the query that happened to compile it.
    SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(RuntimeEnv::GetInstance()->process_mem_tracker());
    ASSIGN_OR_RETURN(auto* module, compile_module_bytes(bytes, path));
    return make_udf_module(module, path, 0);
}

namespace {

// Keeps the modules of the functions queries used lately in memory, and compiled modules on disk, so that
// a module is compiled once per content and engine, not once per query or per BE start.
//
// In memory, by the path of the downloaded .wasm file (which names the function and its version), so that
// acquire() needs no IO: a handle per path, ready or still loading. On disk, by the SHA-256 of the file's
// content and the engine (kCompiledModuleTag), under user_function_dir. Loading reads only files this BE
// wrote, never a compiled module from a user: wasmtime trusts what it deserializes.
class WasmModuleService {
public:
    static WasmModuleService& instance() {
        // Never destroyed: its pool may still be loading a module when static destructors run.
        static auto* service = new WasmModuleService();
        return *service;
    }

    StatusOr<std::shared_ptr<WasmModuleHandle>> acquire(const std::string& path) {
        std::lock_guard guard(_lock);
        const int64_t now = MonotonicMillis();
        if (auto it = _entries.find(path); it != _entries.end()) {
            Entry& entry = it->second;
            if (entry.failed_at_ms == 0 || now - entry.failed_at_ms < kRetryFailedModuleAfterMs) {
                entry.last_used_ms = now;
                if (entry.handle->is_ready()) {
                    wasm_udf_metrics().memory_hits.increment(1);
                }
                return entry.handle;
            }
            _entries.erase(it);
        }
        if (_pool == nullptr) {
            RETURN_IF_ERROR(ThreadPoolBuilder("wasm_udf_compile")
                                    .set_min_threads(0)
                                    .set_max_threads(std::max(1, config::wasm_udf_compile_thread_num))
                                    .build(&_pool));
            // Measure (and bound) what earlier runs of the BE left on disk.
            if (const std::string any = _disk_cache_path(""); !any.empty()) {
                RETURN_IF_ERROR(_pool->submit_func(
                        [dir = std::filesystem::path(any).parent_path()] { _trim_disk_cache(dir); }));
            }
        }
        auto handle = std::make_shared<WasmModuleHandle>(std::filesystem::path(path).filename().string());
        RETURN_IF_ERROR(_pool->submit_func([this, path, handle] { _load(path, handle); }));
        _entries.emplace(path, Entry{handle, now});
        wasm_udf_metrics().loading.increment(1);
        return handle;
    }

private:
    struct Entry {
        std::shared_ptr<WasmModuleHandle> handle;
        int64_t last_used_ms = 0;
        // The loaded module, which entries of other paths with the same content share, and its size; once loaded.
        const WasmUdfModule* module = nullptr;
        int64_t code_bytes = 0;
        // When it failed to load; 0 if it did not.
        int64_t failed_at_ms = 0;
    };

    void _load(const std::string& path, const std::shared_ptr<WasmModuleHandle>& handle) {
        // Shared by the queries of every function with this content: charge it to the process.
        SCOPED_THREAD_LOCAL_MEM_TRACKER_SETTER(RuntimeEnv::GetInstance()->process_mem_tracker());
        const int64_t start = MonotonicMillis();
        std::string origin;
        auto result = _load_or_compile(path, handle, &origin);
        const int64_t elapsed = MonotonicMillis() - start;
        origin = result.ok() ? fmt::format("{} in {} ms", origin, elapsed)
                             : fmt::format("failed in {} ms: {}", elapsed, result.status().message());
        LOG(INFO) << "WebAssembly UDF module " << path << ": " << origin;
        {
            std::lock_guard guard(_lock);
            if (auto it = _entries.find(path); it != _entries.end() && it->second.handle == handle) {
                if (result.ok()) {
                    it->second.module = result->get();
                    it->second.code_bytes = (*result)->code_bytes();
                } else {
                    it->second.failed_at_ms = std::max<int64_t>(MonotonicMillis(), 1);
                }
            }
            _evict_locked();
        }
        wasm_udf_metrics().loading.increment(-1);
        if (!result.ok()) {
            wasm_udf_metrics().failures.increment(1);
        }
        // Wakes the fragments that wait for it, outside the lock.
        handle->set_result(std::move(result), std::move(origin));
    }

    StatusOr<std::shared_ptr<WasmUdfModule>> _load_or_compile(const std::string& path,
                                                              const std::shared_ptr<WasmModuleHandle>& handle,
                                                              std::string* origin) {
        ASSIGN_OR_RETURN(auto bytes, read_module_file(path));
        SHA256Digest sha;
        sha.update(bytes.data(), bytes.size());
        sha.digest();
        const std::string digest = sha.hex();

        // The same content as another function, or another version of this one: still loaded, or being loaded
        // by another task, whose result this one takes. That task runs already, so waiting for it cannot starve.
        std::shared_ptr<WasmModuleHandle> loading;
        {
            std::lock_guard guard(_lock);
            if (auto it = _by_digest.find(digest); it != _by_digest.end()) {
                if (auto module = it->second.lock(); module != nullptr) {
                    *origin = "shared with another function";
                    wasm_udf_metrics().memory_hits.increment(1);
                    return module;
                }
            }
            if (auto [it, inserted] = _loading_by_digest.emplace(digest, handle); !inserted) {
                loading = it->second;
            }
        }
        if (loading != nullptr) {
            auto module = loading->wait(std::numeric_limits<int32_t>::max());
            if (module.ok()) {
                *origin = "shared with another function";
                return module;
            }
            // It failed; this task tries on its own, without taking the content over.
        }
        DeferOp done([&] {
            std::lock_guard guard(_lock);
            if (auto it = _loading_by_digest.find(digest); it != _loading_by_digest.end() && it->second == handle) {
                _loading_by_digest.erase(it);
            }
        });

        const std::string cached = _disk_cache_path(digest);
        if (!cached.empty()) {
            std::error_code ec;
            if (std::filesystem::exists(cached, ec)) {
                auto size = static_cast<int64_t>(std::filesystem::file_size(cached, ec));
                wasmtime_module_t* module = nullptr;
                wasmtime_error_t* err =
                        wasmtime_module_deserialize_file(WasmEngine::instance().get(), cached.c_str(), &module);
                if (err == nullptr) {
                    // Most recently used last, for _trim_disk_cache.
                    std::filesystem::last_write_time(cached, std::filesystem::file_time_type::clock::now(), ec);
                    *origin = "loaded from the disk cache";
                    wasm_udf_metrics().disk_hits.increment(1);
                    return _remember(digest, make_udf_module(module, path, size));
                }
                // Not this engine's, or damaged: compile it again, which replaces it.
                LOG(WARNING) << "cannot load compiled WebAssembly UDF module " << cached << ", compiling " << path
                             << " again: " << take_message(err, nullptr);
                std::filesystem::remove(cached, ec);
            }
        }

        const int64_t start = MonotonicMillis();
        ASSIGN_OR_RETURN(auto* module, compile_module_bytes(bytes, path));
        wasm_udf_metrics().compiled.increment(1);
        wasm_udf_metrics().compile_ms.increment(MonotonicMillis() - start);
        wasm_byte_vec_t serialized{};
        int64_t code_bytes = 0;
        if (wasmtime_error_t* err = wasmtime_module_serialize(module, &serialized); err == nullptr) {
            code_bytes = static_cast<int64_t>(serialized.size);
            if (!cached.empty()) {
                _write_disk_cache(cached, serialized);
            }
            wasm_byte_vec_delete(&serialized);
        } else {
            LOG(WARNING) << "cannot serialize WebAssembly UDF module " << path << ": " << take_message(err, nullptr);
        }
        *origin = fmt::format("compiled from {} bytes", bytes.size());
        return _remember(digest, make_udf_module(module, path, code_bytes));
    }

    StatusOr<std::shared_ptr<WasmUdfModule>> _remember(const std::string& digest,
                                                       StatusOr<std::shared_ptr<WasmUdfModule>> module) {
        if (module.ok()) {
            std::lock_guard guard(_lock);
            _by_digest[digest] = *module;
        }
        return module;
    }

    // Drops the modules used least recently while those in memory take more than wasm_udf_module_cache_mb,
    // and the failures old enough to be retried. A dropped module lives on in the queries that use it.
    void _evict_locked() {
        const int64_t now = MonotonicMillis();
        for (auto it = _entries.begin(); it != _entries.end();) {
            bool retry = it->second.failed_at_ms != 0 && now - it->second.failed_at_ms >= kRetryFailedModuleAfterMs;
            it = retry ? _entries.erase(it) : std::next(it);
        }
        // Each module once, however many paths share it.
        auto loaded_bytes = [this] {
            std::unordered_set<const WasmUdfModule*> counted;
            int64_t total = 0;
            for (const auto& [_, entry] : _entries) {
                if (entry.module != nullptr && counted.insert(entry.module).second) {
                    total += entry.code_bytes;
                }
            }
            return total;
        };
        const int64_t limit = std::max<int64_t>(config::wasm_udf_module_cache_mb, 0) << 20;
        int64_t total = loaded_bytes();
        while (total > limit) {
            auto victim = _entries.end();
            for (auto it = _entries.begin(); it != _entries.end(); ++it) {
                if (it->second.module != nullptr &&
                    (victim == _entries.end() || it->second.last_used_ms < victim->second.last_used_ms)) {
                    victim = it;
                }
            }
            if (victim == _entries.end()) {
                break;
            }
            _entries.erase(victim);
            total = loaded_bytes();
        }
        for (auto it = _by_digest.begin(); it != _by_digest.end();) {
            it = it->second.expired() ? _by_digest.erase(it) : std::next(it);
        }
        wasm_udf_metrics().memory_bytes.set_value(total);
    }

    // Empty if the disk cache is off (wasm_udf_disk_cache_mb <= 0).
    static std::string _disk_cache_path(const std::string& digest) {
        if (config::wasm_udf_disk_cache_mb <= 0 || config::user_function_dir.empty()) {
            return {};
        }
        return fmt::format("{}/wasm_cache/{}.{}.cwasm", config::user_function_dir, digest, kCompiledModuleTag);
    }

    // Writes a temporary file and renames it, so that a reader never sees a partial module. Failing to
    // cache only costs a compilation later.
    void _write_disk_cache(const std::string& cached, const wasm_byte_vec_t& serialized) {
        std::error_code ec;
        const std::filesystem::path dir = std::filesystem::path(cached).parent_path();
        std::filesystem::create_directories(dir, ec);
        const std::string tmp = fmt::format("{}.tmp.{}", cached, static_cast<uint64_t>(pthread_self()));
        {
            std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
            out.write(serialized.data, static_cast<std::streamsize>(serialized.size));
            out.close();
            if (!out) {
                LOG(WARNING) << "cannot write compiled WebAssembly UDF module " << tmp;
                std::filesystem::remove(tmp, ec);
                return;
            }
        }
        std::filesystem::rename(tmp, cached, ec);
        if (ec) {
            LOG(WARNING) << "cannot write compiled WebAssembly UDF module " << cached << ": " << ec.message();
            std::filesystem::remove(tmp, ec);
            return;
        }
        _trim_disk_cache(dir);
    }

    // Removes the compiled modules used least recently while they take more than wasm_udf_disk_cache_mb.
    static void _trim_disk_cache(const std::filesystem::path& dir) {
        std::error_code ec;
        std::vector<std::pair<std::filesystem::file_time_type, std::filesystem::path>> files;
        int64_t total = 0;
        for (const auto& item : std::filesystem::directory_iterator(dir, ec)) {
            if (item.path().extension() != ".cwasm") {
                continue;
            }
            total += static_cast<int64_t>(item.file_size(ec));
            files.emplace_back(item.last_write_time(ec), item.path());
        }
        std::sort(files.begin(), files.end());
        const int64_t limit = std::max<int64_t>(config::wasm_udf_disk_cache_mb, 0) << 20;
        for (const auto& [_, file] : files) {
            if (total <= limit) {
                break;
            }
            total -= static_cast<int64_t>(std::filesystem::file_size(file, ec));
            std::filesystem::remove(file, ec);
        }
        wasm_udf_metrics().disk_bytes.set_value(total);
    }

    std::mutex _lock;
    std::unordered_map<std::string, Entry> _entries;
    std::unordered_map<std::string, std::weak_ptr<WasmUdfModule>> _by_digest;
    // The task loading each content, for the tasks of other paths with the same content.
    std::unordered_map<std::string, std::shared_ptr<WasmModuleHandle>> _loading_by_digest;
    std::unique_ptr<ThreadPool> _pool;
};

} // namespace

StatusOr<std::shared_ptr<WasmModuleHandle>> acquire_wasm_udf_module(const std::string& path) {
    return WasmModuleService::instance().acquire(path);
}

namespace {

class WasmArrowFuncCallStub final : public AbstractArrowFuncCallStub {
public:
    WasmArrowFuncCallStub(FunctionContext* ctx, std::shared_ptr<WasmUdfModule> module, std::string symbol)
            : AbstractArrowFuncCallStub(ctx),
              _module(std::move(module)),
              _symbol(std::move(symbol)),
              _cancelled(ctx->state() != nullptr ? &ctx->state()->cancelled_ref() : nullptr),
              _mem_tracker(ctx->state() != nullptr ? ctx->state()->instance_mem_tracker_ptr() : nullptr) {}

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
        wasmtime_store_epoch_deadline_callback(_store, &WasmArrowFuncCallStub::_on_epoch_deadline, this, nullptr);
        _start_call();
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
    size_t max_batch_bytes() const override { return kMaxBatchBytes; }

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
        _start_call();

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
        std::string message = take_message(err, trap);
        // _on_epoch_deadline stopped the call.
        switch (_stopped) {
        case Stop::CANCELLED:
            return Status::Cancelled(fmt::format("WebAssembly UDF {} stopped: the query was cancelled", _symbol));
        case Stop::TIMED_OUT:
            return Status::TimedOut(fmt::format("WebAssembly UDF {} ran longer than wasm_udf_call_timeout_ms ({} ms)",
                                                _symbol, _timeout_ms));
        case Stop::NONE:
            break;
        }
        return Status::RuntimeError(fmt::format("WebAssembly UDF {} trapped: {}", _symbol, summarize_trap(message)));
    }

    // Arms the checks for the next call: the call stops when the query is cancelled or after
    // wasm_udf_call_timeout_ms.
    void _start_call() {
        _stopped = Stop::NONE;
        _timeout_ms = config::wasm_udf_call_timeout_ms;
        _deadline_ms = _timeout_ms > 0 ? MonotonicMillis() + _timeout_ms : std::numeric_limits<int64_t>::max();
        wasmtime_context_set_epoch_deadline(_cx, kCheckTicks);
    }

    // Called on the thread running the guest each time it reaches its epoch deadline: stops the call by
    // returning an error, or lets it run kCheckTicks more.
    static wasmtime_error_t* _on_epoch_deadline(const wasmtime_context_t*, void* data, uint64_t* delta,
                                                wasmtime_update_deadline_kind_t* kind) {
        auto* stub = static_cast<WasmArrowFuncCallStub*>(data);
        if (stub->_cancelled != nullptr && stub->_cancelled->load(std::memory_order_acquire)) {
            stub->_stopped = Stop::CANCELLED;
        } else if (MonotonicMillis() >= stub->_deadline_ms) {
            stub->_stopped = Stop::TIMED_OUT;
        } else {
            *delta = kCheckTicks;
            *kind = WASMTIME_UPDATE_DEADLINE_CONTINUE;
            return nullptr;
        }
        return wasmtime_error_new("WebAssembly UDF call stopped");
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
    // sees it on its own. Charge it to the mem tracker of the fragment instance the stub serves, so
    // that it counts in the query's memory and its limit; a memory never shrinks, so the charge only
    // grows until the stub is destroyed. The stub holds the tracker: it may be destroyed on any thread.
    // Without a fragment (in tests), the process-level wasm_udf tracker takes the charge.
    void _account_linear_memory(size_t bytes) {
        MemTracker* tracker =
                _mem_tracker != nullptr ? _mem_tracker.get() : RuntimeEnv::GetInstance()->wasm_udf_mem_tracker();
        if (tracker == nullptr) {
            return;
        }
        auto now = static_cast<int64_t>(bytes);
        if (now > _accounted) {
            tracker->consume(now - _accounted);
        } else if (now < _accounted) {
            tracker->release(_accounted - now);
        }
        wasm_udf_metrics().instance_memory_bytes.increment(now - _accounted);
        _accounted = now;
    }

    enum class Stop { NONE, CANCELLED, TIMED_OUT };

    std::shared_ptr<WasmUdfModule> _module;
    const std::string _symbol;
    // The query's cancellation flag; the fragment outlives its stubs.
    const std::atomic<bool>* _cancelled;
    // Charged with the instance's linear memory; nullptr for the process-level wasm_udf tracker.
    const std::shared_ptr<MemTracker> _mem_tracker;
    int64_t _timeout_ms = 0;
    int64_t _deadline_ms = 0;
    Stop _stopped = Stop::NONE;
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

StatusOr<std::shared_ptr<WasmModuleHandle>> acquire_wasm_udf_module(const std::string& path) {
    return not_built();
}

std::unique_ptr<UDFCallStub> create_wasm_call_stub(FunctionContext* ctx, std::shared_ptr<WasmUdfModule> module,
                                                   const std::string& symbol) {
    return create_error_call_stub(not_built());
}

} // namespace starrocks

#endif // STARROCKS_WITH_WASM_UDF
