---
displayed_sidebar: docs
sidebar_position: 0.92
description: "使用 WebAssembly 模块创建在 BE 沙箱中运行的标量 UDF。"
products: [oss, enterprise, cloud, anywhere]
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# WebAssembly UDF

<Experimental />

本文介绍如何将标量用户自定义函数（UDF）开发为 WebAssembly（Wasm）模块。

Wasm UDF 是一个 `.wasm` 文件，可以由任何能编译到 WebAssembly 的语言生成，例如 Rust、C、C++、Go 或 Zig。BE 在自身进程内的 WebAssembly 沙箱中运行它：UDF 只能访问自己的内存，无法访问 BE 的文件、网络或环境。出错的 UDF 只会导致调用它的查询失败，而不会影响 BE。

数据行按批传给 UDF，格式为 [Arrow IPC 流式格式](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format)，因此 UDF 可以使用所用语言的 Arrow 库读取参数并构造结果。

目前，StarRocks 仅支持标量 Wasm UDF。

## 前提条件

- 在 StarRocks 中通过在 FE 配置文件 **fe/conf/fe.conf** 中设置 `enable_udf` 为 `true` 来启用 UDF，然后重启 FE 节点以使配置生效。更多信息请参见 [FE configuration - enable_udf](../../administration/configuration/FE_parameters/FE_parameters.md#enable_udf)。
- BE 必须在编译时开启 WebAssembly UDF 支持（编译选项 `WITH_WASM_UDF=ON`）。未开启该选项编译的 BE 上，调用 Wasm UDF 的查询会失败。
- 通过 HTTP 提供 `.wasm` 文件，以便 FE 和 BE 下载。

## 开发 Wasm UDF

Wasm UDF 是一个 WebAssembly 核心模块（例如以 `wasm32-wasip1` 为编译目标），需要导出以下内容：

| **导出项**                         | **说明**                                                     |
| ---------------------------------- | ------------------------------------------------------------ |
| `memory`                           | 模块的线性内存。                                             |
| `sr_alloc(len: i32) -> i32`        | 在 `memory` 中分配 `len` 字节的缓冲区并返回其地址。BE 将每次调用的输入写入该缓冲区。 |
| `sr_free(ptr: i32, len: i32)`      | 释放由 `sr_alloc` 或 UDF 函数返回的缓冲区。                  |
| `<symbol>(ptr: i32, len: i32) -> i32` | UDF 函数。`ptr` 处的输入是一个 Arrow IPC 流，包含一个 Record Batch，其各列为函数的参数。函数返回三个小端无符号 32 位整数 `status`、`out_ptr`、`out_len` 的地址。`status` 为 `0` 时，`out_ptr` 处的输出是一个 Arrow IPC 流，包含一个只有一列（即结果）的 Record Batch，行数与输入相同。否则，输出为 UTF-8 错误信息，查询以该信息失败。 |

每次调用后，BE 复制输出，然后调用 `sr_free` 释放输入和输出缓冲区。

如果模块导出了 `_initialize`，BE 会按 WASI 的要求在调用其他函数之前先调用它一次。

模块可以导入 WASI preview 1 函数（`wasi_snapshot_preview1`），以便使用所用语言的标准库编译。BE 不授予任何 WASI 资源：没有预打开的目录、环境变量或参数，写到 stdout 和 stderr 的内容会被丢弃。导入其他内容的模块无法使用。

### 示例：Rust UDF

以下 Rust 库使用 [arrow-rs](https://github.com/apache/arrow-rs) 实现 `add_one(BIGINT) -> BIGINT`。函数 `add_one` 是 UDF 的逻辑，其余部分是上文所述的调用约定，对所有 UDF 都相同。

**Cargo.toml**：

```toml
[package]
name = "add_one"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
arrow-array = { version = "60", default-features = false }
arrow-ipc = { version = "60", default-features = false }
arrow-schema = { version = "60", default-features = false }

[profile.release]
opt-level = 3
lto = true
panic = "abort"
strip = true
```

**src/lib.rs**：

```rust
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, DataType, Field, Schema};

// The UDF itself: add_one(BIGINT) -> BIGINT. NULL in, NULL out.
fn add_one(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let input = batch.column(0).as_primitive::<Int64Type>();
    let output: Int64Array = input.iter().map(|v| v.map(|x| x + 1)).collect();
    let schema = Schema::new(vec![Field::new("result", DataType::Int64, true)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(output)])
}

// Everything below is the calling convention, the same for every UDF.

fn run(input: &[u8], udf: fn(&RecordBatch) -> Result<RecordBatch, ArrowError>) -> Result<Vec<u8>, ArrowError> {
    let mut reader = StreamReader::try_new(Cursor::new(input), None)?;
    let batch = reader
        .next()
        .ok_or_else(|| ArrowError::InvalidArgumentError("no input batch".into()))??;
    let result = udf(&batch)?;
    let mut writer = StreamWriter::try_new(Vec::new(), &result.schema())?;
    writer.write(&result)?;
    writer.finish()?;
    writer.into_inner()
}

static mut RESULT: [u32; 3] = [0; 3];

fn evaluate(ptr: u32, len: u32, udf: fn(&RecordBatch) -> Result<RecordBatch, ArrowError>) -> u32 {
    let input = unsafe { std::slice::from_raw_parts(ptr as *const u8, len as usize) };
    let (status, bytes) = match run(input, udf) {
        Ok(ipc) => (0, ipc),
        Err(e) => (1, e.to_string().into_bytes()),
    };
    let bytes = bytes.into_boxed_slice();
    let (out_len, out_ptr) = (bytes.len() as u32, Box::into_raw(bytes) as *mut u8 as u32);
    unsafe {
        RESULT = [status, out_ptr, out_len];
        std::ptr::addr_of!(RESULT) as u32
    }
}

#[no_mangle]
pub extern "C" fn sr_alloc(len: u32) -> u32 {
    Box::into_raw(vec![0u8; len as usize].into_boxed_slice()) as *mut u8 as u32
}

#[no_mangle]
pub unsafe extern "C" fn sr_free(ptr: u32, len: u32) {
    drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr as *mut u8, len as usize)));
}

#[no_mangle]
pub extern "C" fn add_one_udf(ptr: u32, len: u32) -> u32 {
    evaluate(ptr, len, add_one)
}
```

编译：

```bash
rustup target add wasm32-wasip1
cargo build --release --target wasm32-wasip1
# The module is target/wasm32-wasip1/release/add_one.wasm
```

## 创建和使用 Wasm UDF

语法：

```SQL
CREATE [GLOBAL] FUNCTION function_name(arg_type [, ...])
RETURNS return_type
PROPERTIES ("key" = "value" [, ...])
```

属性包括：

| **属性** | **必选** | **说明**                                                     |
| -------- | -------- | ------------------------------------------------------------ |
| type     | 是       | UDF 的类型。设置为 `Wasm`。                                  |
| symbol   | 是       | 模块导出的 UDF 函数名。                                      |
| file     | 是       | 可下载 `.wasm` 文件的 HTTP URL。文件名必须以 `.wasm` 结尾。  |
| input    | 否       | 输入类型。仅支持 `arrow`，也是默认值。                       |

示例：

```SQL
CREATE FUNCTION add_one(BIGINT)
RETURNS BIGINT
PROPERTIES (
    "type" = "Wasm",
    "symbol" = "add_one_udf",
    "file" = "http://HTTP_IP:HTTP_PORT/add_one.wasm"
);

SELECT add_one(41);
```

FE 不运行模块，因此模块未导出上述函数的问题只会在查询调用该函数时报告。

## Arrow 数据类型

输入 Batch 的各列以及结果列使用的 Arrow 类型与 [Python UDF](./Python_UDF.md) 矢量化输入相同。例如，`BIGINT` 以 Arrow `Int64` 传递，`VARCHAR` 以 Arrow `Utf8` 传递。结果列必须使用函数返回类型对应的 Arrow 类型。

Arrow `Utf8` 存放 UTF-8 文本，大多数 Arrow 库在读取 Batch 时会检查这一点。因此，不是合法 UTF-8 的 `VARCHAR` 值可能导致调用失败，报错来自 UDF 中的 Arrow 库。

## 编译与缓存

BE 需要先把模块编译为机器码，查询才能调用它。几百 KB 的模块编译不到一秒，超过 10 MB 的模块需要数秒。编译在后台进行：调用尚未编译模块的查询会先等待编译完成再开始执行。等待时间在 Query Profile 中计入 `PreconditionBlockTime`，同时信息字段 `WasmUdfModule(<symbol>)` 说明该模块是新编译的、从磁盘缓存加载的，还是已在内存中。

每个模块在 BE 上只编译一次：

- BE 在内存中为后续查询保留编译好的模块，上限为 `wasm_udf_module_cache_mb`（默认值：`1024`）。
- BE 在 `user_function_dir` 目录下保留编译好的模块，上限为 `wasm_udf_disk_cache_mb`（默认值：`4096`），BE 重启后无需重新编译。
- 由同一个 `.wasm` 文件创建的多个函数共用一个编译好的模块。
- 同时编译的模块数不超过 `wasm_udf_compile_thread_num`（默认值：`2`）。

模块编译失败时，调用它的查询会失败并返回原因。一分钟内 BE 不会再次编译该模块。

## 限制

以下 BE 配置项限制 Wasm UDF，修改无需重启 BE。

- `wasm_udf_max_memory_mb`（默认值：`1024`）：Wasm UDF 单个实例最多可使用的内存。UDF 需要更多内存时，查询失败。
- `wasm_udf_call_timeout_ms`（默认值：`300000`）：单次调用（一批数据行）的最长运行时间。超时的调用会被中止，查询失败。`0` 表示不限制。查询被取消（例如 `KILL QUERY`）或超时后，正在运行的调用也会在约 50 毫秒内中止。

单次调用传入的参数最多 64 MB。更大的 Batch（例如包含长字符串）会拆分为多次调用。

每个执行 Wasm UDF 的 Pipeline Driver 使用各自的模块实例，以便并行调用。这些实例的内存计入所属查询的内存，因此同样受 `query_mem_limit` 和资源组的限制；指标 `wasm_udf_instance_memory_bytes` 显示其总量。已加载模块的编译代码由 BE 内存 Tracker `wasm_udf` 统计。
