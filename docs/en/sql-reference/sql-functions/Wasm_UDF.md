---
displayed_sidebar: docs
sidebar_position: 0.92
description: "Create scalar UDFs from WebAssembly modules that run inside the BE in a sandbox."
products: [oss, enterprise, cloud, anywhere]
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# WebAssembly UDF

<Experimental />

This topic describes how to develop scalar User Defined Functions (UDFs) as WebAssembly (Wasm) modules.

A Wasm UDF is a `.wasm` file compiled from any language that targets WebAssembly, such as Rust, C, C++, Go, or Zig. The BE runs it inside its own process in a WebAssembly sandbox: the UDF can only reach its own memory, and it has no access to files, the network, or the environment of the BE. A faulty UDF fails the query that calls it, not the BE.

Rows are passed to the UDF in batches, in the [Arrow IPC streaming format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format), so the UDF can use the Arrow library of its language to read its arguments and build its results.

Currently, StarRocks only supports scalar Wasm UDFs.

## Prerequisites

- Enable UDF in StarRocks by setting `enable_udf` to `true` in the FE configuration file **fe/conf/fe.conf**, and then restart the FE nodes to allow the configuration to take effect. For more information, see [FE configuration - enable_udf](../../administration/configuration/FE_parameters/FE_parameters.md#enable_udf).
- The BE must be built with WebAssembly UDF support (the build option `WITH_WASM_UDF=ON`). A BE built without it fails queries that call a Wasm UDF.
- Serve the `.wasm` file over HTTP, so that the FE and the BEs can download it.

## Develop a Wasm UDF

A Wasm UDF is a WebAssembly core module (for example, built for the target `wasm32-wasip1`) that exports the following:

| **Export**                         | **Description**                                              |
| ---------------------------------- | ------------------------------------------------------------ |
| `memory`                           | The linear memory of the module.                             |
| `sr_alloc(len: i32) -> i32`        | Allocates a buffer of `len` bytes in `memory` and returns its address. The BE writes the input of a call there. |
| `sr_free(ptr: i32, len: i32)`      | Frees a buffer returned by `sr_alloc` or by the UDF function. |
| `<symbol>(ptr: i32, len: i32) -> i32` | The UDF function. The input at `ptr` is an Arrow IPC stream that holds one record batch, whose columns are the arguments of the function. The function returns the address of three little-endian unsigned 32-bit integers: `status`, `out_ptr`, and `out_len`. If `status` is `0`, the output at `out_ptr` is an Arrow IPC stream that holds one record batch of one column, the results, with as many rows as the input. Otherwise, the output is a UTF-8 error message, and the query fails with it. |

After each call, the BE copies the output out and frees both the input and the output buffers by calling `sr_free`.

If the module exports `_initialize`, the BE calls it once before any other function, as WASI requires.

A module can import the WASI preview 1 functions (`wasi_snapshot_preview1`), so that it can be built with the standard library of its language. The BE grants no WASI resources: there are no preopened directories, environment variables, or arguments, and output to stdout and stderr is discarded. A module that imports anything else cannot be used.

### Example: a Rust UDF

The following Rust library implements `add_one(BIGINT) -> BIGINT` with the [arrow-rs](https://github.com/apache/arrow-rs) crates. The function `add_one` holds the logic of the UDF. The rest is the calling convention described above, and is the same for every UDF.

**Cargo.toml**:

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

**src/lib.rs**:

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

Build it:

```bash
rustup target add wasm32-wasip1
cargo build --release --target wasm32-wasip1
# The module is target/wasm32-wasip1/release/add_one.wasm
```

## Create and use a Wasm UDF

Syntax:

```SQL
CREATE [GLOBAL] FUNCTION function_name(arg_type [, ...])
RETURNS return_type
PROPERTIES ("key" = "value" [, ...])
```

Properties include:

| **Property** | **Required** | **Description**                                              |
| ------------ | ------------ | ------------------------------------------------------------ |
| type         | Yes          | The type of the UDF. Set it to `Wasm`.                       |
| symbol       | Yes          | The name of the UDF function that the module exports.        |
| file         | Yes          | The HTTP URL from which the `.wasm` file can be downloaded. The file name must have the suffix `.wasm`. |
| input        | No           | Type of input. Only `arrow` is supported, which is also the default. |

Example:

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

The FE does not run the module, so a module that does not export the functions above is only reported when a query calls the function.

## Arrow data types

The columns of the input batch, and the result column, use the same Arrow types as the vectorized input of [Python UDFs](./Python_UDF.md#mapping-between-sql-data-types-and-python-data-types). For example, `BIGINT` is passed as Arrow `Int64`, and `VARCHAR` as Arrow `Utf8`. The result column must have the Arrow type of the return type of the function.

Arrow `Utf8` holds UTF-8 text, and most Arrow libraries check that it does when they read a batch. A `VARCHAR` value that is not valid UTF-8 can then fail the call, with the error of the library in the UDF.

## Compilation and caching

A BE compiles a module to machine code before a query can call it. Compiling takes from less than a second for a module of a few hundred KB to several seconds for a module of more than 10 MB. It runs in the background: a query that calls a module not compiled yet waits for it before it starts, and the wait is reported in the query profile as `PreconditionBlockTime`, next to the info string `WasmUdfModule(<symbol>)`, which says whether the module was compiled, loaded from the disk cache, or already loaded.

The BE compiles each module once:

- It keeps compiled modules in memory for later queries, up to `wasm_udf_module_cache_mb` (default: `1024`).
- It keeps compiled modules on disk, in the directory of `user_function_dir`, up to `wasm_udf_disk_cache_mb` (default: `4096`), so that it does not compile them again after a restart.
- Functions created from the same `.wasm` file share one compiled module.
- At most `wasm_udf_compile_thread_num` (default: `2`) modules compile at the same time.

When a module fails to compile, the queries that call it fail with the reason. The BE does not compile it again for one minute.

## Limits

The following BE configuration items limit Wasm UDFs. You can change them without restarting the BE.

- `wasm_udf_max_memory_mb` (default: `1024`): the most memory that one instance of a Wasm UDF can use. When the UDF needs more, the query fails.
- `wasm_udf_call_timeout_ms` (default: `300000`): how long one call (one batch of rows) can run. When a call runs longer, it is stopped and the query fails. `0` means no limit. A call is also stopped within about 50 ms when its query is cancelled or times out, for example by `KILL QUERY`.

A batch passes at most 64 MB of arguments to one call. A larger batch, for example of long strings, is split into several calls.

Each pipeline driver that evaluates a Wasm UDF uses its own instance of the module, so that calls run in parallel. The memory of these instances counts in the memory of their queries, so `query_mem_limit` and resource groups also bound it; the metric `wasm_udf_instance_memory_bytes` shows their total. The compiled code of loaded modules is reported by the BE memory tracker `wasm_udf`.
