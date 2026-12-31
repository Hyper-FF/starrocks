# StarRocks WebAssembly UDFs in C++

Write a StarRocks [WebAssembly UDF](../../../docs/en/sql-reference/sql-functions/Wasm_UDF.md) in C++ as a function over a batch of rows. The library in this directory does the rest of what the module needs: it exports the memory functions the BE calls, reads the arguments from Arrow and writes the result back. The arrays are those of [nanoarrow](https://arrow.apache.org/nanoarrow/), a small Arrow library in C that compiles to WebAssembly.

## Build the examples

You need [wasi-sdk](https://github.com/WebAssembly/wasi-sdk/releases) (tested with 35) and CMake 3.28 or later. CMake downloads nanoarrow when it configures the build.

```bash
export WASI_SDK=/path/to/wasi-sdk
cmake -B build -DCMAKE_TOOLCHAIN_FILE=$WASI_SDK/share/cmake/wasi-sdk-p1.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

This builds `build/udfs.wasm` from [examples/udfs.cc](examples/udfs.cc). It exports four UDFs:

| Symbol        | Function                     | What it returns                                     |
| ------------- | ---------------------------- | --------------------------------------------------- |
| `add_one`     | `(BIGINT) -> BIGINT`         | the argument plus 1                                 |
| `upper_ascii` | `(STRING) -> STRING`         | the argument with ASCII letters in upper case       |
| `concat2`     | `(STRING, STRING) -> STRING` | the two arguments, one after the other              |
| `checked_div` | `(BIGINT, BIGINT) -> BIGINT` | the first argument divided by the second; fails the query on a division by zero |

Each one returns NULL for a NULL argument. Serve the file over HTTP from a host that the FE and the BEs can reach, and create the functions:

```SQL
CREATE FUNCTION add_one(BIGINT)
RETURNS BIGINT
PROPERTIES (
    "type" = "Wasm",
    "symbol" = "add_one",
    "file" = "http://HTTP_IP:HTTP_PORT/udfs.wasm"
);

CREATE FUNCTION concat2(STRING, STRING)
RETURNS STRING
PROPERTIES (
    "type" = "Wasm",
    "symbol" = "concat2",
    "file" = "http://HTTP_IP:HTTP_PORT/udfs.wasm"
);

SELECT add_one(41), concat2('Star', 'Rocks');
```

## Write a UDF

A UDF reads the arguments from `args`, which has one child per argument and `args->length` rows, and appends one value per row to `result`. `STARROCKS_WASM_UDF` exports it under the symbol of `CREATE FUNCTION`, with the Arrow type of the values it appends:

```cpp
#include "starrocks_wasm_udf.h"

static ArrowErrorCode add_one(const ArrowArrayView* args, ArrowArray* result, ArrowError* error) {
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
```

- The Arrow types of the arguments and of the result are those of the SQL types, as described in [Arrow data types](../../../docs/en/sql-reference/sql-functions/Wasm_UDF.md#arrow-data-types). For example, `BIGINT` is `NANOARROW_TYPE_INT64` and `STRING` is `NANOARROW_TYPE_STRING`.
- To fail the query, describe the error with `ArrowErrorSet(error, ...)` and return an error code such as `EINVAL`. The query fails with the message.
- The BE may call a UDF many times, with a batch of rows each time, and reuses the module between calls. Do not keep pointers into `args` after the UDF returns.

To build a module of your own, add it next to the examples in `CMakeLists.txt` and link it with the library:

```cmake
add_executable(my_udfs my_udfs.cc)
target_link_libraries(my_udfs PRIVATE starrocks_wasm_udf)
set_target_properties(my_udfs PROPERTIES SUFFIX .wasm)
```
