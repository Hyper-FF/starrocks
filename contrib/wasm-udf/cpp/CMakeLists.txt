# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Builds StarRocks WebAssembly UDFs in C++ with wasi-sdk:
#   cmake -B build -DCMAKE_TOOLCHAIN_FILE=$WASI_SDK/share/cmake/wasi-sdk-p1.cmake -DCMAKE_BUILD_TYPE=Release
#   cmake --build build

cmake_minimum_required(VERSION 3.28)
project(starrocks_wasm_udf LANGUAGES C CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "WASI")
    message(FATAL_ERROR "Build with wasi-sdk: -DCMAKE_TOOLCHAIN_FILE=$WASI_SDK/share/cmake/wasi-sdk-p1.cmake")
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include(FetchContent)
set(NANOARROW_IPC ON CACHE BOOL "" FORCE)
FetchContent_Declare(
    nanoarrow
    URL https://github.com/apache/arrow-nanoarrow/releases/download/apache-arrow-nanoarrow-0.10.0/apache-arrow-nanoarrow-0.10.0.tar.gz
    URL_HASH SHA512=f6a9cfa71958191e61de7ec845bffb75cbee235e03c07b953806dbaf36316e82bf05bb00a8e925f62ede92474d856a8c0cd33d1a2a32f25ad87d8a2d1240a40d
    DOWNLOAD_EXTRACT_TIMESTAMP ON
    EXCLUDE_FROM_ALL)
FetchContent_MakeAvailable(nanoarrow)

# The module's interface with the BE. Link it into a UDF module and export functions with STARROCKS_WASM_UDF.
add_library(starrocks_wasm_udf STATIC src/starrocks_wasm_udf.cc)
target_include_directories(starrocks_wasm_udf PUBLIC include)
target_link_libraries(starrocks_wasm_udf PUBLIC nanoarrow::nanoarrow nanoarrow::nanoarrow_ipc)
target_compile_options(starrocks_wasm_udf PUBLIC -fno-exceptions)
# A UDF module is a library: the BE calls its functions, it has no main.
target_link_options(starrocks_wasm_udf INTERFACE -mexec-model=reactor)

add_executable(udfs examples/udfs.cc)
target_link_libraries(udfs PRIVATE starrocks_wasm_udf)
set_target_properties(udfs PROPERTIES SUFFIX .wasm)
