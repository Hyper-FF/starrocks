---
displayed_sidebar: docs
sidebar_position: 0.92
description: "BE 内のサンドボックスで実行される WebAssembly モジュールからスカラー UDF を作成します。"
products: [oss, enterprise, cloud, anywhere]
---

import Experimental from '../../_assets/commonMarkdown/_experimental.mdx'

# WebAssembly UDF

<Experimental />

このトピックでは、スカラーのユーザー定義関数（UDF）を WebAssembly（Wasm）モジュールとして開発する方法について説明します。

Wasm UDF は、Rust、C、C++、Go、Zig など、WebAssembly にコンパイルできる任意の言語から生成した `.wasm` ファイルです。BE は自身のプロセス内の WebAssembly サンドボックスでこれを実行します。UDF は自身のメモリにのみアクセスでき、BE のファイル、ネットワーク、環境にはアクセスできません。不具合のある UDF は、それを呼び出したクエリを失敗させるだけで、BE には影響しません。

行はバッチ単位で [Arrow IPC ストリーミング形式](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format) で UDF に渡されるため、UDF は使用する言語の Arrow ライブラリで引数を読み取り、結果を構築できます。

現在、StarRocks はスカラー Wasm UDF のみをサポートしています。

## 前提条件

- FE 設定ファイル **fe/conf/fe.conf** で `enable_udf` を `true` に設定して UDF を有効にし、設定を反映するために FE ノードを再起動します。詳細は [FE configuration - enable_udf](../../administration/configuration/FE_parameters/FE_parameters.md#enable_udf) を参照してください。
- BE は WebAssembly UDF サポート付き（ビルドオプション `WITH_WASM_UDF=ON`）でビルドされている必要があります。このオプションなしでビルドされた BE では、Wasm UDF を呼び出すクエリは失敗します。
- FE と BE がダウンロードできるように、`.wasm` ファイルを HTTP で提供します。

## Wasm UDF の開発

Wasm UDF は、以下をエクスポートする WebAssembly コアモジュール（例えば `wasm32-wasip1` 向けにビルドしたもの）です。

| **エクスポート**                   | **説明**                                                     |
| ---------------------------------- | ------------------------------------------------------------ |
| `memory`                           | モジュールの線形メモリ。                                     |
| `sr_alloc(len: i32) -> i32`        | `memory` 内に `len` バイトのバッファを割り当て、そのアドレスを返します。BE は各呼び出しの入力をここに書き込みます。 |
| `sr_free(ptr: i32, len: i32)`      | `sr_alloc` または UDF 関数が返したバッファを解放します。     |
| `<symbol>(ptr: i32, len: i32) -> i32` | UDF 関数。`ptr` の入力は、関数の引数を列とする 1 つのレコードバッチを含む Arrow IPC ストリームです。関数は 3 つのリトルエンディアン符号なし 32 ビット整数 `status`、`out_ptr`、`out_len` のアドレスを返します。`status` が `0` の場合、`out_ptr` の出力は、結果の 1 列のみを持ち入力と同じ行数のレコードバッチを 1 つ含む Arrow IPC ストリームです。それ以外の場合、出力は UTF-8 のエラーメッセージで、クエリはそのメッセージで失敗します。 |

各呼び出しの後、BE は出力をコピーし、`sr_free` を呼び出して入力と出力の両方のバッファを解放します。

モジュールが `_initialize` をエクスポートしている場合、BE は WASI の要件に従い、他の関数より先に一度だけそれを呼び出します。

モジュールは、使用する言語の標準ライブラリでビルドできるように、WASI preview 1 の関数（`wasi_snapshot_preview1`）をインポートできます。BE は WASI のリソースを一切付与しません。事前オープンされたディレクトリ、環境変数、引数はなく、stdout と stderr への出力は破棄されます。それ以外をインポートするモジュールは使用できません。

### 例: Rust UDF

次の Rust ライブラリは、[arrow-rs](https://github.com/apache/arrow-rs) クレートを使用して `add_one(BIGINT) -> BIGINT` を実装します。関数 `add_one` が UDF のロジックで、残りは上記の呼び出し規約であり、すべての UDF で共通です。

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

ビルド:

```bash
rustup target add wasm32-wasip1
cargo build --release --target wasm32-wasip1
# The module is target/wasm32-wasip1/release/add_one.wasm
```

## Wasm UDF の作成と使用

構文:

```SQL
CREATE [GLOBAL] FUNCTION function_name(arg_type [, ...])
RETURNS return_type
PROPERTIES ("key" = "value" [, ...])
```

プロパティは以下の通りです。

| **プロパティ** | **必須** | **説明**                                                 |
| -------------- | -------- | -------------------------------------------------------- |
| type           | はい     | UDF のタイプ。`Wasm` を設定します。                      |
| symbol         | はい     | モジュールがエクスポートする UDF 関数の名前。            |
| file           | はい     | `.wasm` ファイルをダウンロードできる HTTP URL。ファイル名の拡張子は `.wasm` である必要があります。 |
| input          | いいえ   | 入力のタイプ。`arrow` のみサポートされ、これがデフォルトです。 |

例:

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

FE はモジュールを実行しないため、上記の関数をエクスポートしていないモジュールは、クエリが関数を呼び出したときに初めて報告されます。

## Arrow データ型

入力バッチの列と結果列は、[Python UDF](./Python_UDF.md) のベクトル化入力と同じ Arrow 型を使用します。例えば、`BIGINT` は Arrow `Int64`、`VARCHAR` は Arrow `Utf8` として渡されます。結果列は、関数の戻り値の型に対応する Arrow 型である必要があります。

Arrow `Utf8` は UTF-8 テキストを格納し、ほとんどの Arrow ライブラリはバッチの読み取り時にこれを検査します。そのため、有効な UTF-8 ではない `VARCHAR` 値は、UDF 内の Arrow ライブラリのエラーで呼び出しを失敗させることがあります。

## コンパイルとキャッシュ

クエリがモジュールを呼び出す前に、BE はモジュールをマシンコードにコンパイルします。数百 KB のモジュールは 1 秒未満、10 MB を超えるモジュールは数秒かかります。コンパイルはバックグラウンドで実行されます。まだコンパイルされていないモジュールを呼び出すクエリは、コンパイルの完了を待ってから実行を開始します。待機時間はクエリプロファイルの `PreconditionBlockTime` に計上され、情報文字列 `WasmUdfModule(<symbol>)` は、モジュールがコンパイルされたか、ディスクキャッシュから読み込まれたか、すでに読み込まれていたかを示します。

BE は各モジュールを一度だけコンパイルします。

- BE はコンパイル済みのモジュールを後続のクエリのためにメモリに保持します。上限は `wasm_udf_module_cache_mb`（デフォルト: `1024`）です。
- BE はコンパイル済みのモジュールを `user_function_dir` のディレクトリに保持します。上限は `wasm_udf_disk_cache_mb`（デフォルト: `4096`）で、BE の再起動後に再コンパイルする必要はありません。
- 同じ `.wasm` ファイルから作成された関数は、1 つのコンパイル済みモジュールを共有します。
- 同時にコンパイルされるモジュールは `wasm_udf_compile_thread_num`（デフォルト: `2`）個までです。

モジュールのコンパイルに失敗すると、それを呼び出すクエリは理由とともに失敗します。BE は 1 分間そのモジュールを再コンパイルしません。

## 制限

以下の BE 設定項目で Wasm UDF を制限します。BE を再起動せずに変更できます。

- `wasm_udf_max_memory_mb`（デフォルト: `1024`）: Wasm UDF の 1 つのインスタンスが使用できる最大メモリ。UDF がこれ以上のメモリを必要とすると、クエリは失敗します。
- `wasm_udf_call_timeout_ms`（デフォルト: `300000`）: 1 回の呼び出し（1 バッチの行）の最大実行時間。これを超えた呼び出しは中止され、クエリは失敗します。`0` は制限なしを意味します。クエリがキャンセル（`KILL QUERY` など）またはタイムアウトした場合も、実行中の呼び出しは約 50 ミリ秒以内に中止されます。

1 回の呼び出しに渡される引数は最大 64 MB です。長い文字列を含むバッチなど、これより大きいバッチは複数の呼び出しに分割されます。

Wasm UDF を評価する各パイプラインドライバーは、呼び出しを並列に実行できるよう、それぞれ専用のモジュールインスタンスを使用します。これらのインスタンスのメモリは所属するクエリのメモリに計上されるため、`query_mem_limit` やリソースグループによっても制限されます。その合計はメトリクス `wasm_udf_instance_memory_bytes` で確認できます。読み込まれたモジュールのコンパイル済みコードは、BE のメモリトラッカー `wasm_udf` で報告されます。
