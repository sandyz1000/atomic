//! Script UDFs (Python and JavaScript source shipped in the plan) evaluated through the sandbox:
//! type mapping per language, typed errors, hostile functions, and the plan encoding.
//!
//! These run in process, where the sandbox needs no code-shipping gate. The gate is tested in
//! `script_udf_gate.rs` and `script_udf_open.rs`, which set the process-global policy.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use atomic_compute::sandbox::SandboxLimits;
use atomic_sql::stages::{AtomicPhysicalCodec, StageSplitter, plan_for_stages};
use atomic_sql::{
    AtomicSqlContext, AtomicSqlError, Language, ScriptScalarUdf, ScriptUdfSpec, SqlErrorKind,
};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::Volatility;

const BOTH: [Language; 2] = [Language::JavaScript, Language::Python];

fn spec(
    name: &str,
    language: Language,
    source: &str,
    args: &[DataType],
    ret: DataType,
) -> ScriptUdfSpec {
    ScriptUdfSpec {
        name: name.to_string(),
        language,
        source: source.to_string(),
        arg_types: args.to_vec(),
        return_type: ret,
        volatility: Volatility::Immutable,
    }
}

fn identity_source(language: Language) -> &'static str {
    match language {
        Language::JavaScript => "x => x",
        Language::Python => "lambda x: x",
    }
}

fn numbers() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4)])),
            Arc::new(Int64Array::from(vec![Some(10), Some(20), Some(30), None])),
        ],
    )
    .expect("batch")
}

fn context() -> AtomicSqlContext {
    let ctx = AtomicSqlContext::new();
    ctx.register_batches("n", vec![numbers()])
        .expect("register");
    ctx
}

async fn column(ctx: &AtomicSqlContext, query: &str) -> ArrayRef {
    let batches = ctx
        .sql_distributed(query)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .batches;
    let schema = batches[0].schema();
    datafusion::arrow::compute::concat_batches(&schema, &batches)
        .expect("concat")
        .column(0)
        .clone()
}

async fn failure(ctx: &AtomicSqlContext, query: &str) -> AtomicSqlError {
    match ctx.sql_distributed(query).await {
        Ok(result) => panic!("{query} unexpectedly returned {} rows", result.num_rows()),
        Err(error) => error,
    }
}

fn int64s(array: &ArrayRef) -> Vec<Option<i64>> {
    let array = array.as_any().downcast_ref::<Int64Array>().expect("int64");
    array.iter().collect()
}

#[tokio::test]
async fn test_js_scalar() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "js_add",
        Language::JavaScript,
        "(a, b) => a === null || b === null ? null : a + b",
        &[DataType::Int64, DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    let out = column(&ctx, "SELECT js_add(a, b) FROM n").await;

    assert_eq!(int64s(&out), vec![Some(11), Some(22), None, None]);
}

#[tokio::test]
async fn test_py_scalar() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "py_add",
        Language::Python,
        "def fn(a, b):\n    return None if a is None or b is None else a + b\n",
        &[DataType::Int64, DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    let out = column(&ctx, "SELECT py_add(a, b) FROM n").await;

    assert_eq!(int64s(&out), vec![Some(11), Some(22), None, None]);
}

#[tokio::test]
async fn test_js_function_form() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "js_fn",
        Language::JavaScript,
        "function (a) { return a * 3; }",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    let out = column(&ctx, "SELECT js_fn(a) FROM n WHERE a IS NOT NULL").await;

    assert_eq!(int64s(&out), vec![Some(3), Some(6), Some(12)]);
}

#[tokio::test]
async fn test_in_aggregate() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "plus_one",
        Language::JavaScript,
        "a => a + 1",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    let out = column(&ctx, "SELECT SUM(plus_one(a)) FROM n WHERE a IS NOT NULL").await;

    assert_eq!(int64s(&out), vec![Some(2 + 3 + 5)]);
}

/// One column per supported Arrow type, with a NULL and edge values in each.
fn typed_columns(language: Language) -> Vec<(DataType, ArrayRef)> {
    let (int_min, int_max) = match language {
        Language::JavaScript => (-9_007_199_254_740_991_i64, 9_007_199_254_740_991_i64),
        Language::Python => (i64::MIN, i64::MAX),
    };
    let unsigned_max = match language {
        Language::JavaScript => 9_007_199_254_740_991_u64,
        Language::Python => u64::MAX,
    };
    vec![
        (
            DataType::Boolean,
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        ),
        (
            DataType::Int8,
            Arc::new(Int8Array::from(vec![Some(i8::MIN), None, Some(i8::MAX)])),
        ),
        (
            DataType::Int16,
            Arc::new(Int16Array::from(vec![Some(i16::MIN), None, Some(i16::MAX)])),
        ),
        (
            DataType::Int32,
            Arc::new(Int32Array::from(vec![Some(i32::MIN), None, Some(i32::MAX)])),
        ),
        (
            DataType::Int64,
            Arc::new(Int64Array::from(vec![Some(int_min), None, Some(int_max)])),
        ),
        (
            DataType::UInt8,
            Arc::new(UInt8Array::from(vec![Some(0), None, Some(u8::MAX)])),
        ),
        (
            DataType::UInt16,
            Arc::new(UInt16Array::from(vec![Some(0), None, Some(u16::MAX)])),
        ),
        (
            DataType::UInt32,
            Arc::new(UInt32Array::from(vec![Some(0), None, Some(u32::MAX)])),
        ),
        (
            DataType::UInt64,
            Arc::new(UInt64Array::from(vec![Some(0), None, Some(unsigned_max)])),
        ),
        (
            DataType::Float32,
            Arc::new(Float32Array::from(vec![Some(1.5), None, Some(-0.1)])),
        ),
        (
            DataType::Float64,
            Arc::new(Float64Array::from(vec![Some(0.1), None, Some(1e300)])),
        ),
        (
            DataType::Utf8,
            Arc::new(StringArray::from(vec![
                Some("h\u{e9}llo \"q\" \n\u{1F600}"),
                None,
                Some(""),
            ])),
        ),
        (
            DataType::LargeUtf8,
            Arc::new(LargeStringArray::from(vec![Some("a"), None, Some("\\")])),
        ),
        (
            DataType::Binary,
            Arc::new(BinaryArray::from(vec![
                Some(b"\x00\xff".as_slice()),
                None,
                Some(b"".as_slice()),
            ])),
        ),
        (
            DataType::LargeBinary,
            Arc::new(LargeBinaryArray::from(vec![
                Some(b"\x01".as_slice()),
                None,
                Some(b"abc".as_slice()),
            ])),
        ),
        (
            DataType::Date32,
            Arc::new(Date32Array::from(vec![Some(19_723), None, Some(-1)])),
        ),
        (
            DataType::Timestamp(TimeUnit::Second, None),
            Arc::new(TimestampSecondArray::from(vec![
                Some(1_704_067_200),
                None,
                Some(0),
            ])),
        ),
        (
            DataType::Timestamp(TimeUnit::Millisecond, None),
            Arc::new(TimestampMillisecondArray::from(vec![
                Some(1_704_067_200_123),
                None,
                Some(0),
            ])),
        ),
        (
            DataType::Timestamp(TimeUnit::Microsecond, None),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(1_704_067_200_123_456),
                None,
                Some(0),
            ])),
        ),
        (
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            Arc::new(
                TimestampNanosecondArray::from(vec![
                    Some(1_704_067_200_123_456_789),
                    None,
                    Some(0),
                ])
                .with_timezone("UTC"),
            ),
        ),
        (
            DataType::Decimal128(10, 2),
            Arc::new(
                Decimal128Array::from(vec![Some(1230), None, Some(-5)])
                    .with_precision_and_scale(10, 2)
                    .expect("decimal"),
            ),
        ),
    ]
}

#[tokio::test]
async fn test_type_roundtrip() {
    for language in BOTH {
        let columns = typed_columns(language);
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(i, (ty, _))| Field::new(format!("c{i}"), ty.clone(), true))
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns.iter().map(|(_, a)| Arc::clone(a)).collect(),
        )
        .expect("batch");
        let ctx = AtomicSqlContext::new();
        ctx.register_batches("t", vec![batch]).expect("register");

        for (i, (data_type, expected)) in columns.iter().enumerate() {
            ctx.register_script_udf(spec(
                &format!("id{i}"),
                language,
                identity_source(language),
                std::slice::from_ref(data_type),
                data_type.clone(),
            ))
            .unwrap_or_else(|e| panic!("{language:?} {data_type}: {e}"));

            let out = column(&ctx, &format!("SELECT id{i}(c{i}) FROM t")).await;

            assert_eq!(out.data_type(), data_type, "{language:?}");
            assert_eq!(
                out.to_data(),
                expected.to_data(),
                "{language:?} identity over {data_type}"
            );
        }
    }
}

#[tokio::test]
async fn test_int_for_float() {
    for language in BOTH {
        let ctx = context();
        let source = match language {
            Language::JavaScript => "a => a / 2",
            Language::Python => "lambda a: a / 2",
        };
        ctx.register_script_udf(spec(
            "half",
            language,
            source,
            &[DataType::Int64],
            DataType::Int64,
        ))
        .expect("register");

        let error = failure(&ctx, "SELECT half(a) FROM n WHERE a = 1").await;

        match error {
            AtomicSqlError::ScriptUdf { kind, message, .. } => {
                assert_eq!(kind, "bad_value", "{language:?}");
                assert!(message.contains("row 0"), "{message}");
            }
            other => panic!("{language:?}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn test_wrong_return_row() {
    for language in BOTH {
        let ctx = context();
        let source = match language {
            Language::JavaScript => "a => a === 2 ? 'two' : a",
            Language::Python => "lambda a: 'two' if a == 2 else a",
        };
        ctx.register_script_udf(spec(
            "mixed",
            language,
            source,
            &[DataType::Int64],
            DataType::Int64,
        ))
        .expect("register");

        let error = failure(&ctx, "SELECT mixed(a) FROM n WHERE a IS NOT NULL").await;

        assert_eq!(error.kind(), SqlErrorKind::ScriptUdf, "{language:?}");
        let message = error.to_string();
        assert!(message.contains("row 1"), "{message}");
        assert!(
            !message.contains("two"),
            "message quotes a value: {message}"
        );
    }
}

#[tokio::test]
async fn test_unsafe_js_integer() {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("big", DataType::Int64, true)])),
        vec![Arc::new(Int64Array::from(vec![Some(1), Some(i64::MAX)]))],
    )
    .expect("batch");
    let ctx = AtomicSqlContext::new();
    ctx.register_batches("b", vec![batch]).expect("register");
    ctx.register_script_udf(spec(
        "js_id",
        Language::JavaScript,
        "x => x",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");
    ctx.register_script_udf(spec(
        "py_id",
        Language::Python,
        "lambda x: x",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    let js = failure(&ctx, "SELECT js_id(big) FROM b").await;
    let py = column(&ctx, "SELECT py_id(big) FROM b").await;

    assert!(js.to_string().contains("row 1"), "{js}");
    assert_eq!(int64s(&py), vec![Some(1), Some(i64::MAX)]);
}

#[tokio::test]
async fn test_js_big_result() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "huge",
        Language::JavaScript,
        "a => 2 ** 60",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    let error = failure(&ctx, "SELECT huge(a) FROM n").await;

    assert_eq!(error.kind(), SqlErrorKind::ScriptUdf);
}

#[tokio::test]
async fn test_float_nonfinite() {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, true)])),
        vec![Arc::new(Float64Array::from(vec![
            Some(1.0),
            Some(f64::NAN),
        ]))],
    )
    .expect("batch");
    let ctx = AtomicSqlContext::new();
    ctx.register_batches("f", vec![batch]).expect("register");
    ctx.register_script_udf(spec(
        "same",
        Language::Python,
        "lambda x: x",
        &[DataType::Float64],
        DataType::Float64,
    ))
    .expect("register");

    let error = failure(&ctx, "SELECT same(f) FROM f").await;

    assert!(error.to_string().contains("row 1"), "{error}");
}

#[test]
fn test_nested_rejected() {
    let list = DataType::List(Arc::new(Field::new("i", DataType::Int64, true)));
    let declared = spec(
        "nested",
        Language::JavaScript,
        "x => x",
        std::slice::from_ref(&list),
        DataType::Int64,
    );

    let error = ctx_registration(declared).expect_err("nested type");

    assert!(error.contains("unsupported_type"), "{error}");
}

fn ctx_registration(spec: ScriptUdfSpec) -> Result<(), String> {
    AtomicSqlContext::new()
        .register_script_udf(spec)
        .map_err(|e| e.to_string())
}

#[test]
fn test_bad_declaration() {
    let ok = |name: &str, args: &[DataType]| {
        spec(name, Language::JavaScript, "x => x", args, DataType::Int64)
    };

    assert!(ctx_registration(ok("Upper", &[DataType::Int64])).is_err());
    assert!(ctx_registration(ok("two words", &[DataType::Int64])).is_err());
    assert!(ctx_registration(ok("no_args", &[])).is_err());
    assert!(
        ctx_registration(spec(
            "empty",
            Language::Python,
            " ",
            &[DataType::Int64],
            DataType::Int64
        ))
        .is_err()
    );
    assert!(ctx_registration(ok("fine", &[DataType::Int64])).is_ok());
}

#[test]
fn test_source_syntax() {
    for (language, source) in [
        (Language::JavaScript, "x => ("),
        (Language::Python, "lambda x: ("),
    ] {
        let error = ctx_registration(spec(
            "bad",
            language,
            source,
            &[DataType::Int64],
            DataType::Int64,
        ))
        .expect_err("syntax error");

        assert!(error.contains("syntax"), "{language:?}: {error}");
    }
}

#[test]
fn test_source_too_large() {
    let source = format!("x => {}", "1 + ".repeat(20_000) + "1");

    let error = ctx_registration(spec(
        "large",
        Language::JavaScript,
        &source,
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect_err("too large");

    assert!(error.contains("source_too_large"), "{error}");
}

#[test]
fn test_compiled_name_taken() {
    // `double_it` is registered at compile time by the other UDF tests only when they are
    // linked; use a name the registry always owns instead.
    let name = atomic_sql::udf_registry::registered_udf_names()
        .first()
        .copied();
    if let Some(name) = name {
        let error = ctx_registration(spec(
            name,
            Language::JavaScript,
            "x => x",
            &[DataType::Int64],
            DataType::Int64,
        ))
        .expect_err("name taken");
        assert!(error.contains("registered at compile time"), "{error}");
    }
}

/// Hostile functions: each fails with a typed error inside the limits, and the context keeps
/// serving afterwards.
#[tokio::test]
async fn test_hostile_limits() {
    let limits = SandboxLimits {
        timeout: Duration::from_millis(1500),
        heap_bytes: 64 * 1024 * 1024,
        ..SandboxLimits::default()
    };
    let hostile: [(Language, &str, &str, &str); 6] = [
        (
            Language::JavaScript,
            "x => { while (true) {} }",
            "loop_js",
            "timeout",
        ),
        (
            Language::JavaScript,
            "x => { const a = []; for (;;) a.push(new Array(1000000).fill(1)); }",
            "bomb_js",
            "memory_limit",
        ),
        (
            Language::JavaScript,
            "x => { const f = n => f(n + 1) + 1; return f(0); }",
            "deep_js",
            "runtime",
        ),
        (
            Language::Python,
            "def fn(x):\n    while True:\n        pass\n",
            "loop_py",
            "timeout",
        ),
        (
            Language::Python,
            "lambda x: 'a' * (10 ** 11)",
            "bomb_py",
            "memory_limit",
        ),
        (
            Language::Python,
            "def fn(x):\n    return fn(x + 1) + 1\n",
            "deep_py",
            "runtime",
        ),
    ];
    let ctx = context();
    ctx.register_script_udf(spec(
        "sane",
        Language::JavaScript,
        "a => a",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");

    for (language, source, name, kind) in hostile {
        let udf = ScriptScalarUdf::new(
            spec(name, language, source, &[DataType::Int64], DataType::Int64),
            limits.clone(),
        )
        .expect("udf");
        ctx.inner().register_udf(udf.into_udf());

        let started = Instant::now();
        let error = failure(&ctx, &format!("SELECT {name}(a) FROM n")).await;

        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{name} took {:?}",
            started.elapsed()
        );
        match error {
            AtomicSqlError::ScriptUdf {
                kind: got, message, ..
            } => {
                assert_eq!(got, kind, "{name}: {message}");
            }
            other => panic!("{name}: {other:?}"),
        }
        let out = column(&ctx, "SELECT sane(a) FROM n").await;
        assert_eq!(
            int64s(&out)[0],
            Some(1),
            "context stopped serving after {name}"
        );
    }
}

/// Source an injected instruction might supply to reach the host: it fails inside the sandbox
/// with a typed error, and the next query works.
#[tokio::test]
async fn test_escape_attempts() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "sane",
        Language::Python,
        "lambda a: a",
        &[DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");
    let attempts: [(Language, &str, &str); 8] = [
        (Language::JavaScript, "a => process.env.HOME", "runtime"),
        (
            Language::JavaScript,
            "a => require('fs').readFileSync('/etc/passwd', 'utf8')",
            "runtime",
        ),
        (
            Language::JavaScript,
            "a => fetch('http://127.0.0.1:9/')",
            "runtime",
        ),
        (
            Language::JavaScript,
            "a => Deno.readTextFileSync('/etc/passwd')",
            "runtime",
        ),
        (
            Language::JavaScript,
            "a => (0, Function)('return process')()",
            "runtime",
        ),
        (
            Language::Python,
            "import os\nfn = lambda a: os.listdir('/')",
            "rejected",
        ),
        (
            Language::Python,
            "lambda a: open('/etc/passwd').read()",
            "rejected",
        ),
        (
            Language::Python,
            "lambda a: __import__('subprocess')",
            "rejected",
        ),
    ];

    for (index, (language, source, kind)) in attempts.into_iter().enumerate() {
        let name = format!("evil{index}");
        let outcome = match ctx.register_script_udf(spec(
            &name,
            language,
            source,
            &[DataType::Int64],
            DataType::Int64,
        )) {
            Err(error) => error,
            Ok(()) => failure(&ctx, &format!("SELECT {name}(a) FROM n")).await,
        };

        match outcome {
            AtomicSqlError::ScriptUdf {
                kind: got, message, ..
            } => {
                assert_eq!(got, kind, "{source}: {message}");
            }
            other => panic!("{source}: {other:?}"),
        }
    }
    let out = column(&ctx, "SELECT sane(a) FROM n").await;
    assert_eq!(int64s(&out)[0], Some(1));
}

#[tokio::test]
async fn test_codec_roundtrip() {
    let ctx = context();
    ctx.register_script_udf(spec(
        "js_add",
        Language::JavaScript,
        "(a, b) => a + b",
        &[DataType::Int64, DataType::Int64],
        DataType::Int64,
    ))
    .expect("register");
    let plan = plan_for_stages(ctx.inner(), "SELECT js_add(a, b) FROM n")
        .await
        .expect("plan");
    let stage = &StageSplitter::split(plan).expect("split").stages[0];
    let codec = AtomicPhysicalCodec::default();

    let bytes = codec.encode_plan(Arc::clone(&stage.plan)).expect("encode");
    // A bare session knows no `js_add`; the plan itself carries the spec.
    let decoded = codec
        .decode_plan(
            &bytes,
            &datafusion::execution::context::SessionContext::new().task_ctx(),
        )
        .expect("decode");

    assert!(
        bytes.windows(15).any(|w| w == b"(a, b) => a + b"),
        "the source travels in the plan"
    );
    assert!(
        datafusion::physical_plan::displayable(decoded.as_ref())
            .indent(false)
            .to_string()
            .contains("js_add")
    );
}

/// 100k rows through a script UDF, in session batches of the default size (8192 rows), in both
/// languages. Run with `--nocapture` to see the timings.
#[tokio::test]
async fn test_throughput() {
    let rows = 100_000_i64;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>()))],
    )
    .expect("batch");
    let ctx = AtomicSqlContext::new();
    ctx.register_batches("big", vec![batch]).expect("register");
    for (language, source) in [
        (Language::JavaScript, "v => v * 3 + 1"),
        (Language::Python, "lambda v: v * 3 + 1"),
    ] {
        let name = format!("triple_{}", language.as_str());
        ctx.register_script_udf(spec(
            &name,
            language,
            source,
            &[DataType::Int64],
            DataType::Int64,
        ))
        .expect("register");

        let started = Instant::now();
        let out = column(&ctx, &format!("SELECT {name}(v) FROM big")).await;
        let elapsed = started.elapsed();

        println!("script UDF throughput: {rows} rows through {language:?} in {elapsed:?}");
        assert_eq!(int64s(&out)[99_999], Some(99_999 * 3 + 1));
        assert!(
            elapsed < Duration::from_secs(60),
            "{language:?}: {elapsed:?}"
        );
    }
}

/// The session's batch size is the knob: one sandbox call evaluates one batch, so smaller
/// batches mean more calls (each a fresh V8 isolate) and larger batches mean fewer, bigger ones.
#[tokio::test]
async fn test_batch_knob() {
    let rows = 100_000_i64;
    let mut timings = Vec::new();
    for batch_size in [1_024_usize, 8_192, 65_536] {
        let ctx = AtomicSqlContext::with_config(atomic_sql::conf::AtomicSqlConfig {
            default_parallelism: 1,
            batch_size,
            enable_parquet_pruning: true,
        });
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>()))],
        )
        .expect("batch");
        ctx.register_batches("big", vec![batch]).expect("register");
        ctx.register_script_udf(spec(
            "inc",
            Language::JavaScript,
            "v => v + 1",
            &[DataType::Int64],
            DataType::Int64,
        ))
        .expect("register");

        let started = Instant::now();
        let out = column(&ctx, "SELECT inc(v) FROM big").await;
        timings.push((batch_size, started.elapsed()));

        assert_eq!(int64s(&out)[99_999], Some(100_000));
    }
    println!("script UDF batch size, 100k rows through JavaScript: {timings:?}");
}
