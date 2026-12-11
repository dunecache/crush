//! JavaScript sandbox behind the execute tool (rquickjs engine core).
//!
//! A fresh engine is built per call on the calling thread. The program has
//! access to the `console` and `tools` globals only in this core; the tool
//! catalog bridge and `fetch` are layered on by later tasks through the
//! install functions below.
//!
//! Semantics mirror Go `internal/codemode`: the program is compiled first
//! as a concise async expression, falling back to a block body; the
//! returned promise is drained to settlement with the JS job queue; console
//! lines and the formatted result are joined and truncated.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rquickjs::context::{EvalOptions, intrinsic};
use rquickjs::function::{Func, Rest};
use rquickjs::promise::MaybePromise;
use rquickjs::{
    Array, CatchResultExt, CaughtError, Context, Object, Persistent, Runtime, Type, Value,
};
use serde::{Deserialize, Serialize};

/// Default whole-execution timeout (Go `DefaultTimeout`).
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default cap on returned output bytes (Go `DefaultMaxOutput`).
pub const DEFAULT_MAX_OUTPUT: usize = 100_000;
/// Default cap on one fetch response body (Go `DefaultMaxResponseBytes`).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 1 << 20;

const TRUNCATED_OUTPUT_MARKER: &str = "\n\n[output truncated]";
/// Per-runtime heap cap (see design: generous bound, errors not aborts).
const MEMORY_LIMIT: usize = 64 << 20;
/// Recursion bound for JSON conversion of cyclic values.
const MAX_JSON_DEPTH: usize = 100;
/// Max values visited by one formatting call (ancestor sets + node budget
/// together bound cyclic and branching-expansion work in both formatters).
const MAX_FORMAT_NODES: usize = 10_000;
const CIRCULAR_PLACEHOLDER: &str = "[Circular]";

/// Unhandled-rejection entries: (identity key, rendered reason, strong
/// JS reference keeping the promise object alive). Thread-local by
/// design: `Persistent` wraps a raw runtime pointer (!Send/!Sync), and
/// the tracker, the program run, and cleanup all execute synchronously
/// on the calling thread, so `Rc<RefCell<_>>` replaces `Arc<Mutex<_>>`.
type UnhandledRejections = RefCell<Vec<(String, String, Persistent<Value<'static>>)>>;

/// Options configuring one execution. Zero values select the defaults,
/// mirroring Go `Options.withDefaults`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecuteOptions {
    /// Bounds a whole execution, including any host calls.
    pub timeout: Duration,
    /// Bounds the text returned to the caller.
    pub max_output: usize,
    /// Bounds one fetch response body. Reserved for the fetch bridge.
    pub max_response_bytes: usize,
}

impl Default for ExecuteOptions {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
            max_output: DEFAULT_MAX_OUTPUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }
}

impl ExecuteOptions {
    fn effective(&self) -> Self {
        let mut opts = *self;
        if opts.timeout.is_zero() {
            opts.timeout = DEFAULT_TIMEOUT;
        }
        if opts.max_output == 0 {
            opts.max_output = DEFAULT_MAX_OUTPUT;
        }
        if opts.max_response_bytes == 0 {
            opts.max_response_bytes = DEFAULT_MAX_RESPONSE_BYTES;
        }
        opts
    }
}

/// One tool invocation made by a program, recorded for the caller.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallRecord {
    pub name: String,
    pub args: serde_json::Value,
    pub is_error: bool,
}

/// Outcome of running a program.
#[derive(Debug, Clone, PartialEq)]
pub struct Execution {
    /// Console text followed by the program's formatted return value.
    pub output: String,
    /// Tool calls made by the program, in order. Populated by the catalog
    /// bridge (later task); empty in the engine core.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Files touched by tool calls, de-duplicated. Populated by the catalog
    /// bridge (later task); empty in the engine core.
    pub files: Vec<String>,
    /// Merged tool metadata. Populated by the catalog bridge (later task).
    pub metadata: serde_json::Value,
}

/// Error text when the interrupt flag or the deadline stopped execution.
fn stopped_error(interrupt: &AtomicBool, deadline: Instant) -> Option<String> {
    if interrupt.load(Ordering::SeqCst) {
        Some("codemode: execution stopped: interrupted".to_string())
    } else if Instant::now() >= deadline {
        Some("codemode: execution stopped: deadline exceeded".to_string())
    } else {
        None
    }
}

/// Compile and run `code` as an async IIFE and return its output.
///
/// This is a synchronous API intended to run on a dedicated thread (the
/// caller spawns it): the engine is built, used, and dropped on the calling
/// thread. `interrupt` aborts execution at the next engine checkpoint when
/// set (deadline expiry is enforced through `opts.timeout` as well).
pub fn execute(
    code: &str,
    opts: &ExecuteOptions,
    interrupt: Arc<AtomicBool>,
) -> Result<Execution, String> {
    let opts = opts.effective();
    let deadline = Instant::now() + opts.timeout;

    let runtime = Runtime::new().map_err(|e| format!("codemode: {e}"))?;
    runtime.set_memory_limit(MEMORY_LIMIT);

    let flag = Arc::clone(&interrupt);
    runtime.set_interrupt_handler(Some(Box::new(move || {
        flag.load(Ordering::SeqCst) || Instant::now() >= deadline
    })));

    // Mirror Go's promise-rejection tracker, identity-aware: QuickJS
    // reports is_handled=false when a promise rejects and true when a
    // handler is attached later (e.g. `await` inside try/catch). Track
    // (promise, rendered reason) order-preservingly: insert on false,
    // remove on true. Whatever remains after settlement is genuinely
    // unhandled (floating rejections must surface as errors, never
    // vanish or panic on drop).
    //
    // Identity key: rquickjs Debug for object values prints
    // `Promise(0x<jsobject ptr>)`, stable for a given promise object.
    // Each entry also holds a Persistent strong reference to the promise:
    // a discarded floating promise would otherwise be freed and its slot
    // reused by a later promise, whose handled=true event would then
    // wrongly clear the stale floating entry. Holding the object alive
    // prevents slot reuse. Entries are cleared in execute() inside a
    // final context.with so the strong refs drop while the runtime lives.
    let unhandled_rejections: Rc<UnhandledRejections> = Rc::new(RefCell::new(Vec::new()));
    {
        let recorded = Rc::clone(&unhandled_rejections);
        runtime.set_host_promise_rejection_tracker(Some(Box::new(
            move |ctx, promise, reason, is_handled| {
                let key = format!("{promise:?}");
                if is_handled {
                    if let Ok(mut list) = recorded.try_borrow_mut() {
                        list.retain(|(k, _, _)| *k != key);
                    }
                } else {
                    // Render the reason before borrowing the list:
                    // rendering may run JS getters, which could fire
                    // this tracker reentrantly.
                    let reason_text = value_text(&reason);
                    if let Ok(mut list) = recorded.try_borrow_mut()
                        && !list.iter().any(|(k, _, _)| *k == key)
                    {
                        let held = Persistent::save(&ctx, promise.clone());
                        list.push((key, reason_text, held));
                    }
                }
            },
        )));
    }

    let context = Context::builder()
        .with::<intrinsic::Promise>()
        .with::<intrinsic::Json>()
        .with::<intrinsic::RegExp>()
        .with::<intrinsic::RegExpCompiler>()
        .with::<intrinsic::Date>()
        .with::<intrinsic::MapSet>()
        .with::<intrinsic::TypedArrays>()
        .with::<intrinsic::Proxy>()
        .with::<intrinsic::WeakRef>()
        .with::<intrinsic::Eval>()
        .build(&runtime)
        .map_err(|e| format!("codemode: {e}"))?;

    // Any engine panic (should not happen) becomes an error, never an abort.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        context.with(|ctx| run_program(&ctx, code, &interrupt, deadline, &unhandled_rejections))
    }));
    // Release held promise references while runtime/context are alive.
    context.with(|_ctx| {
        unhandled_rejections.borrow_mut().clear();
    });
    let output = match outcome {
        Ok(Ok(output)) => output,
        Ok(Err(err)) => return Err(err),
        Err(payload) => {
            let detail = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "internal error".to_string());
            return Err(format!("codemode: execution interrupted: {detail}"));
        }
    };

    Ok(Execution {
        output: truncate_output(&output, opts.max_output),
        tool_calls: Vec::new(),
        files: Vec::new(),
        metadata: serde_json::Value::Null,
    })
}

/// Run the program inside the context and return the joined, truncated
/// output (Go `Execute` body after runtime setup).
fn run_program(
    ctx: &rquickjs::Ctx<'_>,
    code: &str,
    interrupt: &AtomicBool,
    deadline: Instant,
    unhandled_rejections: &UnhandledRejections,
) -> Result<String, String> {
    let opts_output_lines: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    install_console(ctx, &opts_output_lines).map_err(|e| format!("codemode: {e}"))?;
    install_tools(ctx).map_err(|e| format!("codemode: {e}"))?;

    let promise = eval_program(ctx, code, interrupt, deadline)?;

    let result_out = match promise.finish::<Value>().catch(ctx) {
        Ok(value) => {
            let reason = unhandled_rejections
                .borrow()
                .first()
                .map(|(_, reason, _)| reason.clone());
            if let Some(reason) = reason {
                return Err(format!("codemode: unhandled rejection: {reason}"));
            }
            format_result(&value)
        }
        Err(CaughtError::Error(rquickjs::Error::WouldBlock)) => {
            // Job queue drained with the promise still pending: no host
            // event can settle it (no timers, synchronous bridges only).
            if let Some(err) = stopped_error(interrupt, deadline) {
                return Err(err);
            }
            return Err("codemode: program did not settle".to_string());
        }
        Err(caught) => {
            if let Some(err) = stopped_error(interrupt, deadline) {
                return Err(err);
            }
            return Err(match caught {
                CaughtError::Error(e) => format!("codemode: {e}"),
                CaughtError::Exception(ex) => {
                    format!(
                        "codemode: unhandled rejection: {}",
                        value_text(ex.as_object())
                    )
                }
                CaughtError::Value(v) => {
                    format!("codemode: unhandled rejection: {}", value_text(&v))
                }
            });
        }
    };

    let console_out = opts_output_lines.borrow().join("\n");
    // Untruncated joined text; execute() applies the MaxOutput cap.
    Ok(join_output(&console_out, &result_out))
}

/// Compile concise-then-block and evaluate, returning the IIFE promise.
///
/// Compile errors fall back from the concise form to the block form; a
/// block compile error is reported with the Go `codemode: compile:` text.
/// Syntax errors are the only eval failures that trigger fallback: the
/// async IIFE turns runtime throws into promise rejections.
fn eval_program<'js>(
    ctx: &rquickjs::Ctx<'js>,
    code: &str,
    interrupt: &AtomicBool,
    deadline: Instant,
) -> Result<MaybePromise<'js>, String> {
    let expr = code.trim();
    let expr = expr.strip_suffix(';').unwrap_or(expr).trim();
    let concise = format!("(async () => (\n{expr}\n))()");
    match eval_promise(ctx, &concise) {
        Ok(promise) => return Ok(promise),
        Err(err) => {
            if let Some(stopped) = stopped_error(interrupt, deadline) {
                return Err(stopped);
            }
            match Err::<MaybePromise<'_>, rquickjs::Error>(err).catch(ctx) {
                Err(CaughtError::Exception(ex)) if is_syntax_error(ex.as_object()) => {}
                Err(caught) => {
                    return Err(format!("codemode: {}", caught_text(&caught)));
                }
                Ok(_) => unreachable!("eval_promise returned Err"),
            }
        }
    }

    let block = format!("(async () => {{\n{code}\n}})()");
    match eval_promise(ctx, &block) {
        Ok(promise) => Ok(promise),
        Err(err) => {
            if let Some(stopped) = stopped_error(interrupt, deadline) {
                return Err(stopped);
            }
            match Err::<MaybePromise<'_>, rquickjs::Error>(err).catch(ctx) {
                Err(caught) => Err(format!("codemode: compile: {}", caught_text(&caught))),
                Ok(_) => unreachable!("eval_promise returned Err"),
            }
        }
    }
}

fn eval_promise<'js>(
    ctx: &rquickjs::Ctx<'js>,
    source: &str,
) -> rquickjs::Result<MaybePromise<'js>> {
    // NOTE: plain eval, not the top-level-await `eval_promise`: QuickJS
    // async-eval wraps the completion value as `{value: …}`, while the
    // program source is already an async IIFE returning a real promise.
    let mut options = EvalOptions::default();
    options.filename = Some("execute.js".to_string());
    options.strict = false;
    let value: Value<'js> = ctx.eval_with_options(source, options)?;
    Ok(MaybePromise::from_value(value))
}

fn is_syntax_error(obj: &Object<'_>) -> bool {
    get_string_prop(obj, "name").as_deref() == Some("SyntaxError")
}

/// Render a caught error the way Go surfaces it: `Error` objects as
/// `name: message` (no stack), other values via JS string conversion.
fn caught_text(caught: &CaughtError<'_>) -> String {
    match caught {
        CaughtError::Error(e) => e.to_string(),
        CaughtError::Exception(ex) => value_text(ex.as_object()),
        CaughtError::Value(v) => value_text(v),
    }
}

/// Install the `console` global capturing lines into `lines`.
fn install_console<'js>(
    ctx: &rquickjs::Ctx<'js>,
    lines: &Rc<RefCell<Vec<String>>>,
) -> rquickjs::Result<()> {
    let console = Object::new(ctx.clone())?;
    for name in ["log", "info", "warn", "error", "debug"] {
        let lines = Rc::clone(lines);
        let logger = Func::from(move |args: Rest<Value<'js>>| {
            let parts: Vec<String> = args.0.iter().map(format_console_arg).collect();
            lines.borrow_mut().push(parts.join(" "));
        });
        console.set(name, logger)?;
    }
    ctx.globals().set("console", console)
}

/// Install the `tools` global. The engine core installs an empty object;
/// the catalog bridge (later task) populates it with tool functions.
fn install_tools(ctx: &rquickjs::Ctx<'_>) -> rquickjs::Result<()> {
    let tools = Object::new(ctx.clone())?;
    ctx.globals().set("tools", tools)
}

// ---------------------------------------------------------------------------
// Value formatting (ports of Go formatConsoleArg / formatResult /
// joinOutput / truncateOutput / valueText).
// ---------------------------------------------------------------------------

fn string_value(v: &Value<'_>) -> Option<String> {
    v.as_string().and_then(|s| s.to_string().ok())
}

fn get_string_prop(obj: &Object<'_>, key: &str) -> Option<String> {
    match obj.get::<_, Value<'_>>(key) {
        Ok(value) => string_value(&value),
        Err(_) => {
            // Clear any pending exception from a throwing getter.
            let _ = obj.ctx().catch();
            None
        }
    }
}

fn format_js_number(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    if f.fract() == 0.0 && f.abs() < 9_223_372_036_854_775_808.0 {
        return (f as i64).to_string();
    }
    serde_json::Number::from_f64(f)
        .map(|n| n.to_string())
        .unwrap_or_else(|| f.to_string())
}

enum JsonConv {
    Value(serde_json::Value),
    /// JSON.stringify omits undefined/function/symbol object properties.
    Omit,
}

/// Per-call formatting state: ancestor object identities on the current
/// recursion path (cycle detection; shared non-ancestor refs still expand)
/// plus a total node budget (bounds branching expansion of shared refs,
/// which depth caps alone cannot).
struct FormatState {
    ancestors: Vec<String>,
    nodes: usize,
}

impl FormatState {
    fn new() -> Self {
        Self {
            ancestors: Vec::new(),
            nodes: 0,
        }
    }

    fn visit(&mut self) -> Result<(), ()> {
        self.nodes += 1;
        if self.nodes > MAX_FORMAT_NODES {
            return Err(());
        }
        Ok(())
    }
}

/// Identity key for object values: rquickjs Debug prints `Type(0x<ptr>)`.
fn object_key(v: &Value<'_>) -> String {
    format!("{v:?}")
}

/// Convert a JS value to JSON following Go `json.Marshal(v.Export())`
/// semantics: `Err(())` is a marshal failure (cycle, NaN, throwing getter,
/// or format budget exhausted).
fn value_to_json(v: &Value<'_>, depth: usize, state: &mut FormatState) -> Result<JsonConv, ()> {
    if depth > MAX_JSON_DEPTH {
        return Err(());
    }
    state.visit()?;
    match v.type_of() {
        Type::Undefined | Type::Uninitialized => Ok(JsonConv::Omit),
        Type::Null => Ok(JsonConv::Value(serde_json::Value::Null)),
        Type::Bool => Ok(JsonConv::Value(serde_json::Value::Bool(
            v.as_bool().unwrap_or(false),
        ))),
        Type::Int => Ok(JsonConv::Value(serde_json::Value::Number(
            i64::from(v.as_int().unwrap_or(0)).into(),
        ))),
        Type::Float => {
            let f = v.as_number().unwrap_or(f64::NAN);
            if f.fract() == 0.0 && f.abs() < 9_223_372_036_854_775_808.0 {
                Ok(JsonConv::Value(serde_json::Value::Number(
                    (f as i64).into(),
                )))
            } else {
                serde_json::Number::from_f64(f)
                    .map(|n| JsonConv::Value(serde_json::Value::Number(n)))
                    .ok_or(())
            }
        }
        Type::String => match string_value(v) {
            Some(s) => Ok(JsonConv::Value(serde_json::Value::String(s))),
            None => Err(()),
        },
        Type::BigInt => match v.as_big_int().and_then(|b| b.clone().to_i64().ok()) {
            Some(n) => Ok(JsonConv::Value(serde_json::Value::Number(n.into()))),
            None => Err(()),
        },
        Type::Symbol | Type::Function | Type::Constructor => Ok(JsonConv::Omit),
        Type::Array => {
            let key = object_key(v);
            if state.ancestors.contains(&key) {
                return Err(());
            }
            let obj = v.clone().into_object().ok_or(())?;
            let array = Array::from_value(Value::from_object(obj)).map_err(|_| ())?;
            state.ancestors.push(key);
            let result = (|| {
                let mut out = Vec::with_capacity(array.len());
                for i in 0..array.len() {
                    let elem = array.get::<Value<'_>>(i).map_err(|_| {
                        let _ = v.ctx().catch();
                    })?;
                    match value_to_json(&elem, depth + 1, state)? {
                        JsonConv::Value(j) => out.push(j),
                        JsonConv::Omit => out.push(serde_json::Value::Null),
                    }
                }
                Ok(JsonConv::Value(serde_json::Value::Array(out)))
            })();
            state.ancestors.pop();
            result
        }
        _ => {
            let key = object_key(v);
            if state.ancestors.contains(&key) {
                return Err(());
            }
            let obj = v.clone().into_object().ok_or(())?;
            state.ancestors.push(key);
            let result = (|| {
                let mut map = BTreeMap::new();
                for item in obj.props::<String, Value<'_>>() {
                    let (key, value) = item.map_err(|_| {
                        let _ = v.ctx().catch();
                    })?;
                    match value_to_json(&value, depth + 1, state)? {
                        JsonConv::Value(j) => {
                            map.insert(key, j);
                        }
                        JsonConv::Omit => {}
                    }
                }
                Ok(JsonConv::Value(serde_json::Value::Object(
                    map.into_iter().collect(),
                )))
            })();
            state.ancestors.pop();
            result
        }
    }
}

/// JS `String(value)` approximation (Go `v.String()`).
///
/// Depth-, ancestor-, and budget-bounded: cyclic arrays render
/// `[Circular]` at the repeated ancestor (shared non-ancestor refs still
/// expand), deep nesting stops at `MAX_JSON_DEPTH`, and total work stops
/// at `MAX_FORMAT_NODES`; hostile values terminate with bounded output
/// instead of overflowing the stack or expanding exponentially.
fn value_display(v: &Value<'_>, depth: usize, state: &mut FormatState) -> String {
    if depth > MAX_JSON_DEPTH || state.visit().is_err() {
        return "[object Object]".to_string();
    }
    match v.type_of() {
        Type::Undefined | Type::Uninitialized => "undefined".to_string(),
        Type::Null => "null".to_string(),
        Type::Bool => v.as_bool().unwrap_or(false).to_string(),
        Type::Int => v.as_int().unwrap_or(0).to_string(),
        Type::Float => format_js_number(v.as_number().unwrap_or(f64::NAN)),
        Type::String => string_value(v).unwrap_or_default(),
        Type::BigInt => v
            .as_big_int()
            .and_then(|b| b.clone().to_i64().ok())
            .map(|n| n.to_string())
            .unwrap_or_else(|| "0".to_string()),
        Type::Symbol => match v.as_symbol().and_then(|s| s.description().ok()) {
            Some(desc) => match string_value(&desc) {
                Some(d) => format!("Symbol({d})"),
                None => "Symbol()".to_string(),
            },
            None => "Symbol()".to_string(),
        },
        Type::Array => {
            let key = object_key(v);
            if state.ancestors.contains(&key) {
                return CIRCULAR_PLACEHOLDER.to_string();
            }
            let Some(obj) = v.clone().into_object() else {
                return "[object Object]".to_string();
            };
            let Ok(array) = Array::from_value(Value::from_object(obj)) else {
                return "[object Object]".to_string();
            };
            state.ancestors.push(key);
            let mut parts = Vec::with_capacity(array.len());
            for i in 0..array.len() {
                match array.get::<Value<'_>>(i) {
                    Ok(elem) => {
                        if elem.is_null() || elem.is_undefined() {
                            parts.push(String::new());
                        } else {
                            parts.push(value_display(&elem, depth + 1, state));
                        }
                    }
                    Err(_) => {
                        let _ = v.ctx().catch();
                        parts.push(String::new());
                    }
                }
            }
            state.ancestors.pop();
            parts.join(",")
        }
        _ => {
            if v.is_error()
                && let Some(obj) = v.clone().into_object()
            {
                let name = get_string_prop(&obj, "name")
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "Error".to_string());
                return match get_string_prop(&obj, "message") {
                    Some(message) if !message.is_empty() => format!("{name}: {message}"),
                    _ => name,
                };
            }
            "[object Object]".to_string()
        }
    }
}

fn format_console_arg(v: &Value<'_>) -> String {
    match v.type_of() {
        Type::Undefined | Type::Uninitialized => "undefined".to_string(),
        Type::String => string_value(v).unwrap_or_default(),
        _ => match value_to_json(v, 0, &mut FormatState::new()) {
            Ok(JsonConv::Value(j)) => j.to_string(),
            Ok(JsonConv::Omit) => value_display(v, 0, &mut FormatState::new()),
            Err(()) => value_display(v, 0, &mut FormatState::new()),
        },
    }
}

fn format_result(v: &Value<'_>) -> String {
    match v.type_of() {
        Type::Undefined | Type::Uninitialized | Type::Null => String::new(),
        Type::String => string_value(v).unwrap_or_default(),
        Type::Array
        | Type::Object
        | Type::Exception
        | Type::Promise
        | Type::Proxy
        | Type::Module => match value_to_json(v, 0, &mut FormatState::new()) {
            Ok(JsonConv::Value(j)) => serde_json::to_string_pretty(&j)
                .unwrap_or_else(|_| value_display(v, 0, &mut FormatState::new())),
            Ok(JsonConv::Omit) => value_display(v, 0, &mut FormatState::new()),
            Err(()) => value_display(v, 0, &mut FormatState::new()),
        },
        _ => value_display(v, 0, &mut FormatState::new()),
    }
}

fn value_text(v: &Value<'_>) -> String {
    match v.type_of() {
        Type::Undefined | Type::Uninitialized => "undefined".to_string(),
        Type::Null => "null".to_string(),
        _ => value_display(v, 0, &mut FormatState::new()),
    }
}

fn join_output(console_out: &str, result_out: &str) -> String {
    match (!console_out.is_empty(), !result_out.is_empty()) {
        (true, true) => format!("{console_out}\n{result_out}"),
        (true, false) => console_out.to_string(),
        (false, _) => result_out.to_string(),
    }
}

fn truncate_output(s: &str, max: usize) -> String {
    if max == 0 || s.len() <= max {
        return s.to_string();
    }
    let limit = max.saturating_sub(TRUNCATED_OUTPUT_MARKER.len());
    let mut end = limit.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{TRUNCATED_OUTPUT_MARKER}", &s[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::time::Instant;

    fn opts() -> ExecuteOptions {
        ExecuteOptions {
            timeout: Duration::from_secs(5),
            ..ExecuteOptions::default()
        }
    }

    fn run(code: &str) -> Result<Execution, String> {
        execute(code, &opts(), Arc::new(AtomicBool::new(false)))
    }

    fn run_ok(code: &str) -> String {
        run(code).expect("execution should succeed").output
    }

    #[test]
    fn lone_expression_returns_value() {
        let exec = run("1 + 2").expect("execution should succeed");
        assert_eq!(exec.output, "3");
        assert!(exec.tool_calls.is_empty());
        assert!(exec.files.is_empty());
        assert_eq!(exec.metadata, serde_json::Value::Null);
    }

    #[test]
    fn trailing_semicolon_expression_returns_value() {
        assert_eq!(run_ok("1 + 2;"), "3");
    }

    #[test]
    fn multi_statement_return() {
        assert_eq!(run_ok("const a = 2;\nreturn a * 3;"), "6");
    }

    #[test]
    fn top_level_await() {
        assert_eq!(run_ok("await 5"), "5");
    }

    #[test]
    fn await_resolved_promise_in_block() {
        let code = "const v = await Promise.resolve(41);\nreturn v + 1;";
        assert_eq!(run_ok(code), "42");
    }

    #[test]
    fn console_lines_prefix_result() {
        let code = r#"console.log("hello", 42); console.warn("bye"); return "done";"#;
        assert_eq!(run_ok(code), "hello 42\nbye\ndone");
    }

    #[test]
    fn console_all_methods_capture() {
        let code = r#"
            console.log("log");
            console.info("info");
            console.warn("warn");
            console.error("error");
            console.debug("debug");
            return "end";
        "#;
        assert_eq!(run_ok(code), "log\ninfo\nwarn\nerror\ndebug\nend");
    }

    #[test]
    fn console_arg_formatting() {
        // Strings verbatim, objects JSON-marshaled, undefined literal.
        let code = r#"console.log("a b", { x: 1 }, [1, "two"], undefined, null, true);"#;
        assert_eq!(run_ok(code), r#"a b {"x":1} [1,"two"] undefined null true"#);
    }

    #[test]
    fn console_only_output_when_result_empty() {
        assert_eq!(run_ok(r#"console.log("hi");"#), "hi");
    }

    #[test]
    fn object_result_json_indent() {
        let out = run_ok("({a: 1, b: [1, 2]})");
        assert_eq!(out, "{\n  \"a\": 1,\n  \"b\": [\n    1,\n    2\n  ]\n}");
    }

    #[test]
    fn array_result_json_indent() {
        let out = run_ok("[1, 2]");
        assert_eq!(out, "[\n  1,\n  2\n]");
    }

    #[test]
    fn undefined_and_null_results_empty() {
        assert_eq!(run_ok("undefined"), "");
        assert_eq!(run_ok("null"), "");
        assert_eq!(run_ok("const x = 1;"), "");
    }

    #[test]
    fn string_result_verbatim() {
        assert_eq!(run_ok(r#""hello world""#), "hello world");
    }

    #[test]
    fn bool_result_display() {
        assert_eq!(run_ok("true"), "true");
        assert_eq!(run_ok("1 < 2"), "true");
    }

    #[test]
    fn compile_error_text() {
        let err = run("const x = ;").expect_err("compile should fail");
        assert!(
            err.starts_with("codemode: compile:"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn thrown_error_surfaces() {
        let err = run(r#"throw new Error("boom")"#).expect_err("throw should surface");
        assert!(err.contains("boom"), "unexpected error: {err}");
        assert!(
            err.starts_with("codemode: unhandled rejection:"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn rejected_promise_is_unhandled_rejection_error() {
        // Must surface as an error, never panic the process.
        let err =
            run("await Promise.reject(new Error(\"nope\"))").expect_err("rejection should surface");
        assert!(
            err.starts_with("codemode: unhandled rejection:"),
            "unexpected error: {err}"
        );
        assert!(err.contains("nope"), "unexpected error: {err}");
    }

    #[test]
    fn floating_rejection_is_unhandled_rejection_error() {
        // A discarded rejected promise must also surface as an error
        // (Go promise-rejection tracker), never panic/abort.
        let code = "Promise.reject(new Error(\"floating\"));\nreturn 1;";
        let err = run(code).expect_err("floating rejection should surface");
        assert!(
            err.starts_with("codemode: unhandled rejection:"),
            "unexpected error: {err}"
        );
        assert!(err.contains("floating"), "unexpected error: {err}");
    }

    #[test]
    fn caught_rejection_returns_value() {
        // Handler attached via try/catch around await: tracker reports
        // handled=true for that promise, so no unhandled-rejection error.
        let code = r#"try { await Promise.reject(new Error("x")) } catch { return "caught" }"#;
        assert_eq!(run_ok(code), "caught");
    }

    #[test]
    fn late_handled_rejection_returns_value() {
        let code = r#"
            const p = Promise.reject(new Error("later"));
            await p.catch(() => {});
            return "ok";
        "#;
        assert_eq!(run_ok(code), "ok");
    }

    #[test]
    fn cyclic_array_result_terminates() {
        let code = "const a = [];\na.push(a);\nreturn a;";
        let exec = run(code).expect("cyclic result should not crash");
        assert!(
            exec.output.len() <= 100,
            "output unbounded: {:?}",
            exec.output
        );
        assert_eq!(exec.output, "[Circular]");
    }

    #[test]
    fn cyclic_object_console_arg_terminates() {
        let code = "const o = {};\no.self = o;\nconsole.log(o);\nreturn \"done\";";
        assert_eq!(run_ok(code), "[object Object]\ndone");
    }

    #[test]
    fn deeply_nested_array_result_terminates() {
        let code = "let a = [1];\nfor (let i = 0; i < 500; i++) { a = [a]; }\nreturn a;";
        let exec = run(code).expect("deeply nested result should not crash");
        assert!(
            exec.output.len() <= 100,
            "output unbounded: {:?}",
            exec.output
        );
        assert_eq!(exec.output, "[object Object]");
    }

    #[test]
    fn cyclic_rejection_reason_surfaces_as_error() {
        let code = r#"
            const a = [];
            a.push(a);
            await Promise.reject(a);
        "#;
        let err = run(code).expect_err("cyclic rejection should surface, not crash");
        assert!(err.starts_with("codemode:"), "unexpected error: {err}");
    }

    #[test]
    fn floating_plus_caught_discarded_rejection_still_reported() {
        // Regression: the discarded floating promise must stay tracked
        // (strong ref prevents slot reuse); catching the second rejection
        // must not clear the floating entry.
        let code = r#"
            Promise.reject(new Error("floating-AAA"));
            try { await Promise.reject(new Error("caught-BBB")) } catch {}
            return "ok";
        "#;
        let err = run(code).expect_err("floating rejection must still surface");
        assert!(
            err.starts_with("codemode: unhandled rejection:"),
            "unexpected error: {err}"
        );
        assert!(err.contains("floating-AAA"), "unexpected error: {err}");
    }

    #[test]
    fn branching_cyclic_array_result_terminates() {
        let code = "const a = [];\na.push(a, a);\nreturn a;";
        let start = Instant::now();
        let exec = run(code).expect("branching cyclic result should not hang/crash");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "took too long: {:?}",
            start.elapsed()
        );
        assert_eq!(exec.output, "[Circular],[Circular]");
    }

    #[test]
    fn branching_cyclic_console_arg_terminates() {
        let code = "const a = [];\na.push(a, a);\nconsole.log(a);\nreturn \"done\";";
        let start = Instant::now();
        let out = run_ok(code);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "took too long: {:?}",
            start.elapsed()
        );
        assert_eq!(out, "[Circular],[Circular]\ndone");
    }

    #[test]
    fn diamond_shared_ref_expands_twice() {
        // Non-ancestor shared refs are not cycles: expand fully, twice.
        let code = "const x = [1, 2];\nreturn [x, x];";
        assert_eq!(
            run_ok(code),
            "[\n  [\n    1,\n    2\n  ],\n  [\n    1,\n    2\n  ]\n]"
        );
        let code = "const x = [1, 2];\nconsole.log(x, x);\nreturn \"done\";";
        assert_eq!(run_ok(code), "[1,2] [1,2]\ndone");
    }

    #[test]
    fn exponential_diamond_chain_hits_budget_and_terminates() {
        // Shared-ref doubling chain: 2^25 leaves without a cycle. The
        // node budget must cut formatting off quickly with bounded output.
        let code = "let x = [1];\nfor (let i = 0; i < 25; i++) { x = [x, x]; }\nreturn x;";
        let start = Instant::now();
        let exec = run(code).expect("exponential diamond should terminate");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "took too long: {:?}",
            start.elapsed()
        );
        assert!(
            exec.output.len() <= DEFAULT_MAX_OUTPUT,
            "output unbounded: {} bytes",
            exec.output.len()
        );
    }

    #[test]
    fn dynamic_import_rejection_surfaces_as_error() {
        let start = Instant::now();
        let err = run(r#"import("std")"#).expect_err("dynamic import should fail");
        assert!(err.starts_with("codemode:"), "unexpected error: {err}");
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "dynamic import took too long: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn program_did_not_settle() {
        let fast = ExecuteOptions {
            timeout: Duration::from_millis(250),
            ..ExecuteOptions::default()
        };
        let start = Instant::now();
        let err = execute(
            "await new Promise(() => {})",
            &fast,
            Arc::new(AtomicBool::new(false)),
        )
        .expect_err("pending program should not settle");
        assert_eq!(err, "codemode: program did not settle");
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "pending program took too long: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn infinite_loop_interrupted_by_flag() {
        let flag = Arc::new(AtomicBool::new(false));
        let flag_in_thread = Arc::clone(&flag);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let result = execute("while (true) {}", &opts(), flag_in_thread);
            let _ = tx.send(result);
        });
        std::thread::sleep(Duration::from_millis(150));
        flag.store(true, Ordering::SeqCst);
        let result = rx
            .recv_timeout(Duration::from_secs(3))
            .expect("execution should return after interrupt, not hang");
        let err = result.expect_err("interrupted execution should error");
        assert!(
            err.contains("execution stopped") || err.contains("execution interrupted"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn timeout_interrupts_infinite_loop() {
        let fast = ExecuteOptions {
            timeout: Duration::from_millis(100),
            max_output: 50,
            ..ExecuteOptions::default()
        };
        let start = Instant::now();
        let err = execute("while (true) {}", &fast, Arc::new(AtomicBool::new(false)))
            .expect_err("timed-out execution should error");
        assert!(
            err.contains("execution stopped") || err.contains("execution interrupted"),
            "unexpected error: {err}"
        );
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "timeout took too long: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn output_truncation_marker_small_cap() {
        let small = ExecuteOptions {
            timeout: Duration::from_secs(5),
            max_output: 50,
            ..ExecuteOptions::default()
        };
        let exec = execute(
            r#""x".repeat(2000)"#,
            &small,
            Arc::new(AtomicBool::new(false)),
        )
        .expect("execution should succeed");
        assert!(exec.output.contains("[output truncated]"));
        assert_eq!(exec.output.len(), 50);
        assert!(exec.output.ends_with("\n\n[output truncated]"));
    }

    #[test]
    fn output_truncation_at_default_cap() {
        let exec = run(r#""x".repeat(200000)"#).expect("execution should succeed");
        assert_eq!(exec.output.len(), DEFAULT_MAX_OUTPUT);
        assert!(exec.output.ends_with("\n\n[output truncated]"));
    }

    #[test]
    fn sandbox_probes_undefined() {
        assert_eq!(run_ok("typeof process"), "undefined");
        assert_eq!(run_ok("typeof require"), "undefined");
        assert_eq!(run_ok("typeof Deno"), "undefined");
    }

    #[test]
    fn sandbox_tools_empty_object() {
        assert_eq!(run_ok("typeof tools"), "object");
        assert_eq!(run_ok("typeof tools.anything"), "undefined");
        assert_eq!(run_ok("Object.keys(tools).length"), "0");
    }

    #[test]
    fn sandbox_no_extra_globals() {
        assert_eq!(run_ok("typeof module"), "undefined");
        assert_eq!(run_ok("typeof exports"), "undefined");
        assert_eq!(run_ok("typeof setTimeout"), "undefined");
        assert_eq!(run_ok("typeof setInterval"), "undefined");
    }
}
