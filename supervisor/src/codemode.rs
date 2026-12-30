//! JavaScript sandbox behind the execute tool (rquickjs engine core).
//!
//! A fresh engine is built per call on the calling thread. The program has
//! access to the `console`, `tools`, and `fetch` globals only: catalog
//! calls invoke synchronous [`CatalogTool`] closures and `fetch` invokes
//! a synchronous [`FetchFn`], both supplied per execution by
//! [`execute_bridged`] (the supervisor bridges them to its gated
//! dispatch and reqwest transport; unit tests supply fakes). Gate stops
//! abort execution uncatchably through the engine interrupt handler
//! (design decision B).
//!
//! Semantics mirror Go `internal/codemode`: the program is compiled first
//! as a concise async expression, falling back to a block body; the
//! returned promise is drained to settlement with the JS job queue; console
//! lines and the formatted result are joined and truncated.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rquickjs::context::{EvalOptions, intrinsic};
use rquickjs::function::{Func, Rest};
use rquickjs::promise::MaybePromise;
use rquickjs::{
    Array, CatchResultExt, CaughtError, Context, Exception, Object, Persistent, Runtime, Type,
    Value,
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
    /// Bounds one fetch response body.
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
    /// Tool calls made by the program, in order.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Files touched by tool calls, de-duplicated.
    pub files: Vec<String>,
    /// Merged tool metadata (per-tool keyed). Null when no tool reported any.
    pub metadata: serde_json::Value,
    /// Reason text when a gate stop aborted execution (decision B).
    pub stop_reason: Option<String>,
    /// Kind of gate stop that aborted execution, when any.
    pub stop_kind: Option<StopKind>,
}

/// Kind of gate stop that aborts execution uncatchably (decision B).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopKind {
    /// A PreToolUse hook halted the turn.
    Halt,
    /// The user denied a permission prompt with stop-turn semantics.
    DenyStop,
}

/// Synchronous catalog tool invoked on the JS thread (Go `codemode.Tool`).
/// Implementations supplied by the supervisor bridge to the gated
/// dispatch; unit tests supply fakes directly.
pub struct CatalogTool {
    pub name: String,
    pub run: Arc<dyn Fn(serde_json::Value) -> Result<CatalogResult, String> + Send + Sync>,
}

/// Result of one catalog call (Go `codemode.Result` plus decision-B stop).
#[derive(Debug, Clone, PartialEq)]
pub struct CatalogResult {
    pub output: String,
    pub metadata: Option<serde_json::Value>,
    pub files: Vec<String>,
    pub is_error: bool,
    pub stop: bool,
    pub stop_kind: Option<StopKind>,
}

impl CatalogResult {
    pub fn ok(output: impl Into<String>) -> Self {
        Self {
            output: output.into(),
            metadata: None,
            files: Vec::new(),
            is_error: false,
            stop: false,
            stop_kind: None,
        }
    }

    pub fn error(output: impl Into<String>) -> Self {
        Self {
            output: output.into(),
            metadata: None,
            files: Vec::new(),
            is_error: true,
            stop: false,
            stop_kind: None,
        }
    }

    pub fn stop(output: impl Into<String>, kind: StopKind) -> Self {
        Self {
            output: output.into(),
            metadata: None,
            files: Vec::new(),
            is_error: true,
            stop: true,
            stop_kind: Some(kind),
        }
    }
}

/// One fetch request forwarded by the JS `fetch` global (Go `runFetch`
/// arguments after `fetchURL`/`fetchInit` parsing).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest {
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

/// Captured fetch response handed back to the JS thread; `text()` and
/// `json()` read from `text` synchronously (Go pre-reads the body).
/// `truncated` is decided by the fetcher from the raw byte count
/// (body exceeded the cap before any lossy conversion), so the
/// marker decision never re-derives from the decoded string length.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponseData {
    pub status: u16,
    pub status_text: String,
    pub url: String,
    pub redirected: bool,
    pub headers: Vec<(String, String)>,
    pub text: String,
    pub truncated: bool,
}

/// Synchronous fetch implementation invoked on the JS thread.
pub type FetchFn = Arc<dyn Fn(FetchRequest) -> Result<FetchResponseData, String> + Send + Sync>;

/// Shared mutable bridge bookkeeping, owned by the JS thread.
#[derive(Default)]
struct BridgeState {
    tool_calls: Vec<ToolCallRecord>,
    files: Vec<String>,
    seen_files: HashSet<String>,
    metadata: BTreeMap<String, serde_json::Value>,
    stop_reason: Option<String>,
    stop_kind: Option<StopKind>,
}

impl BridgeState {
    fn into_execution_parts(
        self,
    ) -> (
        Vec<ToolCallRecord>,
        Vec<String>,
        serde_json::Value,
        Option<String>,
        Option<StopKind>,
    ) {
        let metadata = if self.metadata.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::Value::Object(self.metadata.into_iter().collect())
        };
        (
            self.tool_calls,
            self.files,
            metadata,
            self.stop_reason,
            self.stop_kind,
        )
    }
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
    let (exec, err) = execute_bridged(code, opts, interrupt, Vec::new(), None);
    match err {
        None => Ok(exec),
        Some(e) => Err(e),
    }
}

/// Compile and run `code` with the `tools` catalog and `fetch` bridges
/// installed, returning the (possibly partial) execution alongside any
/// error so gate stops keep their recorded tool calls and stop info.
pub fn execute_bridged(
    code: &str,
    opts: &ExecuteOptions,
    interrupt: Arc<AtomicBool>,
    catalog: Vec<CatalogTool>,
    fetch: Option<FetchFn>,
) -> (Execution, Option<String>) {
    let opts = opts.effective();
    let deadline = Instant::now() + opts.timeout;
    let state: Rc<RefCell<BridgeState>> = Rc::new(RefCell::new(BridgeState::default()));

    let runtime = match Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            return (
                Execution {
                    output: String::new(),
                    tool_calls: Vec::new(),
                    files: Vec::new(),
                    metadata: serde_json::Value::Null,
                    stop_reason: None,
                    stop_kind: None,
                },
                Some(format!("codemode: {e}")),
            );
        }
    };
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
        .build(&runtime);
    let context = match context {
        Ok(context) => context,
        Err(e) => {
            return (
                Execution {
                    output: String::new(),
                    tool_calls: Vec::new(),
                    files: Vec::new(),
                    metadata: serde_json::Value::Null,
                    stop_reason: None,
                    stop_kind: None,
                },
                Some(format!("codemode: {e}")),
            );
        }
    };

    // Any engine panic (should not happen) becomes an error, never an abort.
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        context.with(|ctx| {
            run_program(
                &ctx,
                code,
                catalog,
                fetch,
                &interrupt,
                deadline,
                opts.max_response_bytes,
                opts.max_output,
                &unhandled_rejections,
                &state,
            )
        })
    }));
    // Release held promise references while runtime/context are alive.
    context.with(|_ctx| {
        unhandled_rejections.borrow_mut().clear();
    });
    let (output, error) = match outcome {
        Ok(Ok(output)) => (output, None),
        Ok(Err(err)) => (String::new(), Some(err)),
        Err(payload) => {
            let detail = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "internal error".to_string());
            (
                String::new(),
                Some(format!("codemode: execution interrupted: {detail}")),
            )
        }
    };

    let shared = std::mem::take(&mut *state.borrow_mut());
    let (tool_calls, files, metadata, stop_reason, stop_kind) = shared.into_execution_parts();
    (
        Execution {
            output: truncate_output(&output, opts.max_output),
            tool_calls,
            files,
            metadata,
            stop_reason,
            stop_kind,
        },
        error,
    )
}

/// Run the program inside the context and return the joined, truncated
/// output (Go `Execute` body after runtime setup).
#[allow(clippy::too_many_arguments)]
fn run_program(
    ctx: &rquickjs::Ctx<'_>,
    code: &str,
    catalog: Vec<CatalogTool>,
    fetch: Option<FetchFn>,
    interrupt: &Arc<AtomicBool>,
    deadline: Instant,
    max_response_bytes: usize,
    max_output: usize,
    unhandled_rejections: &UnhandledRejections,
    state: &Rc<RefCell<BridgeState>>,
) -> Result<String, String> {
    let console_capture: Rc<RefCell<ConsoleCapture>> =
        Rc::new(RefCell::new(ConsoleCapture::new(max_output)));
    install_console(ctx, &console_capture).map_err(|e| format!("codemode: {e}"))?;
    install_tools(ctx, catalog, state, interrupt, deadline)
        .map_err(|e| format!("codemode: {e}"))?;
    install_fetch(ctx, fetch, interrupt, deadline, max_response_bytes)
        .map_err(|e| format!("codemode: {e}"))?;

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

    let console_out = console_capture.borrow().text();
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

/// Console line capture with a byte budget: once `max_output`
/// bytes of lines are stored, further lines are skipped silently
/// (argument formatting included). The joined output is truncated
/// to the same cap downstream, so observable output is unchanged;
/// a program logging unboundedly cannot grow host memory.
#[derive(Debug)]
struct ConsoleCapture {
    lines: Vec<String>,
    bytes: usize,
    max_bytes: usize,
}

impl ConsoleCapture {
    fn new(max_bytes: usize) -> Self {
        ConsoleCapture {
            lines: Vec::new(),
            bytes: 0,
            max_bytes,
        }
    }

    /// Whether the budget is spent (no further lines stored).
    fn exhausted(&self) -> bool {
        self.bytes >= self.max_bytes
    }

    /// Stores `line` unless the budget is exhausted; returns
    /// whether the line was stored.
    fn push(&mut self, line: String) -> bool {
        if self.exhausted() {
            return false;
        }
        self.bytes += line.len() + 1;
        self.lines.push(line);
        true
    }

    fn text(&self) -> String {
        self.lines.join("\n")
    }
}

/// Install the `console` global capturing lines into `lines`.
fn install_console<'js>(
    ctx: &rquickjs::Ctx<'js>,
    lines: &Rc<RefCell<ConsoleCapture>>,
) -> rquickjs::Result<()> {
    let console = Object::new(ctx.clone())?;
    for name in ["log", "info", "warn", "error", "debug"] {
        let lines = Rc::clone(lines);
        let logger = Func::from(move |args: Rest<Value<'js>>| {
            // Skip formatting entirely once the budget is spent:
            // the line could never survive downstream truncation.
            if lines.borrow().exhausted() {
                return;
            }
            let parts: Vec<String> = args.0.iter().map(format_console_arg).collect();
            lines.borrow_mut().push(parts.join(" "));
        });
        console.set(name, logger)?;
    }
    ctx.globals().set("console", console)
}

/// Install the `tools` global: one JS function per catalog tool (Go
/// `installTools`/`runTool`). Plain errors throw catchable JS `Error`s;
/// gate stops (`stop=true`) and calls that return after the execution
/// stopped abort through the engine interrupt handler, which QuickJS
/// raises as an uncatchable exception (decision B).
fn install_tools<'js>(
    ctx: &rquickjs::Ctx<'js>,
    catalog: Vec<CatalogTool>,
    state: &Rc<RefCell<BridgeState>>,
    interrupt: &Arc<AtomicBool>,
    deadline: Instant,
) -> rquickjs::Result<()> {
    let tools = Object::new(ctx.clone())?;
    for tool in catalog {
        let name = tool.name.clone();
        let run = Arc::clone(&tool.run);
        let state = Rc::clone(state);
        let interrupt = Arc::clone(interrupt);
        let func = Func::from(move |jctx: rquickjs::Ctx<'js>, args: Rest<Value<'js>>| {
            run_catalog_tool(&jctx, &name, &run, &args.0, &state, &interrupt, deadline)
        });
        tools.set(tool.name.as_str(), func)?;
    }
    ctx.globals().set("tools", tools)
}

/// Go `runTool`: marshal args, invoke the tool, record the call, then
/// return the output string, throw a catchable error, or abort.
fn run_catalog_tool<'js>(
    ctx: &rquickjs::Ctx<'js>,
    name: &str,
    run: &Arc<dyn Fn(serde_json::Value) -> Result<CatalogResult, String> + Send + Sync>,
    args: &[Value<'js>],
    state: &Rc<RefCell<BridgeState>>,
    interrupt: &Arc<AtomicBool>,
    deadline: Instant,
) -> Result<Value<'js>, rquickjs::Error> {
    // Post-stop re-entry guard: microtasks queued before a gate stop
    // can still fire while the program unwinds; never invoke the tool
    // (or even record the call) once execution has stopped.
    if stopped_error(interrupt, deadline).is_some() {
        return Err(abort_unstoppable(ctx));
    }
    let call_args = export_args(args);
    match run(call_args.clone()) {
        Err(err) => {
            state.borrow_mut().tool_calls.push(ToolCallRecord {
                name: name.to_string(),
                args: call_args,
                is_error: true,
            });
            if stopped_error(interrupt, deadline).is_some() {
                Err(abort_unstoppable(ctx))
            } else {
                Err(js_throw(ctx, &err))
            }
        }
        Ok(res) => {
            let is_error = res.is_error || res.stop;
            {
                let mut state = state.borrow_mut();
                state.tool_calls.push(ToolCallRecord {
                    name: name.to_string(),
                    args: call_args,
                    is_error,
                });
                if res.stop {
                    state.stop_reason = Some(res.output.clone());
                    state.stop_kind = Some(res.stop_kind.unwrap_or(StopKind::Halt));
                } else if !res.is_error {
                    if let Some(metadata) = &res.metadata {
                        state.metadata.insert(name.to_string(), metadata.clone());
                    }
                    for file in &res.files {
                        if state.seen_files.insert(file.clone()) {
                            state.files.push(file.clone());
                        }
                    }
                }
            }
            if res.stop {
                interrupt.store(true, Ordering::SeqCst);
                Err(abort_unstoppable(ctx))
            } else if res.is_error {
                if stopped_error(interrupt, deadline).is_some() {
                    Err(abort_unstoppable(ctx))
                } else {
                    Err(js_throw(ctx, &res.output))
                }
            } else {
                Ok(rquickjs::String::from_str(ctx.clone(), &res.output)?.into())
            }
        }
    }
}

/// Go `exportArgs`: no argument, `undefined`/`null`, or a non-object
/// first argument yields no args (Rust `Null`); an object argument is
/// converted to JSON.
fn export_args(args: &[Value<'_>]) -> serde_json::Value {
    let Some(arg) = args.first() else {
        return serde_json::Value::Null;
    };
    if arg.type_of() != Type::Object {
        return serde_json::Value::Null;
    }
    match value_to_json(arg, 0, &mut FormatState::new()) {
        Ok(JsonConv::Value(value)) if value.is_object() => value,
        _ => serde_json::Value::Null,
    }
}

/// Throw a catchable JS `Error` carrying `msg` (Go `throwError`).
fn js_throw(ctx: &rquickjs::Ctx<'_>, msg: &str) -> rquickjs::Error {
    match Exception::from_message(ctx.clone(), msg) {
        Ok(ex) => ctx.throw(ex.into_value()),
        Err(e) => e,
    }
}

/// Abort execution with QuickJS's uncatchable interrupted exception.
///
/// Setting the interrupt flag alone is not enough: the engine polls the
/// handler only periodically, so statements after the current call could
/// still run. Evaluating a polling loop forces the poll inside this
/// host call; the handler (flag/deadline) makes QuickJS throw its
/// uncatchable `interrupted` error, which stays pending and propagates
/// through the outer program past any JS `try/catch`.
fn abort_unstoppable(ctx: &rquickjs::Ctx<'_>) -> rquickjs::Error {
    let _ = ctx.eval::<(), _>("for (;;) {}");
    rquickjs::Error::Exception
}

/// Install the `fetch` global (Go `installFetch`/`runFetch`): synchronous
/// calls returning an object whose `text()`/`json()` read the captured,
/// capped body.
fn install_fetch<'js>(
    ctx: &rquickjs::Ctx<'js>,
    fetch: Option<FetchFn>,
    interrupt: &Arc<AtomicBool>,
    deadline: Instant,
    max_response_bytes: usize,
) -> rquickjs::Result<()> {
    let interrupt = Arc::clone(interrupt);
    let func = Func::from(move |jctx: rquickjs::Ctx<'js>, args: Rest<Value<'js>>| {
        run_fetch(
            &jctx,
            fetch.as_ref(),
            &args.0,
            &interrupt,
            deadline,
            max_response_bytes,
        )
    });
    ctx.globals().set("fetch", func)
}

fn run_fetch<'js>(
    ctx: &rquickjs::Ctx<'js>,
    fetch: Option<&FetchFn>,
    args: &[Value<'js>],
    interrupt: &Arc<AtomicBool>,
    deadline: Instant,
    max_response_bytes: usize,
) -> Result<Value<'js>, rquickjs::Error> {
    // Post-stop re-entry guard (see `run_catalog_tool`): never issue a
    // fetch once execution has stopped, even from a queued `.then`.
    if stopped_error(interrupt, deadline).is_some() {
        return Err(abort_unstoppable(ctx));
    }
    let url = fetch_url(args.first());
    if url.is_empty() {
        return Err(js_throw(ctx, "fetch: missing URL"));
    }
    let (method, headers, body) = fetch_init(args.get(1));
    let Some(fetch_fn) = fetch else {
        return Err(js_throw(ctx, "fetch: no fetch client configured"));
    };
    let data = match fetch_fn(FetchRequest {
        url,
        method,
        headers,
        body,
    }) {
        Ok(data) => data,
        Err(err) => {
            if stopped_error(interrupt, deadline).is_some() {
                return Err(abort_unstoppable(ctx));
            }
            return Err(js_throw(ctx, &err));
        }
    };
    build_fetch_response(ctx, data, max_response_bytes)
}

fn build_fetch_response<'js>(
    ctx: &rquickjs::Ctx<'js>,
    data: FetchResponseData,
    max_response_bytes: usize,
) -> Result<Value<'js>, rquickjs::Error> {
    let text = cap_fetch_text(data.text.as_bytes(), max_response_bytes, data.truncated);
    let response = Object::new(ctx.clone())?;
    response.set("ok", (200..300).contains(&data.status))?;
    response.set("status", data.status)?;
    response.set("statusText", data.status_text.as_str())?;
    response.set("url", data.url.as_str())?;
    response.set("redirected", data.redirected)?;
    response.set("headers", header_object(ctx, &data.headers)?)?;
    let text_value = text.clone();
    response.set("text", Func::from(move || text_value.clone()))?;
    response.set(
        "json",
        Func::from(move |jctx: rquickjs::Ctx<'js>| jctx.json_parse(text.clone())),
    )?;
    Ok(Value::from_object(response))
}

/// Go `headerObject`: values under one key joined with `", "`. Keys are
/// canonicalized (Go's `http.Header` map keys are canonical MIME form),
/// which also repairs lowercase transports (reqwest).
fn header_object<'js>(
    ctx: &rquickjs::Ctx<'js>,
    headers: &[(String, String)],
) -> rquickjs::Result<Object<'js>> {
    let obj = Object::new(ctx.clone())?;
    let mut joined: Vec<(String, String)> = Vec::new();
    for (key, value) in headers {
        let key = canonical_header_key(key);
        if let Some((_, existing)) = joined.iter_mut().find(|(k, _)| *k == key) {
            existing.push_str(", ");
            existing.push_str(value);
        } else {
            joined.push((key, value.clone()));
        }
    }
    for (key, value) in joined {
        obj.set(key.as_str(), value.as_str())?;
    }
    Ok(obj)
}

/// Canonical MIME header key form (`x-test` → `X-Test`).
fn canonical_header_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut upper = true;
    for ch in key.chars() {
        if ch == '-' {
            upper = true;
            out.push(ch);
        } else if upper {
            out.push(ch.to_ascii_uppercase());
            upper = false;
        } else {
            out.push(ch.to_ascii_lowercase());
        }
    }
    out
}

/// Go `fetchURL`: a string, or an object's `url` (falling back to
/// `href`) stringified; anything else is empty.
fn fetch_url(v: Option<&Value<'_>>) -> String {
    let Some(v) = v else {
        return String::new();
    };
    match v.type_of() {
        Type::Undefined | Type::Uninitialized | Type::Null => String::new(),
        Type::Object => {
            let Some(obj) = v.clone().into_object() else {
                return String::new();
            };
            let url = get_value_prop(&obj, "url").filter(not_null_undefined);
            let url = match url {
                Some(url) => Some(url),
                None => get_value_prop(&obj, "href").filter(not_null_undefined),
            };
            url.map(|url| js_string(&url)).unwrap_or_default()
        }
        _ => js_string(v),
    }
}

fn not_null_undefined(v: &Value<'_>) -> bool {
    !v.is_null() && !v.is_undefined()
}

/// Go `fetchInit`: method defaults to `GET`; headers object entries and
/// a stringified body are forwarded when present.
fn fetch_init(v: Option<&Value<'_>>) -> (String, Vec<(String, String)>, String) {
    let method = "GET".to_string();
    let Some(obj) = v
        .filter(|value| value.type_of() == Type::Object)
        .and_then(|value| value.clone().into_object())
    else {
        return (method, Vec::new(), String::new());
    };
    let method = get_value_prop(&obj, "method")
        .filter(not_null_undefined)
        .map(|value| js_string(&value))
        .unwrap_or(method);
    let mut headers = Vec::new();
    if let Some(headers_value) = get_value_prop(&obj, "headers").filter(not_null_undefined)
        && let Some(headers_obj) = headers_value.clone().into_object()
    {
        for item in headers_obj.props::<String, Value<'_>>() {
            match item {
                Ok((key, value)) => headers.push((key, js_string(&value))),
                Err(_) => {
                    let _ = obj.ctx().catch();
                }
            }
        }
    }
    let body = get_value_prop(&obj, "body")
        .filter(not_null_undefined)
        .map(|value| js_string(&value))
        .unwrap_or_default();
    (method, headers, body)
}

fn get_value_prop<'js>(obj: &Object<'js>, key: &str) -> Option<Value<'js>> {
    match obj.get::<_, Value<'_>>(key) {
        Ok(value) => Some(value),
        Err(_) => {
            // Clear any pending exception from a throwing getter.
            let _ = obj.ctx().catch();
            None
        }
    }
}

/// JS `String(value)` conversion (Go `v.String()`), bounded.
fn js_string(v: &Value<'_>) -> String {
    value_display(v, 0, &mut FormatState::new())
}

/// JS `String(bigint)` so full decimal digits render instead of
/// a placeholder. The value is parked on a temporary global for
/// the duration of one `String(...)` eval (removed immediately
/// after; the conversion runs no user code for bigint primitives,
/// and the engine is single-threaded here), because rquickjs has
/// no bigint-string conversion and `BigInt.prototype` is the
/// primitive `0n`, not an object to borrow `toString` from.
fn bigint_js_string(v: &Value<'_>) -> String {
    let ctx = v.ctx();
    let globals = ctx.globals();
    const KEY: &str = "__crushBigintTmp";
    if globals.set(KEY, v.clone()).is_err() {
        let _ = ctx.catch();
        return "0".to_string();
    }
    let converted = ctx.eval::<String, _>(format!("String(globalThis.{KEY})"));
    let _ = ctx.eval::<Value<'_>, _>(format!("delete globalThis.{KEY}"));
    match converted {
        Ok(text) => text,
        Err(_) => {
            let _ = ctx.catch();
            "0".to_string()
        }
    }
}

const TRUNCATED_RESPONSE_MARKER: &str = "\n\n[response truncated]";

/// Cap a fetch body at `max` bytes, trimming to a valid UTF-8
/// boundary and appending the Go truncated marker iff the fetcher
/// reported the body exceeded the cap (`truncated`, decided from
/// the raw byte count before lossy conversion — Go `runFetch` tail
/// + `trimUTF8`).
pub(crate) fn cap_fetch_text(data: &[u8], max: usize, truncated: bool) -> String {
    let slice = if data.len() > max { &data[..max] } else { data };
    let mut text = trim_utf8(slice);
    if truncated {
        text.push_str(TRUNCATED_RESPONSE_MARKER);
    }
    text
}

fn trim_utf8(data: &[u8]) -> String {
    let mut end = data.len();
    while end > 0 && std::str::from_utf8(&data[..end]).is_err() {
        end -= 1;
    }
    // SAFETY of semantics: the loop above leaves a valid UTF-8 prefix.
    std::str::from_utf8(&data[..end])
        .map(str::to_string)
        .unwrap_or_default()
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
        // `BigInt::to_i64` wraps modulo 2^64 instead of failing, so
        // fit is decided by parsing the exact JS decimal string.
        Type::BigInt => match bigint_js_string(v).parse::<i64>() {
            Ok(n) => Ok(JsonConv::Value(serde_json::Value::Number(n.into()))),
            Err(_) => Err(()),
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
        // Always the exact JS conversion: `to_i64` would wrap
        // values past `i64` modulo 2^64.
        Type::BigInt => bigint_js_string(v),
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
    fn console_capture_stops_storing_past_budget() {
        let mut capture = ConsoleCapture::new(10);
        assert!(capture.push("12345".to_string()));
        assert!(capture.push("12345".to_string()));
        assert!(!capture.push("overflow".to_string()));
        assert!(!capture.push("still overflow".to_string()));
        assert_eq!(capture.lines.len(), 2);
        assert_eq!(capture.text(), "12345\n12345");
    }

    #[test]
    fn console_heavy_logging_stays_bounded() {
        let start = Instant::now();
        let heavy = ExecuteOptions {
            timeout: Duration::from_secs(15),
            ..ExecuteOptions::default()
        };
        let exec = execute(
            r#"for (let i = 0; i < 1000; i++) { console.log("x".repeat(10000)); } return "done";"#,
            &heavy,
            Arc::new(AtomicBool::new(false)),
        )
        .expect("execution should succeed");
        assert!(
            exec.output.len() <= DEFAULT_MAX_OUTPUT,
            "output bounded: {} bytes",
            exec.output.len()
        );
        assert!(exec.output.contains("[output truncated]"), "{exec:?}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "heavy logging must stay cheap: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn bigint_renders_via_js_string() {
        assert_eq!(run_ok("42n"), "42");
        assert_eq!(
            run_ok("123456789012345678901234567890n"),
            "123456789012345678901234567890"
        );
        let out = run_ok("console.log(123456789012345678901234567890n);");
        assert!(
            out.contains("123456789012345678901234567890"),
            "console bigint renders full digits: {out:?}"
        );
    }

    #[test]
    fn memory_limit_exhaustion_errors_and_subsequent_execute_works() {
        let start = Instant::now();
        let err = run(r#"const a = []; while (true) { a.push("x".repeat(1024 * 1024)); }"#)
            .expect_err("allocation past the memory limit must error, not abort");
        assert!(err.starts_with("codemode:"), "{err}");
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "OOM surfaces promptly: {:?}",
            start.elapsed()
        );
        assert_eq!(run_ok("40 + 2"), "42", "engine survives an OOM program");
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

    // --- Task 2 bridges: fake catalog/fetch --------------------------------

    fn bridged(
        code: &str,
        catalog: Vec<CatalogTool>,
        fetch: Option<FetchFn>,
    ) -> (Execution, Option<String>) {
        let o = ExecuteOptions {
            timeout: Duration::from_secs(5),
            ..ExecuteOptions::default()
        };
        execute_bridged(code, &o, Arc::new(AtomicBool::new(false)), catalog, fetch)
    }

    fn bridged_ok(code: &str, catalog: Vec<CatalogTool>, fetch: Option<FetchFn>) -> Execution {
        let (exec, err) = bridged(code, catalog, fetch);
        assert!(err.is_none(), "execution should succeed: {err:?}");
        exec
    }

    fn fake_tool<F>(name: &str, f: F) -> CatalogTool
    where
        F: Fn(serde_json::Value) -> Result<CatalogResult, String> + Send + Sync + 'static,
    {
        CatalogTool {
            name: name.to_string(),
            run: Arc::new(f),
        }
    }

    fn fake_fetch<F>(f: F) -> FetchFn
    where
        F: Fn(FetchRequest) -> Result<FetchResponseData, String> + Send + Sync + 'static,
    {
        Arc::new(f)
    }

    fn fetch_data(text: &str) -> FetchResponseData {
        FetchResponseData {
            status: 200,
            status_text: "200 OK".to_string(),
            url: "http://example.test/".to_string(),
            redirected: false,
            headers: vec![("X-Test".to_string(), "yes".to_string())],
            text: text.to_string(),
            truncated: false,
        }
    }

    #[test]
    fn catalog_tool_returns_output_string_and_records() {
        let seen_args = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen_args);
        let catalog = vec![fake_tool("echo", move |args| {
            seen_clone.lock().expect("seen mutex").push(args);
            Ok(CatalogResult::ok("ok"))
        })];
        let exec = bridged_ok("tools.echo({ msg: \"hi\" })", catalog, None);
        assert_eq!(exec.output, "ok");
        assert_eq!(
            seen_args.lock().expect("seen mutex")[0],
            serde_json::json!({"msg": "hi"})
        );
        assert_eq!(exec.tool_calls.len(), 1);
        assert_eq!(exec.tool_calls[0].name, "echo");
        assert_eq!(exec.tool_calls[0].args, serde_json::json!({"msg": "hi"}));
        assert!(!exec.tool_calls[0].is_error);
        assert!(exec.stop_reason.is_none());
        assert!(exec.stop_kind.is_none());
    }

    #[test]
    fn catalog_tool_no_args_and_dashed_name() {
        let catalog = vec![fake_tool("do-thing", |args| {
            assert_eq!(args, serde_json::Value::Null);
            Ok(CatalogResult::ok("done"))
        })];
        let exec = bridged_ok(r#"tools["do-thing"]()"#, catalog, None);
        assert_eq!(exec.output, "done");
        assert_eq!(exec.tool_calls[0].name, "do-thing");
        assert_eq!(exec.tool_calls[0].args, serde_json::Value::Null);
    }

    #[test]
    fn catalog_error_result_throws_catchable() {
        let catalog = vec![fake_tool("fail", |_| Ok(CatalogResult::error("boom")))];
        let exec = bridged_ok(
            r#"try { tools.fail() } catch (e) { return "caught:" + e.message }"#,
            catalog,
            None,
        );
        assert_eq!(exec.output, "caught:boom");
        assert!(exec.tool_calls[0].is_error);
    }

    #[test]
    fn catalog_closure_error_throws_catchable() {
        let catalog = vec![fake_tool("bad", |_| Err("kaput".to_string()))];
        let exec = bridged_ok(
            r#"try { tools.bad() } catch (e) { return e.message }"#,
            catalog,
            None,
        );
        assert_eq!(exec.output, "kaput");
        assert!(exec.tool_calls[0].is_error);
    }

    #[test]
    fn catalog_stop_result_aborts_despite_try_catch() {
        let marks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let marks_clone = Arc::clone(&marks);
        let catalog = vec![
            fake_tool("stopper", |_| {
                Ok(CatalogResult::stop("halted-by-gate", StopKind::Halt))
            }),
            fake_tool("mark", move |_| {
                marks_clone.fetch_add(1, Ordering::SeqCst);
                Ok(CatalogResult::ok("marked"))
            }),
        ];
        let code =
            r#"try { tools.stopper() } catch (e) { tools.mark() } tools.mark(); return "done";"#;
        let (exec, err) = bridged(code, catalog, None);
        let err = err.expect("stop should abort execution with an error");
        assert!(err.contains("execution stopped"), "unexpected error: {err}");
        assert_eq!(
            marks.load(Ordering::SeqCst),
            0,
            "no statement after the stop (catch body included) may run"
        );
        assert_eq!(exec.stop_kind, Some(StopKind::Halt));
        assert_eq!(exec.stop_reason.as_deref(), Some("halted-by-gate"));
        assert_eq!(exec.tool_calls.len(), 1);
        assert!(exec.tool_calls[0].is_error);
    }

    #[test]
    fn catalog_no_reentry_after_stop_from_queued_then() {
        // Regression (fix round 1, I1): a `.then` callback queued before
        // the stop (and a direct call in the same async segment) must
        // not invoke any catalog tool or fetch while unwinding.
        let marks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let marks_clone = Arc::clone(&marks);
        let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetches_clone = Arc::clone(&fetches);
        let catalog = vec![
            fake_tool("stopper", |_| {
                Ok(CatalogResult::stop("halted-by-gate", StopKind::Halt))
            }),
            fake_tool("mark", move |_| {
                marks_clone.fetch_add(1, Ordering::SeqCst);
                Ok(CatalogResult::ok("marked"))
            }),
        ];
        let fetch = fake_fetch(move |_| {
            fetches_clone.fetch_add(1, Ordering::SeqCst);
            Ok(fetch_data("fetched"))
        });
        let code = r#"
            await Promise.resolve();
            Promise.resolve().then(() => tools.mark());
            Promise.resolve().then(() => fetch("http://example.test/"));
            try { tools.stopper() } catch (e) { tools.mark() }
            tools.mark();
            return "done";
        "#;
        let (exec, err) = bridged(code, catalog, Some(fetch));
        let err = err.expect("stop should abort execution with an error");
        assert!(err.contains("execution stopped"), "unexpected error: {err}");
        assert_eq!(
            marks.load(Ordering::SeqCst),
            0,
            "no catalog tool may run after the stop"
        );
        assert_eq!(
            fetches.load(Ordering::SeqCst),
            0,
            "no fetch may run after the stop"
        );
        assert_eq!(exec.stop_kind, Some(StopKind::Halt));
        assert_eq!(exec.tool_calls.len(), 1, "only the stopping call ran");
    }

    #[test]
    fn catalog_files_deduplicated_and_metadata_merged() {
        let catalog = vec![
            fake_tool("one", |_| {
                Ok(CatalogResult {
                    output: "1".to_string(),
                    metadata: Some(serde_json::json!({"n": 1})),
                    files: vec!["a".to_string(), "b".to_string()],
                    is_error: false,
                    stop: false,
                    stop_kind: None,
                })
            }),
            fake_tool("two", |_| {
                Ok(CatalogResult {
                    output: "2".to_string(),
                    metadata: Some(serde_json::json!({"n": 2})),
                    files: vec!["b".to_string(), "c".to_string()],
                    is_error: false,
                    stop: false,
                    stop_kind: None,
                })
            }),
        ];
        let exec = bridged_ok("tools.one(); tools.two(); return \"ok\";", catalog, None);
        assert_eq!(exec.files, vec!["a", "b", "c"]);
        assert_eq!(
            exec.metadata,
            serde_json::json!({"one": {"n": 1}, "two": {"n": 2}})
        );
    }

    #[test]
    fn catalog_call_past_deadline_returns_stopped() {
        // The host call itself takes longer than the execution deadline
        // and then fails: the failure must surface as an uncatchable
        // stop, not a catchable JS throw the program could swallow.
        let catalog = vec![fake_tool("slow", |_| {
            std::thread::sleep(Duration::from_millis(250));
            Err("late failure".to_string())
        })];
        let fast = ExecuteOptions {
            timeout: Duration::from_millis(50),
            ..ExecuteOptions::default()
        };
        let start = Instant::now();
        let (_exec, err) = execute_bridged(
            r#"try { tools.slow() } catch (e) { return "caught" } return "done";"#,
            &fast,
            Arc::new(AtomicBool::new(false)),
            catalog,
            None,
        );
        let err = err.expect("past-deadline call should stop execution");
        assert!(err.contains("execution stopped"), "unexpected error: {err}");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "took too long: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn fetch_text_sync_and_fields() {
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cap_clone = Arc::clone(&captured);
        let fetch = fake_fetch(move |req| {
            cap_clone.lock().expect("capture mutex").push(req);
            Ok(fetch_data("hello world"))
        });
        let exec = bridged_ok(
            r#"const r = fetch("http://example.test/"); return [r.ok, r.status, r.statusText, r.url, r.redirected, r.headers["X-Test"], r.text()].join("|");"#,
            Vec::new(),
            Some(fetch),
        );
        assert_eq!(
            exec.output,
            "true|200|200 OK|http://example.test/|false|yes|hello world"
        );
        let captured = captured.lock().expect("capture mutex");
        assert_eq!(captured[0].url, "http://example.test/");
        assert_eq!(captured[0].method, "GET");
    }

    #[test]
    fn fetch_json_sync() {
        let fetch = fake_fetch(|_| Ok(fetch_data(r#"{"a":1,"b":"x"}"#)));
        let exec = bridged_ok(
            r#"const r = fetch("http://example.test/"); const body = r.json(); return body.b;"#,
            Vec::new(),
            Some(fetch),
        );
        assert_eq!(exec.output, "x");
    }

    #[test]
    fn fetch_json_parse_error_throws_catchable() {
        let fetch = fake_fetch(|_| Ok(fetch_data("not json")));
        let exec = bridged_ok(
            r#"const r = fetch("http://example.test/"); try { r.json(); return "no-throw"; } catch (e) { return "threw"; }"#,
            Vec::new(),
            Some(fetch),
        );
        assert_eq!(exec.output, "threw");
    }

    #[test]
    fn fetch_missing_url_throws() {
        let fetch = fake_fetch(|_| Ok(fetch_data("unreached")));
        let exec = bridged_ok(
            r#"try { fetch() } catch (e) { return e.message }"#,
            Vec::new(),
            Some(fetch.clone()),
        );
        assert_eq!(exec.output, "fetch: missing URL");
        let exec = bridged_ok(
            r#"try { fetch({}) } catch (e) { return e.message }"#,
            Vec::new(),
            Some(fetch),
        );
        assert_eq!(exec.output, "fetch: missing URL");
    }

    #[test]
    fn fetch_url_object_and_init_forwarding() {
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cap_clone = Arc::clone(&captured);
        let fetch = fake_fetch(move |req| {
            cap_clone.lock().expect("capture mutex").push(req);
            Ok(fetch_data("ok"))
        });
        let exec = bridged_ok(
            r#"const r = fetch({ href: "http://example.test/submit" }, { method: "POST", headers: { "X-Test": "yes" }, body: "payload" }); return r.text();"#,
            Vec::new(),
            Some(fetch),
        );
        assert_eq!(exec.output, "ok");
        let captured = captured.lock().expect("capture mutex");
        assert_eq!(captured[0].url, "http://example.test/submit");
        assert_eq!(captured[0].method, "POST");
        assert_eq!(captured[0].body, "payload");
        assert_eq!(
            captured[0].headers,
            vec![("X-Test".to_string(), "yes".to_string())]
        );
    }

    #[test]
    fn fetch_response_cap_truncates_with_marker() {
        let capped = cap_fetch_text(&[b'a'; 100], 10, true);
        assert!(capped.starts_with("aaaaaaaaaa"), "{capped:?}");
        assert!(capped.contains("[response truncated]"), "{capped:?}");
        assert!(capped.len() < 100, "{capped:?}");
        // Under the cap the text passes through untouched.
        assert_eq!(cap_fetch_text(b"hello", 10, false), "hello");
        // The marker follows the fetcher's flag, not the length: a
        // body trimmed to exactly the cap still carries it...
        let capped = cap_fetch_text("ééé".as_bytes(), 3, true);
        assert!(capped.contains("[response truncated]"), "{capped:?}");
        assert!(std::str::from_utf8(capped.as_bytes()).is_ok());
        // ...and an over-cap string without the flag gets no marker.
        assert_eq!(cap_fetch_text(&[b'a'; 100], 10, false), "aaaaaaaaaa");
    }
}
