//! Redis scripting support: the `EVAL` command.
//!
//! Runs a Lua script one-shot through the piccolo interpreter. Scripts see the
//! core stdlib only (`base`, `coroutine`, `math`, `string`, `table` — no I/O),
//! mirroring the sandbox Redis applies to its Lua engine, and are handed the
//! standard `KEYS` and `ARGV` tables plus a `redis` table exposing `call()` and
//! `pcall()` for executing Redis commands from within the script. The script's
//! return value is converted to a Redis reply the same way Redis converts Lua
//! return values (see `value_to_result`).
//!
//! `redis.call()` errors propagate as Lua runtime exceptions automatically.
//! `redis.pcall()` returns the same reply as `redis.call()`, but returns an
//! error as an `{err = ...}` table instead of raising it.
//!
//! A command that fails after it has written leaves part of its work in the
//! script's transaction, and nothing can undo just that part. So the script
//! fails once it finishes, even if it caught the error (with `redis.pcall()` or
//! Lua's `pcall()`), and its transaction is discarded. A command that fails
//! before writing anything leaves nothing behind, and the script carries on
//! and commits as in Redis.
//!
//! `redis.call()` doesn't block a thread on the store. It hands its command to
//! the loop driving the interpreter ([`drive_script`]) and suspends the script
//! as a pending piccolo [`Sequence`]. The loop leaves the interpreter, awaits
//! the command against the script's transaction, and resumes the script with
//! the reply. The interpreter is held across those awaits in a [`ScriptVm`],
//! which is what lets the op's future be `Send`. Each thread keeps one idle
//! interpreter for the next script, reset to its initial state after every
//! run (see [`Interpreter`]).

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use gc_arena::{Collect, Rootable};
use piccolo::compiler::{compile_chunk, parse_chunk, CompiledPrototype, StringInterner};
use piccolo::meta_ops::StringLib;
use piccolo::Error as PicError;
use piccolo::{
    BoxSequence, Callback, CallbackReturn, Closure, CompilerError, Context, Execution, Executor,
    Fuel, FunctionPrototype, Lua, Sequence, SequencePoll, Stack, StashedExecutor, StashedTable,
    Table, Value,
};
use sha1::{Digest, Sha1};

use crate::commands::dispatch_command;
use crate::common::op::{err_resp, wire_only_op, DbError, DbOp, DbResult, QueuedOp, WireOp};
use crate::common::registry::{Claim, WatchRegistry};
use crate::common::session::Session;
use crate::common::store::RedisStore;
use crate::resp::{downgrade_to_resp2, RespValue};
use kv::kv::{BoxFuture, Tx};

/// Global cache mapping SHA1 hex digests to their Lua script source.
/// Populated by EVAL, consulted by EVALSHA.
fn script_cache() -> &'static Mutex<HashMap<String, Bytes>> {
    static CACHE: OnceLock<Mutex<HashMap<String, Bytes>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn sha1_hex(data: &[u8]) -> String {
    let mut hasher = Sha1::new();
    hasher.update(data);
    let hash = hasher.finalize();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(hash.len() * 2);
    for b in hash {
        hex.push(HEX[usize::from(b >> 4)] as char);
        hex.push(HEX[usize::from(b & 0xf)] as char);
    }
    hex
}

/// Stores a script in the global cache, keyed by its SHA1 hex digest.
fn cache_script(script: &[u8]) -> String {
    let digest = sha1_hex(script);
    let mut cache = script_cache().lock().unwrap();
    cache
        .entry(digest.clone())
        .or_insert_with(|| Bytes::copy_from_slice(script));
    digest
}

/// Looks up a cached script by its SHA1 hex digest.
fn lookup_script(sha1: &str) -> Option<Bytes> {
    script_cache().lock().unwrap().get(sha1).cloned()
}

/// A script compiled to piccolo bytecode.
///
/// Unlike a [`piccolo::FunctionPrototype`], it holds no GC pointers: its
/// strings are `Arc<[u8]>`, so it is `Send + Sync` and one compiled copy can be
/// shared by every connection, whichever thread runs it. Each run converts it
/// into a new prototype inside the arena of the interpreter it runs on.
type CompiledScript = CompiledPrototype<Arc<[u8]>>;

/// Interns a script's strings as `Arc<[u8]>` while compiling it outside any
/// Lua arena, deduplicating repeated identifiers and literals.
#[derive(Default)]
struct SharedInterner(HashSet<Arc<[u8]>>);

impl StringInterner for SharedInterner {
    type String = Arc<[u8]>;

    fn intern(&mut self, s: &[u8]) -> Arc<[u8]> {
        if let Some(existing) = self.0.get(s) {
            return existing.clone();
        }
        let s: Arc<[u8]> = Arc::from(s);
        self.0.insert(s.clone());
        s
    }
}

/// Parses and compiles `source`, as [`Closure::load`] does, but into an
/// arena-independent [`CompiledScript`].
fn compile_script(source: &[u8]) -> Result<CompiledScript, CompilerError> {
    let mut interner = SharedInterner::default();
    let chunk = parse_chunk(source, &mut interner)?;
    Ok(compile_chunk(&chunk, &mut interner)?)
}

/// Approximate heap footprint of a compiled script, used to bound the cache.
fn compiled_size(script: &CompiledScript) -> usize {
    use std::mem::size_of;
    let strings: usize = script
        .constants
        .iter()
        .map(|c| match c {
            piccolo::Constant::String(s) => s.len(),
            _ => 0,
        })
        .sum();
    size_of::<CompiledScript>()
        + script.constants.len() * size_of::<piccolo::Constant<Arc<[u8]>>>()
        + strings
        + script.opcodes.len() * size_of::<piccolo::opcode::OpCode>()
        + script.opcode_line_numbers.len() * size_of::<(usize, piccolo::compiler::LineNumber)>()
        + script.upvalues.len() * size_of::<piccolo::types::UpValueDescriptor>()
        + script
            .prototypes
            .iter()
            .map(|p| compiled_size(p))
            .sum::<usize>()
}

/// Memory budget for compiled scripts. Far above what a real workload keeps
/// hot (BullMQ's 64 scripts compile to about 440 KiB, close to their source
/// size), while a client sending a stream of distinct scripts can't grow it
/// without bound.
const COMPILED_CACHE_BUDGET: usize = 16 * 1024 * 1024;

/// Compiled scripts keyed by the SHA1 hex digest of their source, holding at
/// most `budget` bytes (as estimated by [`compiled_size`]).
struct CompiledCache {
    entries: HashMap<String, (Arc<CompiledScript>, usize)>,
    bytes: usize,
    budget: usize,
}

impl CompiledCache {
    fn new(budget: usize) -> Self {
        Self {
            entries: HashMap::new(),
            bytes: 0,
            budget,
        }
    }

    fn get(&self, sha1: &str) -> Option<Arc<CompiledScript>> {
        self.entries.get(sha1).map(|(script, _)| script.clone())
    }

    /// Caches `script` under `sha1` and returns the cached copy. If another
    /// caller cached the same script first, that copy is kept and returned
    /// (both were compiled from the same source, so they are identical).
    ///
    /// Makes room by evicting arbitrary entries; a script too large for the
    /// whole budget is returned without being cached. Evicting only costs a
    /// recompile on the script's next run: a run holds its own `Arc`, so an
    /// entry evicted mid-run stays alive until that run ends.
    fn insert(&mut self, sha1: &str, script: Arc<CompiledScript>) -> Arc<CompiledScript> {
        if let Some((existing, _)) = self.entries.get(sha1) {
            return existing.clone();
        }
        let size = compiled_size(&script);
        if size > self.budget {
            return script;
        }
        while self.bytes + size > self.budget {
            let Some(victim) = self.entries.keys().next().cloned() else {
                break;
            };
            if let Some((_, freed)) = self.entries.remove(&victim) {
                self.bytes -= freed;
            }
        }
        self.bytes += size;
        self.entries.insert(sha1.to_owned(), (script.clone(), size));
        script
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }
}

/// The process-wide compiled-script cache, shared by every connection.
///
/// The lock is only held to look up or insert an entry: never while compiling,
/// and never while a script runs. A script can therefore run a nested `EVAL`
/// through `redis.call()` on the same thread without deadlocking, and
/// concurrent clients only contend for the duration of a map operation.
fn compiled_cache() -> &'static RwLock<CompiledCache> {
    static CACHE: OnceLock<RwLock<CompiledCache>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(CompiledCache::new(COMPILED_CACHE_BUDGET)))
}

/// Returns the compiled form of `source`, whose SHA1 hex digest is `sha1`,
/// compiling and caching it on first use. Compile errors are not cached.
fn compiled_script(sha1: &str, source: &[u8]) -> Result<Arc<CompiledScript>, CompilerError> {
    let cached = compiled_cache()
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(sha1);
    if let Some(script) = cached {
        return Ok(script);
    }
    // Compile without holding the lock. Connections racing on a script that
    // isn't cached yet may each compile it; `insert` keeps the first copy.
    let script = Arc::new(compile_script(source)?);
    Ok(compiled_cache()
        .write()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(sha1, script))
}

/// Approximate VM-instruction budget granted to the interpreter between
/// deadline checks.
const FUEL_PER_TICK: i32 = 1 << 20;

/// The context `redis.call()` needs, shared by the script's callbacks and the
/// loop driving the script.
struct ScriptContext {
    /// The command a `redis.call()` is waiting on, or its reply.
    call: Mutex<CallSlot>,
    /// The key-value store for creating new transactions.
    store: Arc<dyn RedisStore>,
    /// The watch registry for blocking commands.
    registry: Arc<WatchRegistry>,
    /// The current Redis DB number for key derivation.
    current_db: i32,
    /// Claims (`XREAD`, `BZPOP*`...) made by `redis.call()` commands issued
    /// inside the script. A script runs against a transaction that does not
    /// commit until after the Lua code finishes, so a claim must not be woken
    /// mid-script (the reader would wake up before the write is committed).
    /// These are woken by the post-commit `EvalWire::reply` instead.
    deferred_claims: Mutex<Vec<Claim>>,
    /// Public storage keys written by `redis.call()` so far.
    written_keys: Mutex<HashSet<String>>,
    /// The error of the first `redis.call()` or `redis.pcall()` that failed
    /// after it had written. Its partial writes can't be undone, so the
    /// script fails once it finishes and its transaction is discarded, even
    /// if the script caught the error.
    failed_after_write: Mutex<Option<String>>,
}

// SAFETY: ScriptContext contains no GC pointers.
// We implement Collect with NEEDS_TRACE = false to satisfy piccolo's requirements.
unsafe impl<'gc> Collect<'gc> for ScriptContext {
    const NEEDS_TRACE: bool = false;
}

/// Where a `redis.call()` and the loop driving the script meet.
#[derive(Default)]
enum CallSlot {
    #[default]
    Idle,
    /// A command the script is waiting on, for [`drive_script`] to run.
    Requested(QueuedOp),
    /// The reply to that command, for the waiting [`RedisCall`] to return.
    Replied(RespValue),
}

/// The [`ScriptContext`] of the script an interpreter is running, which its
/// `redis.call()` and `redis.pcall()` read. It is set only for the duration
/// of a run, so a reused interpreter never sees an earlier run's transaction.
#[derive(Default)]
struct CurrentScript(RefCell<Option<Arc<ScriptContext>>>);

impl CurrentScript {
    fn set(&self, script: Option<Arc<ScriptContext>>) {
        *self.0.borrow_mut() = script;
    }

    fn get<'gc>(&self, ctx: Context<'gc>) -> Result<Arc<ScriptContext>, PicError<'gc>> {
        self.0.borrow().clone().ok_or_else(|| {
            PicError::from(Value::String(
                ctx.intern(b"redis.call() called outside of a script".as_slice()),
            ))
        })
    }
}

// SAFETY: CurrentScript holds no GC pointers.
unsafe impl<'gc> Collect<'gc> for CurrentScript {
    const NEEDS_TRACE: bool = false;
}

/// A Lua interpreter with the stdlib and the Redis scripting API loaded,
/// reused by the scripts that run on one thread.
///
/// Building an interpreter costs far more than most scripts take to run
/// (piccolo compiles part of its `table` library from Lua source each time),
/// so each thread keeps one between runs. Scripts must still not see one
/// another: after every run, [`Interpreter::reset`] puts back every table the
/// interpreter started with (the globals, each library table, and their
/// metatables) exactly as they were, entry for entry, and drops everything a
/// script added. Nothing else a script can reach survives a run: `KEYS`,
/// `ARGV` and the script's closure are created per run, and the scripting
/// API reaches the run's transaction only through `current`, which is
/// cleared when the run ends.
struct Interpreter {
    lua: Lua,
    current: Rc<CurrentScript>,
    pristine: Vec<PristineTable>,
}

/// A table reachable from a fresh interpreter's globals, with private copies
/// of its entries and metatable as they were before any script ran.
struct PristineTable {
    live: StashedTable,
    /// The entries, keyed as in `live`, to look up keys a script may have
    /// added.
    entries: StashedTable,
    /// The same entries as a flat sequence `k1, v1, k2, v2, ...`, which
    /// reads faster than iterating `entries`.
    flat: StashedTable,
    /// How many entries `live` holds.
    len: usize,
    metatable: Option<StashedTable>,
}

thread_local! {
    /// This thread's idle interpreter. A script takes it for the length of
    /// its run, so a nested `EVAL` (through `redis.call()`) on the same
    /// thread finds none and builds its own.
    static IDLE_INTERPRETER: RefCell<Option<Interpreter>> = const { RefCell::new(None) };
}

impl Interpreter {
    /// Restores every table to its state before the first run and collects
    /// the run's garbage. Returns `false` if a table can't be restored, in
    /// which case the interpreter must not run another script.
    fn reset(&mut self) -> bool {
        let pristine = &self.pristine;
        let restored = self
            .lua
            .enter(|ctx| pristine.iter().all(|table| restore_table(ctx, table)));
        // Free what the run allocated now, as dropping a per-run interpreter
        // used to, instead of holding it until later runs allocate enough.
        self.lua.gc_collect();
        restored
    }
}

/// Copies every table reachable from the globals (and the string library
/// that string methods resolve through), following table keys, values and
/// metatables.
fn snapshot_tables<'gc>(ctx: Context<'gc>) -> Result<Vec<PristineTable>, PicError<'gc>> {
    let mut seen: Vec<Table<'gc>> = Vec::new();
    let mut pending = vec![ctx.globals(), ctx.singleton::<Rootable![StringLib<'_>]>().0];
    while let Some(table) = pending.pop() {
        if seen.contains(&table) {
            continue;
        }
        seen.push(table);
        pending.extend(table.metatable());
        for (key, value) in table.iter() {
            for v in [key, value] {
                if let Value::Table(t) = v {
                    pending.push(t);
                }
            }
        }
    }
    seen.into_iter()
        .map(|live| {
            let entries = Table::new(&ctx);
            let flat = Table::new(&ctx);
            let mut len = 0;
            for (key, value) in live.iter() {
                let at = 2 * len as i64;
                for (table, k, v) in [
                    (entries, key, value),
                    (flat, Value::Integer(at + 1), key),
                    (flat, Value::Integer(at + 2), value),
                ] {
                    table.set_raw(&ctx, k, v).map_err(|e| {
                        PicError::from(Value::String(ctx.intern(e.to_string().as_bytes())))
                    })?;
                }
                len += 1;
            }
            Ok(PristineTable {
                live: ctx.stash(live),
                entries: ctx.stash(entries),
                flat: ctx.stash(flat),
                len,
                metatable: live.metatable().map(|mt| ctx.stash(mt)),
            })
        })
        .collect()
}

/// Puts `table`'s live table back as it was snapshotted, writing only the
/// entries that differ.
fn restore_table<'gc>(ctx: Context<'gc>, table: &PristineTable) -> bool {
    let live = ctx.fetch(&table.live);
    let flat = ctx.fetch(&table.flat);
    let metatable = table.metatable.as_ref().map(|mt| ctx.fetch(mt));
    if live.metatable() != metatable {
        live.set_metatable(&ctx, metatable);
    }
    // Put back every original entry that was changed or removed.
    for i in 0..table.len as i64 {
        let key = flat.get_raw(Value::Integer(2 * i + 1));
        let value = flat.get_raw(Value::Integer(2 * i + 2));
        if !same_value(live.get_raw(key), value) && live.set_raw(&ctx, key, value).is_err() {
            return false;
        }
    }
    // `live` now holds every original entry, so it holds no others if it
    // holds as many as it started with.
    if live.iter().count() == table.len {
        return true;
    }
    let entries = ctx.fetch(&table.entries);
    let added: Vec<Value<'gc>> = live
        .iter()
        .filter(|(key, _)| entries.get_raw(*key).is_nil())
        .map(|(key, _)| key)
        .collect();
    added
        .into_iter()
        .all(|key| live.set_raw(&ctx, key, Value::Nil).is_ok())
}

/// Raw equality (`rawequal`), except that a NaN equals itself, so an
/// unchanged NaN entry isn't rewritten on every reset.
fn same_value<'gc>(a: Value<'gc>, b: Value<'gc>) -> bool {
    match (a, b) {
        (Value::Nil, Value::Nil) => true,
        (Value::Boolean(a), Value::Boolean(b)) => a == b,
        (Value::Integer(a), Value::Integer(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => a.to_bits() == b.to_bits(),
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Table(a), Value::Table(b)) => a == b,
        (Value::Function(a), Value::Function(b)) => a == b,
        (Value::Thread(a), Value::Thread(b)) => a == b,
        (Value::UserData(a), Value::UserData(b)) => a == b,
        _ => false,
    }
}

/// Converts a piccolo `Value` to a `Bytes` for use as a Redis command argument.
/// Returns `Err` if the value cannot be converted to a string.
fn value_to_bytes<'gc>(ctx: Context<'gc>, value: Value<'gc>) -> Result<Bytes, PicError<'gc>> {
    match value {
        Value::Nil => Ok(Bytes::new()),
        Value::Boolean(b) => Ok(Bytes::from(if b { "1" } else { "0" }.to_string())),
        Value::Integer(n) => Ok(Bytes::from(n.to_string())),
        Value::Number(f) => Ok(Bytes::from(f.to_string())),
        Value::String(s) => Ok(Bytes::copy_from_slice(s.as_bytes())),
        _ => Err(PicError::from(Value::String(ctx.intern(
            b"ERR redis.call() argument must be a string, number, boolean, or nil".as_slice(),
        )))),
    }
}

/// Converts a `RespValue` back to a piccolo `Value`.
/// Builds a Lua table with a single string field, i.e. `{ok = "..."}` or
/// `{err = "..."}`. This mirrors how Redis represents status and error replies
/// in the Lua sandbox so that `redis.call("TYPE", k)["ok"]` works.
fn reply_table<'gc>(ctx: Context<'gc>, key: &[u8], msg: &[u8]) -> Value<'gc> {
    let table = piccolo::Table::new(&ctx);
    let k = Value::from(ctx.intern(key));
    let v = Value::from(ctx.intern(msg));
    table.set_raw(&ctx, k, v).ok();
    Value::Table(table)
}

fn resp_to_piccolo<'gc>(ctx: Context<'gc>, resp: RespValue) -> Value<'gc> {
    match resp {
        RespValue::SimpleString(s) => reply_table(ctx, b"ok", s.as_ref()),
        RespValue::Error(msg) => reply_table(ctx, b"err", msg.as_ref()),
        RespValue::Integer(n) => Value::Integer(n),
        RespValue::BulkString(opt) => match opt {
            Some(b) => Value::from(ctx.intern(b.as_ref())),
            // Redis maps null bulk replies (`$-1`) to Lua `false`, not `nil`,
            // so arrays with missing fields (`HMGET`) keep their positions for
            // `ipairs`/`#` handling (e.g. BullMQ's getTimestamp).
            None => Value::from(false),
        },
        RespValue::Array(opt) => match opt {
            Some(items) => {
                let table = piccolo::Table::new(&ctx);
                for (i, item) in items.into_iter().enumerate() {
                    let key = Value::Integer(i as i64 + 1);
                    let value = resp_to_piccolo(ctx, item);
                    table.set_raw(&ctx, key, value).ok();
                }
                Value::Table(table)
            }
            None => Value::from(false),
        },
        // Scripts see RESP2 conversions (Redis does too, absent
        // `redis.setresp(3)`), so the RESP3 types are downgraded first.
        RespValue::Null
        | RespValue::Boolean(_)
        | RespValue::Double(_)
        | RespValue::Map(_)
        | RespValue::Set(_)
        | RespValue::Push(_)
        | RespValue::Pairs(_)
        | RespValue::NestedMap(_) => {
            let mut resp = resp;
            downgrade_to_resp2(&mut resp);
            resp_to_piccolo(ctx, resp)
        }
    }
}

/// The script's transaction as one `redis.call()` sees it, noting whether
/// the command writes anything. A command that fails after writing has left
/// part of its work in the transaction, which nothing can undo.
struct WriteWatch {
    inner: &'static dyn Tx,
    wrote: AtomicBool,
}

#[async_trait::async_trait]
impl Tx for WriteWatch {
    async fn get(&self, key: &[u8]) -> Result<kv::kv::Item, kv::kv::Error> {
        self.inner.get(key).await
    }

    fn set(&self, entry: kv::kv::Entry) -> Result<(), kv::kv::Error> {
        self.wrote.store(true, Ordering::Relaxed);
        self.inner.set(entry)
    }

    fn delete(&self, key: &[u8]) -> Result<(), kv::kv::Error> {
        self.wrote.store(true, Ordering::Relaxed);
        self.inner.delete(key)
    }

    async fn new_range_iterator(
        &self,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
    ) -> Result<Box<dyn kv::kv::KeyValueIterator>, kv::kv::Error> {
        self.inner.new_range_iterator(start, end).await
    }

    async fn new_range_iterator_rev(
        &self,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
    ) -> Result<Box<dyn kv::kv::KeyValueIterator>, kv::kv::Error> {
        self.inner.new_range_iterator_rev(start, end).await
    }

    async fn new_prefix_iterator(
        &self,
        prefix: &[u8],
    ) -> Result<Box<dyn kv::kv::KeyValueIterator>, kv::kv::Error> {
        self.inner.new_prefix_iterator(prefix).await
    }

    /// Never called: a command only borrows the transaction, and the script's
    /// transaction is committed by whoever began it.
    async fn commit(self: Box<Self>) -> Result<Option<kv::kv::WriteHandle>, kv::kv::Error> {
        unreachable!("a command run by a script cannot commit its transaction")
    }

    /// Never called, for the same reason as `commit`.
    fn discard(self: Box<Self>) {
        unreachable!("a command run by a script cannot discard its transaction")
    }

    fn now_millis(&self) -> i64 {
        self.inner.now_millis()
    }
}

/// Starts a `redis.call()` (or, `protected`, a `redis.pcall()`): parses and
/// dispatches the command, then suspends the script on a [`RedisCall`] until
/// [`drive_script`] has run it.
fn start_redis_call<'gc>(
    ctx: Context<'gc>,
    mut exec: Execution<'gc, '_>,
    mut stack: Stack<'gc, '_>,
    script_ctx: &Arc<ScriptContext>,
    protected: bool,
) -> Result<CallbackReturn<'gc>, PicError<'gc>> {
    match dispatch_redis_call(ctx, &mut stack, script_ctx) {
        Ok(cmd) => {
            *script_ctx.call.lock().unwrap() = CallSlot::Requested(cmd);
            // Return to `drive_script` as soon as the sequence is in place.
            exec.fuel().interrupt();
            Ok(CallbackReturn::Sequence(BoxSequence::new(
                &ctx,
                RedisCall {
                    script_ctx: script_ctx.clone(),
                    protected,
                },
            )))
        }
        Err(err) if protected => {
            // An argument that can't be converted leaves the call's
            // arguments on the stack, ahead of the return value.
            stack.clear();
            stack.push_back(reply_table(ctx, b"err", &error_message(err)));
            Ok(CallbackReturn::Return)
        }
        Err(err) => Err(err),
    }
}

/// The message of the `{err = ...}` table `redis.pcall()` returns for `err`.
fn error_message(err: PicError<'_>) -> Vec<u8> {
    match err {
        PicError::Lua(val) => match val.0 {
            Value::String(s) => s.as_bytes().to_vec(),
            other => other.display().to_string().into_bytes(),
        },
        PicError::Runtime(val) => val.0.to_string().into_bytes(),
    }
}

/// Parses a `redis.call()`'s arguments and dispatches the command, for the
/// script's DB.
fn dispatch_redis_call<'gc>(
    ctx: Context<'gc>,
    stack: &mut Stack<'gc, '_>,
    script_ctx: &ScriptContext,
) -> Result<QueuedOp, PicError<'gc>> {
    let argc = stack.len();
    if argc == 0 {
        return Err(PicError::from(Value::String(ctx.intern(
            b"ERR redis.call() requires at least one argument (the command name)".as_slice(),
        ))));
    }

    // Collect all arguments from the stack
    let mut args = Vec::with_capacity(argc);
    for i in 0..argc {
        let value = stack.get(i);
        args.push(value_to_bytes(ctx, value)?);
    }
    stack.clear();

    // Create a temporary session for key derivation
    let session = Session::new(script_ctx.store.clone(), script_ctx.registry.clone());
    // Note: We don't set current_db on the session because dispatch_command
    // will use it for key derivation, but we need to use the script's DB.

    // Dispatch the command - this is synchronous
    // Note: dispatch_command needs a mutable session, but we create a fresh one
    let mut session = session;
    session.switch_db(script_ctx.current_db);
    Ok(dispatch_command(&mut session, &args))
}

/// A script suspended in `redis.call()` or `redis.pcall()`, returning the
/// command's reply once [`drive_script`] has run it.
#[derive(Collect)]
#[collect(require_static)]
struct RedisCall {
    script_ctx: Arc<ScriptContext>,
    protected: bool,
}

impl<'gc> Sequence<'gc> for RedisCall {
    fn poll(
        self: Pin<&mut Self>,
        ctx: Context<'gc>,
        mut exec: Execution<'gc, '_>,
        mut stack: Stack<'gc, '_>,
    ) -> Result<SequencePoll<'gc>, PicError<'gc>> {
        let mut slot = self.script_ctx.call.lock().unwrap();
        let resp = match std::mem::take(&mut *slot) {
            CallSlot::Replied(resp) => resp,
            CallSlot::Requested(cmd) => {
                // Not run yet: hand control back to `drive_script` again.
                *slot = CallSlot::Requested(cmd);
                exec.fuel().interrupt();
                return Ok(SequencePoll::Pending);
            }
            CallSlot::Idle => {
                return Err(PicError::from(Value::String(
                    ctx.intern(b"redis.call() lost its command".as_slice()),
                )));
            }
        };
        drop(slot);

        // An error reply is raised as a Lua error, or returned by `pcall` as
        // an `{err = msg}` table.
        match resp {
            RespValue::Error(msg) if self.protected => {
                stack.push_back(reply_table(ctx, b"err", msg.as_ref()));
            }
            RespValue::Error(msg) => {
                return Err(PicError::from(Value::String(ctx.intern(msg.as_ref()))));
            }
            resp => stack.push_back(resp_to_piccolo(ctx, resp)),
        }
        Ok(SequencePoll::Return)
    }
}

/// Runs a command for a `redis.call()` against the script's transaction,
/// returning its reply.
///
/// Records the command's deferred claims, the keys it writes, and whether it
/// failed after writing, in `script_ctx`.
async fn run_redis_call(script_ctx: &ScriptContext, cmd: QueuedOp, tx: &dyn Tx) -> RespValue {
    // SAFETY: `WriteWatch` holds a `'static` transaction, as every `Tx` must
    // be. `tx` outlives the `WriteWatch`, which is dropped before this
    // function returns.
    let tx: &'static dyn Tx = unsafe { &*(tx as *const dyn Tx) };
    let watched = WriteWatch {
        inner: tx,
        wrote: AtomicBool::new(false),
    };
    let mut outcome = cmd.db_op.run(&watched).await;
    if let Err(err) = &outcome {
        if watched.wrote.load(Ordering::Relaxed) {
            script_ctx
                .failed_after_write
                .lock()
                .unwrap()
                .get_or_insert_with(|| err.to_string());
        }
    }

    // Push any claim the op made (XADD/ZADD waking a blocked reader) onto the
    // script's deferred list. Requesting a `WireOp::reply` here would wake the
    // reader before this EVAL's transaction commits, losing the entry. The
    // claims are woken by `EvalWire::reply` after the script transaction
    // commits.
    if let Ok(result) = &mut outcome {
        cmd.db_op.defer_claims(result, &script_ctx.deferred_claims);
    }
    // Note what the command writes, whatever its outcome, so that committing
    // the script's transaction invalidates any `WATCH` on those keys. `KEYS`
    // is no guide: a script can write keys it didn't declare.
    if cmd.is_mutating {
        let mut written = script_ctx.written_keys.lock().unwrap();
        written.extend(cmd.keys.into_iter().flatten());
        // A nested `EVAL` only knows its keys now that it has run.
        written.extend(cmd.db_op.written_keys());
    }
    cmd.wire_op.reply(outcome)
}

/// Wall-clock limit for a single script run, mirroring Redis's default
/// `lua-time-limit`.
const MAX_EXECUTION_TIME: Duration = Duration::from_secs(5);

/// The owned Lua return value of a script, shaped like a Redis reply.
#[derive(Debug, Clone, PartialEq, Eq)]
enum EvalResult {
    Nil,
    Integer(i64),
    Bulk(Vec<u8>),
    /// A status reply, produced by `redis.status_reply(...)` or a `{ok = ...}`
    /// table.
    Status(Vec<u8>),
    /// An error reply, produced by `redis.error_reply(...)` or a `{err = ...}`
    /// table.
    Err(Vec<u8>),
    Array(Vec<EvalResult>),
}

fn debug_fmt(r: &EvalResult) -> String {
    match r {
        EvalResult::Nil => "nil".to_string(),
        EvalResult::Integer(i) => format!("int({i})"),
        EvalResult::Bulk(b) => format!("bulk({})", String::from_utf8_lossy(b)),
        EvalResult::Status(s) => format!("status({})", String::from_utf8_lossy(s)),
        EvalResult::Err(e) => format!("err({})", String::from_utf8_lossy(e)),
        EvalResult::Array(v) => {
            let mut out = String::from("[");
            for (i, item) in v.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&debug_fmt(item));
            }
            out.push(']');
            out
        }
    }
}

/// `EVAL script numkeys [key ...] [arg ...]`.
pub fn eval(
    script: Bytes,
    keys: Vec<Bytes>,
    argv: Vec<Bytes>,
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    current_db: i32,
) -> QueuedOp {
    // Cache the script by its SHA1 digest so EVALSHA can find it later.
    let sha1 = cache_script(&script);

    QueuedOp {
        db_op: Box::new(EvalOp {
            script,
            sha1,
            keys,
            argv,
            store,
            registry,
            current_db,
            written_keys: Mutex::default(),
        }),
        wire_op: Box::new(EvalWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: None,
    }
}

/// `EVALSHA sha1 numkeys [key ...] [arg ...]`.
pub fn evalsha(
    sha1_hex: Bytes,
    keys: Vec<Bytes>,
    argv: Vec<Bytes>,
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    current_db: i32,
) -> QueuedOp {
    let sha1_str = String::from_utf8_lossy(&sha1_hex).to_string();
    match lookup_script(&sha1_str) {
        Some(script) => {
            // Script found in cache — execute it like EVAL.
            QueuedOp {
                db_op: Box::new(EvalOp {
                    script,
                    sha1: sha1_str,
                    keys,
                    argv,
                    store,
                    registry,
                    current_db,
                    written_keys: Mutex::default(),
                }),
                wire_op: Box::new(EvalWire),
                is_mutating: true,
                allowed_in_tx: true,
                abort_in_tx: false,
                keys: None,
            }
        }
        None => {
            // Script not cached — return NOSCRIPT error (Redis convention).
            QueuedOp {
                db_op: Box::new(NoscriptOp),
                wire_op: Box::new(NoscriptWire),
                is_mutating: false,
                allowed_in_tx: true,
                abort_in_tx: false,
                keys: None,
            }
        }
    }
}

/// `SCRIPT LOAD script`: compiles `source` without running it and caches it,
/// so `EVALSHA` can run it by the SHA1 hex digest this replies.
///
/// The script is compiled and cached when the command is dispatched, as
/// `EVAL` caches its script, so an `EVALSHA` queued after it in the same
/// `MULTI` finds it. A compile error replies the error `EVAL` gives and
/// caches nothing. Inside `MULTI` that error discards the transaction, as a
/// compile error in `EVAL` does.
pub fn script_load(source: Bytes) -> QueuedOp {
    let sha1 = sha1_hex(&source);
    match compiled_script(&sha1, &source) {
        Ok(_) => {
            cache_script(&source);
            let reply = RespValue::BulkString(Some(Bytes::from(sha1)));
            wire_only_op(Box::new(ReplyWire(reply)), true)
        }
        Err(err) => QueuedOp {
            db_op: Box::new(FailOp(format!(
                "Error compiling script (new script): {err}"
            ))),
            wire_op: Box::new(ErrWire),
            is_mutating: false,
            allowed_in_tx: true,
            abort_in_tx: false,
            keys: None,
        },
    }
}

/// `SCRIPT EXISTS sha1 [sha1 ...]`: replies `1` or `0` for each digest,
/// according to whether its script is cached.
pub fn script_exists(sha1s: Vec<Bytes>) -> QueuedOp {
    wire_only_op(Box::new(ScriptExistsWire { sha1s }), true)
}

/// `SCRIPT FLUSH [ASYNC|SYNC]`: empties the script cache and the
/// compiled-script cache. Both modes flush synchronously.
pub fn script_flush() -> QueuedOp {
    wire_only_op(Box::new(ScriptFlushWire), true)
}

/// Replies a reply fixed when the command was dispatched.
struct ReplyWire(RespValue);

impl WireOp for ReplyWire {
    fn reply(&self, _result: Result<DbResult, DbError>) -> RespValue {
        self.0.clone()
    }
}

/// Fails with an error found when the command was dispatched.
struct FailOp(String);

impl DbOp for FailOp {
    fn run<'a>(&'a self, _tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async { Err(DbError::Redis(self.0.clone())) })
    }
}

struct ErrWire;

impl WireOp for ErrWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Err(err) => err_resp(&err),
            Ok(_) => RespValue::Error(Bytes::from_static(b"ERR internal error")),
        }
    }
}

struct ScriptExistsWire {
    sha1s: Vec<Bytes>,
}

impl WireOp for ScriptExistsWire {
    fn reply(&self, _result: Result<DbResult, DbError>) -> RespValue {
        let cache = script_cache().lock().unwrap();
        RespValue::Array(Some(
            self.sha1s
                .iter()
                .map(|sha1| {
                    let found = std::str::from_utf8(sha1).is_ok_and(|s| cache.contains_key(s));
                    RespValue::Integer(i64::from(found))
                })
                .collect(),
        ))
    }
}

/// Flushes at reply time, so inside `MULTI` the flush happens at `EXEC`.
struct ScriptFlushWire;

impl WireOp for ScriptFlushWire {
    fn reply(&self, _result: Result<DbResult, DbError>) -> RespValue {
        script_cache().lock().unwrap().clear();
        compiled_cache()
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        RespValue::SimpleString(Bytes::from_static(b"OK"))
    }
}

struct NoscriptOp;

impl DbOp for NoscriptOp {
    fn run<'a>(&'a self, _tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async {
            Err(DbError::Redis(
                "NOSCRIPT No matching script. Use EVAL.".into(),
            ))
        })
    }
}

struct NoscriptWire;

impl WireOp for NoscriptWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Err(DbError::Redis(msg)) => RespValue::Error(Bytes::from(msg)),
            Err(_) => RespValue::Error(Bytes::from_static(b"ERR NOSCRIPT internal error")),
            Ok(_) => unreachable!(),
        }
    }
}

/// The boxed outcome of an `EVAL`: the script's Lua reply plus any deferred
/// waiter claims its `redis.call()` commands made. Delivered to [`EvalWire`]
/// only after the transaction commits, at which point the claims are woken.
struct EvalOutcome {
    result: EvalResult,
    claims: Vec<Claim>,
}

struct EvalOp {
    script: Bytes,
    /// The SHA1 hex digest of `script`, worked out once when the command is
    /// parsed rather than on every run.
    sha1: String,
    keys: Vec<Bytes>,
    argv: Vec<Bytes>,
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    current_db: i32,
    /// Keys written by the last run of the script.
    written_keys: Mutex<HashSet<String>>,
}

impl DbOp for EvalOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let keys = self.keys.clone();
        let argv = self.argv.clone();
        let sha1 = self.sha1.clone();
        let hint = String::from_utf8_lossy(&self.script[..self.script.len().min(48)])
            .replace('\n', " ")
            .to_string();
        Box::pin(async move {
            tracing::debug!(
                %sha1,
                hints = %hint,
                keys = keys.len(),
                argv = argv.len(),
                "eval script",
            );
            let result = run_script(self, &sha1, tx).await;
            match &result {
                Ok((r, _)) => tracing::debug!(%sha1, reply = %debug_fmt(r), "eval ok"),
                Err(e) => tracing::warn!(%sha1, error = %e, "eval failed"),
            }
            let (result, claims) = result?;
            let result: DbResult = Box::new(EvalOutcome { result, claims });
            Ok(result)
        })
    }

    fn written_keys(&self) -> Vec<String> {
        self.written_keys.lock().unwrap().iter().cloned().collect()
    }

    /// The script's transaction failed to commit: return each deferred claim
    /// to the front of its queue so no blocked client is left waiting forever.
    fn release_claims(&self, result: &DbResult) {
        if let Some(outcome) = result.downcast_ref::<EvalOutcome>() {
            for claim in &outcome.claims {
                self.registry.release_front(claim);
            }
        }
    }
}

struct EvalWire;

impl WireOp for EvalWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(result) => match result.downcast::<EvalOutcome>() {
                Ok(outcome) => {
                    // Post-commit: the script's transaction has landed, so any
                    // XADD/ZADD wake is now safe to deliver.
                    for claim in &outcome.claims {
                        claim.wake();
                    }
                    result_reply(&outcome.result)
                }
                Err(_) => RespValue::Error(Bytes::from_static(b"ERR internal error")),
            },
            Err(err) => err_resp(&err),
        }
    }
}

/// Builds an interpreter with the core stdlib and the Redis scripting
/// API: the `redis` table (`call`, `pcall`, `error_reply`,
/// `status_reply`), the Lua 5.1 `tonumber` and `unpack` globals, and the
/// `cmsgpack` and `cjson` tables. `redis.call()` and `redis.pcall()` run
/// against the [`ScriptContext`] that `current` holds during a run.
fn new_interpreter() -> Result<Interpreter, piccolo::ExternError> {
    let mut lua = Lua::core();
    let current = Rc::new(CurrentScript::default());
    let pristine = lua.try_enter(|ctx| {
        // Create the redis table with call() and pcall()
        let redis_table = piccolo::Table::new(&ctx);

        // Create the call function
        let call_fn = Callback::from_fn_with(&ctx, current.clone(), |current, ctx, exec, stack| {
            start_redis_call(ctx, exec, stack, &current.get(ctx)?, false)
        });
        let call_key = Value::from(ctx.intern(b"call"));
        redis_table
            .set_raw(&ctx, call_key, call_fn.into())
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;

        // Create the pcall function. Unlike Lua's own `pcall`, it returns just
        // the reply, as `call` does; an error is returned as `{err = msg}`
        // instead of being raised.
        let pcall_fn =
            Callback::from_fn_with(&ctx, current.clone(), |current, ctx, exec, stack| {
                start_redis_call(ctx, exec, stack, &current.get(ctx)?, true)
            });
        let pcall_key = Value::from(ctx.intern(b"pcall"));
        redis_table
            .set_raw(&ctx, pcall_key, pcall_fn.into())
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;

        // redis.error_reply(msg) -> a Lua table {err = msg} that becomes an
        // error reply when returned from a script.
        let error_reply_fn = Callback::from_fn(&ctx, |ctx, _exec, mut stack| {
            let msg = match stack.get(0) {
                Value::String(s) => s.as_bytes().to_vec(),
                Value::Integer(n) => n.to_string().into_bytes(),
                Value::Number(f) => f.to_string().into_bytes(),
                Value::Nil => Vec::new(),
                other => other.display().to_string().into_bytes(),
            };
            stack.clear();
            stack.push_back(reply_table(ctx, b"err", &msg));
            Ok(CallbackReturn::Return)
        });
        let error_reply_key = Value::from(ctx.intern(b"error_reply"));
        redis_table
            .set_raw(&ctx, error_reply_key, error_reply_fn.into())
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;

        // redis.status_reply(msg) -> a Lua table {ok = msg} that becomes a
        // status reply when returned from a script.
        let status_reply_fn = Callback::from_fn(&ctx, |ctx, _exec, mut stack| {
            let msg = match stack.get(0) {
                Value::String(s) => s.as_bytes().to_vec(),
                Value::Integer(n) => n.to_string().into_bytes(),
                Value::Number(f) => f.to_string().into_bytes(),
                Value::Nil => Vec::new(),
                other => other.display().to_string().into_bytes(),
            };
            stack.clear();
            stack.push_back(reply_table(ctx, b"ok", &msg));
            Ok(CallbackReturn::Return)
        });
        let status_reply_key = Value::from(ctx.intern(b"status_reply"));
        redis_table
            .set_raw(&ctx, status_reply_key, status_reply_fn.into())
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;

        ctx.set_global("redis", redis_table);

        // Add `tonumber` — piccolo's core stdlib omits it, but Redis/Lua scripts
        // rely on it heavily (e.g. `tonumber(ARGV[1])`).
        let tonumber_fn = Callback::from_fn(&ctx, |ctx, _exec, mut stack| {
            if stack.is_empty() {
                return Err(PicError::from(Value::String(
                    ctx.intern(b"bad argument #1 to 'tonumber' (value expected)"),
                )));
            }
            let val: Value = stack.consume(ctx)?;
            match val {
                Value::Integer(n) => {
                    stack.push_back(Value::Integer(n));
                }
                Value::Number(n) => {
                    stack.push_back(Value::Number(n));
                }
                Value::String(s) => {
                    let s = s.as_bytes();
                    // Skip leading/trailing whitespace
                    let mut start = 0;
                    while start < s.len() && s[start].is_ascii_whitespace() {
                        start += 1;
                    }
                    let mut end = s.len();
                    while end > start && s[end - 1].is_ascii_whitespace() {
                        end -= 1;
                    }
                    let s = &s[start..end];
                    // Handle optional sign
                    let (neg, s) = if s.first() == Some(&b'-') {
                        (true, &s[1..])
                    } else if s.first() == Some(&b'+') {
                        (false, &s[1..])
                    } else {
                        (false, s)
                    };
                    if let Ok(s) = std::str::from_utf8(s) {
                        if let Ok(n) = s.parse::<i64>() {
                            stack.push_back(Value::Integer(if neg { -n } else { n }));
                        } else if let Ok(n) = s.parse::<f64>() {
                            let n = if neg { -n } else { n };
                            stack.push_back(Value::Number(n));
                        } else {
                            stack.push_back(Value::Nil);
                        }
                    } else {
                        stack.push_back(Value::Nil);
                    }
                }
                // Booleans (e.g. the `false` an absent HMGET field becomes)
                // and every other type convert to nil, as in Lua 5.1.
                _ => {
                    stack.push_back(Value::Nil);
                }
            }
            Ok(CallbackReturn::Return)
        });
        ctx.set_global("tonumber", Value::from(tonumber_fn));

        // Add `unpack` as a top-level global (alias for table.unpack).
        // Lua 5.1 had `unpack` as a global; Lua 5.2+ moved it to table.unpack.
        // BullMQ scripts and many Redis scripts use the bare `unpack` form.
        let table_val = ctx.get_global_value("table");
        let unpack_fn = match table_val {
            Value::Table(table) => {
                let unpack_key = Value::from(ctx.intern(b"unpack"));
                table.get_raw(unpack_key)
            }
            _ => Value::Nil,
        };
        ctx.set_global("unpack", unpack_fn);

        // Add `cmsgpack` table with `unpack` (MessagePack decoder).
        // BullMQ uses cmsgpack.unpack(ARGV[n]) to deserialize job options.
        let cmsgpack_table = piccolo::Table::new(&ctx);
        let cmsgpack_unpack_fn = Callback::from_fn(&ctx, |ctx, _exec, mut stack| {
            let data: Value = stack.consume(ctx)?;
            match data {
                Value::Nil => {
                    stack.push_back(Value::Nil);
                    Ok(CallbackReturn::Return)
                }
                Value::String(s) => {
                    let bytes = s.as_bytes();
                    let decoded = msgpack_to_lua(ctx, bytes)?;
                    stack.push_back(decoded);
                    Ok(CallbackReturn::Return)
                }
                _ => {
                    // Non-string input: try to_string it first
                    let s = data.display().to_string();
                    let bytes = s.into_bytes();
                    let decoded = msgpack_to_lua(ctx, &bytes)?;
                    stack.push_back(decoded);
                    Ok(CallbackReturn::Return)
                }
            }
        });
        cmsgpack_table
            .set_raw(
                &ctx,
                Value::from(ctx.intern(b"unpack")),
                cmsgpack_unpack_fn.into(),
            )
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;
        ctx.set_global("cmsgpack", cmsgpack_table);

        // Add `cjson` table with `encode` (JSON encoder).
        // BullMQ uses cjson.encode(opts) and cjson.encode(parent) in job scripts.
        let cjson_table = piccolo::Table::new(&ctx);
        let cjson_encode_fn = Callback::from_fn(&ctx, |ctx, _exec, mut stack| {
            let val: Value = stack.consume(ctx)?;
            let json = piccolo_to_json(ctx, val)?;
            let json_str = serde_json::to_string(&json)
                .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;
            stack.push_back(Value::String(ctx.intern(json_str.as_bytes())));
            Ok(CallbackReturn::Return)
        });
        cjson_table
            .set_raw(
                &ctx,
                Value::from(ctx.intern(b"encode")),
                cjson_encode_fn.into(),
            )
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;

        // `cjson.decode` — JSON decoder, a companion to `cjson.encode`.
        // BullMQ's moveToFinished/finished paths call cjson.decode(parent) to
        // recover the parent's id/queueKey when a job completes.
        let cjson_decode_fn = Callback::from_fn(&ctx, |ctx, _exec, mut stack| {
            let val: Value = stack.consume(ctx)?;
            let json_str = match val {
                Value::Nil => {
                    stack.push_back(Value::Nil);
                    return Ok(CallbackReturn::Return);
                }
                Value::String(s) => String::from_utf8_lossy(s.as_bytes()).to_string(),
                other => other.display().to_string(),
            };
            let json: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| {
                PicError::from(Value::String(
                    ctx.intern(format!("cjson.decode: {}", e).as_bytes()),
                ))
            })?;
            let decoded = json_to_lua(ctx, json)?;
            stack.push_back(decoded);
            Ok(CallbackReturn::Return)
        });
        cjson_table
            .set_raw(
                &ctx,
                Value::from(ctx.intern(b"decode")),
                cjson_decode_fn.into(),
            )
            .map_err(|e| PicError::from(Value::String(ctx.intern(e.to_string().as_bytes()))))?;
        ctx.set_global("cjson", cjson_table);

        snapshot_tables(ctx)
    })?;
    Ok(Interpreter {
        lua,
        current,
        pristine,
    })
}

/// Runs `script` once and converts its return value to [`EvalResult`], mapping
/// compile and runtime failures to the messages Redis emits.
///
/// Returns the script's reply plus any `XADD`/`ZADD` claims it made. A claim
/// must only be woken after the transaction that ran this script commits, so
/// the caller (`[`EvalOp`]`/`[`EvalWire`]`) accepts the claims and wakes them
/// from its post-commit reply.
///
/// The `op`'s store, registry and DB are used to create the `redis.call()` /
/// `redis.pcall()` functions available to the script, whose commands run
/// against `tx`. The keys those calls write are left in `op.written_keys`.
async fn run_script(
    op: &EvalOp,
    sha1: &str,
    tx: &dyn Tx,
) -> Result<(EvalResult, Vec<Claim>), DbError> {
    let EvalOp {
        script,
        sha1: _,
        keys,
        argv,
        store,
        registry,
        current_db,
        written_keys,
    } = op;
    // Compile the script, or reuse its cached compiled form. A failure here
    // is a syntax error, distinct from a runtime error.
    let compiled = compiled_script(sha1, script)
        .map_err(|err| DbError::Redis(format!("Error compiling script (new script): {err}")))?;
    // Create the script context for redis.call() support
    let script_ctx = Arc::new(ScriptContext {
        call: Mutex::default(),
        store: store.clone(),
        registry: registry.clone(),
        current_db: *current_db,
        deferred_claims: Mutex::new(Vec::new()),
        written_keys: Mutex::default(),
        failed_after_write: Mutex::default(),
    });

    let mut vm = load_script(&compiled, keys, argv, &script_ctx)?;
    let outcome = drive_script(&mut vm, &script_ctx, tx).await;
    // Undo whatever the script changed before the next script runs, on
    // whichever thread the script finished on. An interpreter that can't be
    // restored is dropped rather than reused; one another script put back
    // first is kept instead of this one.
    vm.finish();

    // Replaces whatever an earlier attempt at this transaction recorded. A
    // failed script's writes count too: inside `EXEC` they still commit.
    *written_keys.lock().unwrap() = std::mem::take(&mut *script_ctx.written_keys.lock().unwrap());

    let failed_after_write = script_ctx.failed_after_write.lock().unwrap().take();
    match outcome {
        Ok(result) if failed_after_write.is_none() => {
            // The script succeeded; hand its deferred claims to the caller so
            // they can be woken once the containing transaction commits.
            let claims = std::mem::take(&mut *script_ctx.deferred_claims.lock().unwrap());
            Ok((result, claims))
        }
        Ok(_) => {
            // A command failed after it had written, and the script caught the
            // error. Its partial writes are in the transaction, so the script
            // fails and the transaction is discarded; its claims go back as
            // below.
            let claims = std::mem::take(&mut *script_ctx.deferred_claims.lock().unwrap());
            for claim in &claims {
                registry.release_front(claim);
            }
            Err(DbError::Redis(format!(
                "Error running script (new script): a command failed after it had written, \
                 so the script was discarded: {}",
                failed_after_write.unwrap_or_default()
            )))
        }
        Err(err) => {
            // The script failed; any XADD/ZADD claims made before the failure
            // must go back to the front of their queues — the reader gets nil
            // and re-issues, avoiding a lost wake.
            let claims = std::mem::take(&mut *script_ctx.deferred_claims.lock().unwrap());
            for claim in &claims {
                registry.release_front(claim);
            }
            Err(DbError::Redis(format!(
                "Error running script (new script): {err}"
            )))
        }
    }
}

/// Renders the message of a [`piccolo::ExternError`] without piccolo's
/// `lua error:` / `runtime error:` prefixes.
fn static_error_message(err: &piccolo::ExternError) -> String {
    match err {
        piccolo::ExternError::Lua(e) => e.to_string(),
        piccolo::ExternError::Runtime(e) => e.to_string(),
    }
}

/// Takes this thread's idle interpreter, or builds one, and loads the
/// compiled script into it with this run's `KEYS` and `ARGV`, ready for
/// [`drive_script`] to run.
///
/// Fails with a [`DbError`] if the script can't be loaded (a compile error)
/// or no interpreter can be built. A runtime error while setting up the run
/// is left in the returned [`ScriptVm`], which then has no executor, so that
/// the interpreter is still reset and put back.
///
/// Kept apart from the async `run_script` so that no piccolo value but the
/// returned [`ScriptVm`] is held across its awaits.
fn load_script(
    compiled: &CompiledScript,
    keys: &[Bytes],
    argv: &[Bytes],
    script_ctx: &Arc<ScriptContext>,
) -> Result<ScriptVm, DbError> {
    let mut interpreter = match IDLE_INTERPRETER.with(|idle| idle.borrow_mut().take()) {
        Some(interpreter) => interpreter,
        None => new_interpreter().map_err(|err| {
            DbError::Redis(format!(
                "Error running script (new script): {}",
                static_error_message(&err)
            ))
        })?,
    };

    // Bind the compiled code into the interpreter's arena, with the globals
    // table as `_ENV` as `Closure::load` does, stashing the closure so it
    // survives the arena exit.
    let closure = interpreter.lua.try_enter(|ctx| {
        let proto = FunctionPrototype::from_compiled_map_strings(
            &ctx,
            ctx.intern(b"<anonymous>"),
            compiled,
            |s| ctx.intern(s),
        );
        Ok(ctx.stash(Closure::new(&ctx, proto, Some(ctx.globals()))?))
    });
    let closure = match closure {
        Ok(closure) => closure,
        Err(err) => {
            // Nothing ran: the interpreter is as it was, so keep it.
            ScriptVm {
                interpreter,
                executor: None,
                setup_error: None,
            }
            .finish();
            return Err(DbError::Redis(format!(
                "Error compiling script (new script): {}",
                static_error_message(&err)
            )));
        }
    };

    interpreter.current.set(Some(script_ctx.clone()));
    let setup = interpreter.lua.try_enter(|ctx| {
        let closure = ctx.fetch(&closure);
        let keys_table = table_from_slice(ctx, keys)?;
        let argv_table = table_from_slice(ctx, argv)?;
        ctx.set_global("KEYS", keys_table);
        ctx.set_global("ARGV", argv_table);
        Ok(ctx.stash(Executor::start(ctx, closure.into(), ())))
    });
    let (executor, setup_error) = match setup {
        Ok(executor) => (Some(executor), None),
        Err(err) => (None, Some(static_error_message(&err))),
    };
    Ok(ScriptVm {
        interpreter,
        executor,
        setup_error,
    })
}

/// A script's interpreter, with the executor running the script.
///
/// Held by `EvalOp::run`'s future across the awaits of `redis.call()`, so
/// the script may finish on another thread than it started on.
struct ScriptVm {
    interpreter: Interpreter,
    /// The executor running the script, or `None` if setting up the run
    /// failed with `setup_error`.
    executor: Option<StashedExecutor>,
    setup_error: Option<String>,
}

// SAFETY: `Lua`, its stash handles and the `Interpreter` around them are
// `!Send` because they share state that isn't thread-safe: the GC arena's
// pointers, the stash handles' `Weak` into the arena's roots, the `Rc`s
// piccolo's stdlib captures (`math`'s RNG, `string.gmatch`'s state), and the
// `Rc<CurrentScript>` the scripting API's callbacks capture. All of it is
// reachable only through this struct: the callbacks live in the arena, and
// the interpreter is taken out of its thread's `IDLE_INTERPRETER` before it
// is put in a `ScriptVm`, and only put back (on whichever thread finishes
// the script) once the `ScriptVm` is consumed. No other handle into this
// arena outlives the `try_enter` calls in `load_script` and `drive_script`.
// So moving a `ScriptVm` moves every owner of that state at once, and using
// it takes `&mut`, so it is never used from two threads at a time.
unsafe impl Send for ScriptVm {}

impl ScriptVm {
    /// Runs the script until it finishes, uses up `fuel`, or waits on a
    /// `redis.call()`. Returns whether it has finished.
    fn step(&mut self, fuel: &mut Fuel) -> Result<bool, String> {
        let Some(executor) = &self.executor else {
            return Ok(true);
        };
        self.interpreter
            .lua
            .try_enter(|ctx| {
                ctx.fetch(executor).step(ctx, fuel).map_err(|e| {
                    PicError::from(Value::String(ctx.intern(e.to_string().as_bytes())))
                })
            })
            .map_err(|err| static_error_message(&err))
    }

    /// The finished script's reply.
    fn result(&mut self) -> Result<EvalResult, String> {
        let Some(executor) = &self.executor else {
            return Err(self.setup_error.take().unwrap_or_default());
        };
        self.interpreter
            .lua
            .try_enter(|ctx| match ctx.fetch(executor).take_result::<Value>(ctx) {
                Ok(Ok(value)) => value_to_result(ctx, value),
                Ok(Err(err)) => Err(err),
                Err(_) => Err(PicError::from(Value::String(
                    ctx.intern(b"Script did not return a value".as_slice()),
                ))),
            })
            .map_err(|err| static_error_message(&err))
    }

    /// Ends the run: detaches the interpreter from the script, resets it, and
    /// makes it this thread's idle interpreter unless the thread already has
    /// one or it can't be reset.
    fn finish(self) {
        let ScriptVm {
            mut interpreter,
            executor,
            setup_error: _,
        } = self;
        interpreter.current.set(None);
        drop(executor);
        if interpreter.reset() {
            IDLE_INTERPRETER.with(|idle| {
                idle.borrow_mut().get_or_insert(interpreter);
            });
        }
    }
}

/// Runs the script in `vm` to completion, running each `redis.call()`'s
/// command against `tx` as the script asks for it, and enforcing a wall-clock
/// deadline. Fails with the message of the error that stopped the script.
async fn drive_script(
    vm: &mut ScriptVm,
    script_ctx: &ScriptContext,
    tx: &dyn Tx,
) -> Result<EvalResult, String> {
    let deadline = Instant::now() + MAX_EXECUTION_TIME;
    let mut fuel = Fuel::with(FUEL_PER_TICK);
    loop {
        if vm.step(&mut fuel)? {
            break;
        }
        let requested = {
            let mut slot = script_ctx.call.lock().unwrap();
            match std::mem::take(&mut *slot) {
                CallSlot::Requested(cmd) => Some(cmd),
                other => {
                    *slot = other;
                    None
                }
            }
        };
        if let Some(cmd) = requested {
            let reply = run_redis_call(script_ctx, cmd, tx).await;
            *script_ctx.call.lock().unwrap() = CallSlot::Replied(reply);
            fuel.clear_interrupt();
        }
        if Instant::now() >= deadline {
            return Err("Script exceeded its execution time limit".to_string());
        }
        fuel.refill(FUEL_PER_TICK, FUEL_PER_TICK);
    }
    vm.result()
}

/// Builds a Lua array table (indices 1..n) from the given byte slices.
fn table_from_slice<'gc>(
    ctx: Context<'gc>,
    values: &[Bytes],
) -> Result<piccolo::Table<'gc>, PicError<'gc>> {
    let table = piccolo::Table::new(&ctx);
    for (i, value) in values.iter().enumerate() {
        let key = Value::Integer(i as i64 + 1);
        let value = Value::from(ctx.intern(value.as_ref()));
        table
            .set_raw(&ctx, key, value)
            .map_err(|err| PicError::from(Value::String(ctx.intern(err.to_string().as_bytes()))))?;
    }
    Ok(table)
}

/// Decodes a MessagePack binary payload into a piccolo Lua value.
fn msgpack_to_lua<'gc>(ctx: Context<'gc>, data: &[u8]) -> Result<Value<'gc>, PicError<'gc>> {
    let val = rmpv::decode::read_value(&mut std::io::Cursor::new(data)).map_err(|e| {
        PicError::from(Value::String(
            ctx.intern(format!("cmsgpack.unpack: {}", e).as_bytes()),
        ))
    })?;

    mp_value_to_lua(ctx, val)
}

fn mp_value_to_lua<'gc>(ctx: Context<'gc>, val: rmpv::Value) -> Result<Value<'gc>, PicError<'gc>> {
    match val {
        rmpv::Value::Nil => Ok(Value::Nil),
        rmpv::Value::Boolean(b) => Ok(Value::Boolean(b)),
        rmpv::Value::Integer(i) => {
            let n = i.as_i64().unwrap_or(0);
            Ok(Value::Integer(n))
        }
        rmpv::Value::F32(f) => Ok(Value::Number(f as f64)),
        rmpv::Value::F64(f) => Ok(Value::Number(f)),
        rmpv::Value::String(s) => {
            let bytes = s.into_bytes();
            Ok(Value::from(ctx.intern(&bytes)))
        }
        rmpv::Value::Binary(b) => Ok(Value::from(ctx.intern(&b))),
        rmpv::Value::Array(arr) => {
            let table = piccolo::Table::new(&ctx);
            for (i, item) in arr.into_iter().enumerate() {
                let key = Value::Integer(i as i64 + 1);
                let value = mp_value_to_lua(ctx, item)?;
                table.set_raw(&ctx, key, value).map_err(|e| {
                    PicError::from(Value::String(ctx.intern(e.to_string().as_bytes())))
                })?;
            }
            Ok(Value::Table(table))
        }
        rmpv::Value::Map(map) => {
            let table = piccolo::Table::new(&ctx);
            for (k, v) in map {
                let key = mp_value_to_lua(ctx, k)?;
                let value = mp_value_to_lua(ctx, v)?;
                table.set_raw(&ctx, key, value).map_err(|e| {
                    PicError::from(Value::String(ctx.intern(e.to_string().as_bytes())))
                })?;
            }
            Ok(Value::Table(table))
        }
        rmpv::Value::Ext(_, _) => {
            // MessagePack extension types — return raw binary as a fallback
            Ok(Value::Nil)
        }
    }
}

/// Converts a piccolo `Value` to a `serde_json::Value` for `cjson.encode`.
/// Tables with contiguous integer keys 1..n are encoded as JSON arrays;
/// all other tables are encoded as JSON objects.
fn piccolo_to_json<'gc>(
    _ctx: Context<'gc>,
    val: Value<'gc>,
) -> Result<serde_json::Value, PicError<'gc>> {
    match val {
        Value::Nil => Ok(serde_json::Value::Null),
        Value::Boolean(b) => Ok(serde_json::Value::Bool(b)),
        Value::Integer(n) => Ok(serde_json::Value::Number(n.into())),
        Value::Number(n) => {
            let num = serde_json::Number::from_f64(n).unwrap_or(serde_json::Number::from(0));
            Ok(serde_json::Value::Number(num))
        }
        Value::String(s) => Ok(serde_json::Value::String(
            String::from_utf8_lossy(s.as_bytes()).to_string(),
        )),
        Value::Table(table) => {
            let len = table.length();
            if len > 0 {
                // Check if it's a sequential array (keys 1..len all present)
                let mut arr = Vec::with_capacity(len as usize);
                for i in 1..=len {
                    let v = table.get_raw(Value::Integer(i));
                    arr.push(piccolo_to_json(_ctx, v)?);
                }
                Ok(serde_json::Value::Array(arr))
            } else {
                // Object with string keys
                let mut map = serde_json::Map::new();
                let mut key = Value::Nil;
                while let piccolo::table::NextValue::Found { key: k, value: v } = table.next(key) {
                    let json_val = piccolo_to_json(_ctx, v)?;
                    match k {
                        Value::String(s) => {
                            map.insert(String::from_utf8_lossy(s.as_bytes()).to_string(), json_val);
                        }
                        Value::Integer(n) => {
                            map.insert(n.to_string(), json_val);
                        }
                        _ => {
                            let key_str = k.display().to_string();
                            map.insert(key_str, json_val);
                        }
                    }
                    key = k;
                }
                Ok(serde_json::Value::Object(map))
            }
        }
        _ => Ok(serde_json::Value::Null),
    }
}

/// Converts a `serde_json::Value` to a piccolo Lua value for `cjson.decode`,
/// mirroring `msgpack_to_lua`. JSON objects become Lua tables with string keys,
/// arrays become Lua sequence tables.
fn json_to_lua<'gc>(
    ctx: Context<'gc>,
    json: serde_json::Value,
) -> Result<Value<'gc>, PicError<'gc>> {
    match json {
        serde_json::Value::Null => Ok(Value::Nil),
        serde_json::Value::Bool(b) => Ok(Value::Boolean(b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Ok(Value::Number(f))
            } else {
                Ok(Value::Number(0.0))
            }
        }
        serde_json::Value::String(s) => Ok(Value::from(ctx.intern(s.as_bytes()))),
        serde_json::Value::Array(arr) => {
            let table = piccolo::Table::new(&ctx);
            for (i, item) in arr.into_iter().enumerate() {
                let key = Value::Integer(i as i64 + 1);
                let value = json_to_lua(ctx, item)?;
                table.set_raw(&ctx, key, value).map_err(|e| {
                    PicError::from(Value::String(ctx.intern(e.to_string().as_bytes())))
                })?;
            }
            Ok(Value::Table(table))
        }
        serde_json::Value::Object(map) => {
            let table = piccolo::Table::new(&ctx);
            for (k, v) in map {
                let value = json_to_lua(ctx, v)?;
                table
                    .set_raw(&ctx, Value::from(ctx.intern(k.as_bytes())), value)
                    .map_err(|e| {
                        PicError::from(Value::String(ctx.intern(e.to_string().as_bytes())))
                    })?;
            }
            Ok(Value::Table(table))
        }
    }
}
/// Converts a Lua return value to [`EvalResult`] following Redis's reply rules:
/// nil -> null, booleans -> 0/1 integers, numbers -> integers, strings -> bulk,
/// sequential tables -> arrays (hash part -> array of interleaved value/key).
fn value_to_result<'gc>(ctx: Context<'gc>, value: Value<'gc>) -> Result<EvalResult, PicError<'gc>> {
    match value {
        Value::Nil => Ok(EvalResult::Nil),
        Value::Boolean(b) => Ok(if b {
            EvalResult::Integer(1)
        } else {
            EvalResult::Nil
        }),
        Value::Integer(n) => Ok(EvalResult::Integer(n)),
        Value::Number(f) => Ok(EvalResult::Integer(f as i64)),
        Value::String(s) => Ok(EvalResult::Bulk(s.as_bytes().to_vec())),
        Value::Table(t) => table_to_result(ctx, t),
        _ => Err(PicError::from(Value::String(ctx.intern(
            b"Script returned an unsupported value type".as_slice(),
        )))),
    }
}

/// Extracts a byte slice from a value used as an `ok`/`err` reply payload.
fn reply_payload<'gc>(ctx: Context<'gc>, value: Value<'gc>) -> Result<Vec<u8>, PicError<'gc>> {
    match value {
        Value::String(s) => Ok(s.as_bytes().to_vec()),
        Value::Integer(n) => Ok(n.to_string().into_bytes()),
        Value::Number(f) => Ok(f.to_string().into_bytes()),
        Value::Boolean(b) => Ok((if b { "true" } else { "false" }).to_string().into_bytes()),
        _ => Err(PicError::from(Value::String(
            ctx.intern(b"table has no integer keys".as_slice()),
        ))),
    }
}

/// Converts a Lua table to [`EvalResult`]. A table carrying an `ok` or `err`
/// string field represents a status or error reply (produced by
/// `redis.status_reply`/`redis.error_reply`). Otherwise a non-empty sequence is
/// converted element-wise and a hash-only table is converted to an array of
/// interleaved value, key pairs, mirroring Redis.
fn table_to_result<'gc>(
    ctx: Context<'gc>,
    table: piccolo::Table<'gc>,
) -> Result<EvalResult, PicError<'gc>> {
    // `{err = "..."}` / `{ok = "..."}` reply tables.
    let err_val = table.get_value(ctx, "err");
    if !matches!(err_val, Value::Nil) {
        return Ok(EvalResult::Err(reply_payload(ctx, err_val)?));
    }
    let ok_val = table.get_value(ctx, "ok");
    if !matches!(ok_val, Value::Nil) {
        return Ok(EvalResult::Status(reply_payload(ctx, ok_val)?));
    }

    let len = table.length();
    if len > 0 {
        let mut items = Vec::with_capacity(len as usize);
        for i in 1..=len {
            items.push(value_to_result(ctx, table.get_value(ctx, i))?);
        }
        Ok(EvalResult::Array(items))
    } else {
        let mut items = Vec::new();
        let mut key = Value::Nil;
        while let piccolo::table::NextValue::Found { key: k, value: v } = table.next(key) {
            items.push(value_to_result(ctx, v)?);
            items.push(value_to_result(ctx, k)?);
            key = k;
        }
        Ok(EvalResult::Array(items))
    }
}

/// Renders a converted [`EvalResult`] into its RESP reply.
fn result_reply(result: &EvalResult) -> RespValue {
    match result {
        EvalResult::Nil => RespValue::BulkString(None),
        EvalResult::Integer(n) => RespValue::Integer(*n),
        EvalResult::Bulk(b) => RespValue::BulkString(Some(Bytes::copy_from_slice(b))),
        EvalResult::Status(msg) => RespValue::SimpleString(Bytes::copy_from_slice(msg)),
        EvalResult::Err(msg) => RespValue::Error(Bytes::copy_from_slice(msg)),
        EvalResult::Array(items) => {
            RespValue::Array(Some(items.iter().map(result_reply).collect()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::test_session;
    use kv::kv::TxIsolation;

    /// Runs an op through its own transaction and renders the reply.
    async fn exec(op: QueuedOp) -> RespValue {
        let session = test_session();
        let store = session.store();
        let tx = store
            .begin(op.is_mutating, TxIsolation::Snapshot)
            .await
            .expect("tx");
        let outcome = op.db_op.run(&*tx).await;
        if op.is_mutating {
            tx.commit().await.expect("commit");
        }
        op.wire_op.reply(outcome)
    }

    fn eval_op(script: &str, keys: &[&str], argv: &[&str]) -> QueuedOp {
        let session = test_session();
        eval(
            Bytes::copy_from_slice(script.as_bytes()),
            keys.iter()
                .map(|k| Bytes::copy_from_slice(k.as_bytes()))
                .collect(),
            argv.iter()
                .map(|a| Bytes::copy_from_slice(a.as_bytes()))
                .collect(),
            session.store(),
            session.registry(),
            session.current_db(),
        )
    }

    fn expect_integer(reply: &RespValue) -> i64 {
        match reply {
            RespValue::Integer(n) => *n,
            other => panic!("expected integer, got {other:?}"),
        }
    }

    fn expect_bulk(reply: &RespValue) -> Option<Bytes> {
        match reply {
            RespValue::BulkString(b) => b.clone(),
            other => panic!("expected bulk string, got {other:?}"),
        }
    }

    fn expect_array(reply: &RespValue) -> Vec<RespValue> {
        match reply {
            RespValue::Array(Some(items)) => items.clone(),
            other => panic!("expected array, got {other:?}"),
        }
    }

    fn expect_error_contains(reply: &RespValue, needle: &str) {
        match reply {
            RespValue::Error(msg) => {
                assert!(
                    String::from_utf8_lossy(msg).contains(needle),
                    "error {msg:?} missing {needle:?}"
                )
            }
            other => panic!("expected error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn returns_integer() {
        let reply = exec(eval_op("return 1", &[], &[])).await;
        assert_eq!(expect_integer(&reply), 1);

        let reply = exec(eval_op("return -5", &[], &[])).await;
        assert_eq!(expect_integer(&reply), -5);
    }

    #[tokio::test]
    async fn returns_boolean_as_integer() {
        let reply = exec(eval_op("return true", &[], &[])).await;
        assert_eq!(expect_integer(&reply), 1);

        // Redis ≥6 maps Lua `false` replies to the null bulk string.
        let reply = exec(eval_op("return false", &[], &[])).await;
        assert_eq!(expect_bulk(&reply), None);
    }

    #[tokio::test]
    async fn returns_string() {
        let reply = exec(eval_op("return 'hello'", &[], &[])).await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"hello".as_slice()));
    }

    #[tokio::test]
    async fn returns_nil() {
        let reply = exec(eval_op("return nil", &[], &[])).await;
        assert_eq!(expect_bulk(&reply), None);
    }

    #[tokio::test]
    async fn truncates_float_to_integer() {
        let reply = exec(eval_op("return 3.7", &[], &[])).await;
        assert_eq!(expect_integer(&reply), 3);
    }

    #[tokio::test]
    async fn returns_array() {
        let reply = exec(eval_op("return {1,2,3}", &[], &[])).await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 3);
        for (i, item) in items.iter().enumerate() {
            assert_eq!(expect_integer(item), i as i64 + 1);
        }
    }

    #[tokio::test]
    async fn returns_nested_array() {
        let reply = exec(eval_op("return {1,{2,3}}", &[], &[])).await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 2);
        assert_eq!(expect_integer(&items[0]), 1);
        let nested = expect_array(&items[1]);
        assert_eq!(expect_integer(&nested[0]), 2);
        assert_eq!(expect_integer(&nested[1]), 3);
    }

    #[tokio::test]
    async fn returns_empty_table() {
        let reply = exec(eval_op("return {}", &[], &[])).await;
        assert_eq!(expect_array(&reply), Vec::new());
    }

    #[tokio::test]
    async fn returns_hash_table_pairs() {
        let reply = exec(eval_op("return {a=1}", &[], &[])).await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 2);
        assert_eq!(expect_integer(&items[0]), 1);
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"a".as_slice()));
    }

    #[tokio::test]
    async fn script_sees_keys_and_argv() {
        let reply = exec(eval_op(
            "return KEYS[1] .. ':' .. ARGV[1] .. ':' .. #KEYS .. ':' .. #ARGV",
            &["k1", "k2"],
            &["a1", "a2", "a3"],
        ))
        .await;
        assert_eq!(
            expect_bulk(&reply).as_deref(),
            Some(b"k1:a1:2:3".as_slice())
        );
    }

    #[tokio::test]
    async fn script_has_no_io_library() {
        let reply = exec(eval_op("return io", &[], &[])).await;
        assert_eq!(expect_bulk(&reply), None);
    }

    #[tokio::test]
    async fn string_method_call_resolves_through_string_library() {
        // `s:sub(n)` is `string.sub(s, n)` in Lua; Inngest's queue scripts rely on it.
        let reply = exec(eval_op("local s = 'abc:-'; return s:sub(-2)", &[], &[])).await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b":-".as_slice()));

        let reply = exec(eval_op("return ('abc'):len()", &[], &[])).await;
        assert_eq!(expect_integer(&reply), 3);
    }

    #[tokio::test]
    async fn string_method_call_survives_overwriting_string_global() {
        // Method lookup must not depend on the `string` global, which scripts can reassign.
        let reply = exec(eval_op("string = nil; return ('abc'):upper()", &[], &[])).await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"ABC".as_slice()));
    }

    #[tokio::test]
    async fn ends_with_helper_from_queue_scripts_runs() {
        // The exact shape of the helper that made Inngest's enqueue script fail at boot.
        let script = r#"
            local function ends_with(str, ending)
               return ending == "" or str:sub(-#ending) == ending
            end
            local function exists_without_ending(str, ending)
               return str ~= "" and str ~= nil and ends_with(str, ending) == false
            end
            if exists_without_ending(KEYS[1], ":-") then return 1 end
            return 0
        "#;
        let reply = exec(eval_op(script, &["{queue}:normalize:-"], &[])).await;
        assert_eq!(expect_integer(&reply), 0);
        let reply = exec(eval_op(script, &["{queue}:normalize"], &[])).await;
        assert_eq!(expect_integer(&reply), 1);
    }

    #[tokio::test]
    async fn runtime_error_replies_with_message() {
        let reply = exec(eval_op("error('boom')", &[], &[])).await;
        expect_error_contains(&reply, "Error running script (new script): boom");
    }

    #[tokio::test]
    async fn compile_error_replies_with_message() {
        let reply = exec(eval_op("this is not lua", &[], &[])).await;
        expect_error_contains(&reply, "Error compiling script (new script):");
    }

    #[tokio::test]
    async fn unsupported_return_type_errors() {
        let reply = exec(eval_op("return function() end", &[], &[])).await;
        expect_error_contains(&reply, "unsupported value type");
    }

    #[tokio::test]
    async fn redis_call_set_and_get() {
        let reply = exec(eval_op(
            "redis.call('SET', 'testkey', 'testval'); return redis.call('GET', 'testkey')",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"testval".as_slice()));
    }

    #[tokio::test]
    async fn implicit_vararg_arg_table_from_lua_5_1() {
        // Redis embeds Lua 5.1, where a vararg function whose body never uses `...` gets an
        // implicit `arg` table. This is the exact helper from Inngest's lease scavenger script.
        let script = r#"
            local function call(command, ...)
               return redis.call(command, unpack(arg))
            end
            call("ZADD", KEYS[1], 10, "a", 20, "b", 30, "c")
            return call("ZCOUNT", KEYS[1], "-inf", 25)
        "#;
        let reply = exec(eval_op(script, &["{acct}:leases"], &[])).await;
        assert_eq!(expect_integer(&reply), 2);

        let reply = exec(eval_op(
            "local function f(...) return {arg.n, unpack(arg)} end return f(10, 20, 30)",
            &[],
            &[],
        ))
        .await;
        let got: Vec<_> = expect_array(&reply).iter().map(expect_integer).collect();
        assert_eq!(got, vec![3, 10, 20, 30]);
    }

    #[tokio::test]
    async fn tonumber_of_non_numeric_types_is_nil() {
        let reply = exec(eval_op(
            "return {tostring(tonumber(false)), tostring(tonumber(true)), tostring(tonumber({})), tostring(tonumber('abc'))}",
            &[],
            &[],
        ))
        .await;
        let got: Vec<_> = expect_array(&reply)
            .iter()
            .map(|v| expect_bulk(v).unwrap())
            .collect();
        assert_eq!(got, vec![Bytes::from("nil"); 4]);
    }

    /// An absent HMGET field arrives in Lua as `false`; BullMQ's scheduler
    /// scripts rely on `tonumber` of it being nil to skip their `every` branch.
    #[tokio::test]
    async fn tonumber_of_absent_hmget_field_is_falsy() {
        let reply = exec(eval_op(
            "local r = redis.call('HMGET', 'nokey', 'every'); if tonumber(r[1]) then return 1 end; return 0",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_integer(&reply), 0);
    }

    #[tokio::test]
    async fn tonumber_keeps_fractional_part_of_numbers() {
        let reply = exec(eval_op(
            "return {tostring(tonumber(2.5)), tostring(tonumber(-2.5)), tostring(tonumber(0.75) * 100), tostring(tonumber('2.5')), tostring(tonumber(7))}",
            &[],
            &[],
        ))
        .await;
        let got: Vec<_> = expect_array(&reply)
            .iter()
            .map(|v| String::from_utf8(expect_bulk(v).unwrap().to_vec()).unwrap())
            .collect();
        assert_eq!(got, ["2.5", "-2.5", "75", "2.5", "7"]);
    }

    #[tokio::test]
    async fn redis_call_returns_integer() {
        let reply = exec(eval_op(
            "redis.call('SET', 'counter', '10'); return redis.call('INCR', 'counter')",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_integer(&reply), 11);
    }

    #[tokio::test]
    async fn redis_call_returns_nil_for_missing_key() {
        let reply = exec(eval_op("return redis.call('GET', 'nonexistent')", &[], &[])).await;
        assert_eq!(expect_bulk(&reply), None);
    }

    #[tokio::test]
    async fn redis_call_with_multiple_args() {
        let reply = exec(eval_op(
            "redis.call('SET', 'key1', 'val1'); redis.call('SET', 'key2', 'val2'); return {redis.call('GET', 'key1'), redis.call('GET', 'key2')}",
            &[],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 2);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"val1".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"val2".as_slice()));
    }

    #[tokio::test]
    async fn redis_call_error_propagates() {
        let reply = exec(eval_op("redis.call('ECHO')", &[], &[])).await;
        expect_error_contains(&reply, "ERR wrong number of arguments");
    }

    #[tokio::test]
    async fn redis_pcall_catches_error() {
        let reply = exec(eval_op(
            "local ok, err = pcall(redis.call, 'ECHO'); return {ok, err}",
            &[],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        // pcall failure yields Lua `false`, which Redis ≥6 replies as null bulk.
        assert_eq!(expect_bulk(&items[0]), None);
        // Error message should be present
    }

    #[tokio::test]
    async fn redis_call_with_lua_arguments() {
        let reply = exec(eval_op(
            "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('GET', KEYS[1])",
            &["mykey"],
            &["myvalue"],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"myvalue".as_slice()));
    }

    #[tokio::test]
    async fn string_match_captures_group_after_last_colon() {
        let reply = exec(eval_op(
            "return string.match('bull:job:123', '.*:(.*)')",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"123".as_slice()));
    }

    #[tokio::test]
    async fn string_match_anchored_and_classes() {
        let reply = exec(eval_op(
            "return string.match('abc123def', '^%a+%d+')",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"abc123".as_slice()));
    }

    #[tokio::test]
    async fn string_match_single_value_when_no_captures() {
        let reply = exec(eval_op(
            "return string.match('hello world', 'o w')",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"o w".as_slice()));
    }

    #[tokio::test]
    async fn string_match_escaped_literal_dot() {
        let reply = exec(eval_op("return string.match('a.b', 'a%.b')", &[], &[])).await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"a.b".as_slice()));

        // `.` unescaped matches any char, so it also matches a.b.
        let reply = exec(eval_op("return string.match('axb', 'a.b')", &[], &[])).await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"axb".as_slice()));
    }

    #[tokio::test]
    async fn string_match_empty_quantifier_and_optional() {
        // `?` makes the preceding class optional.
        let reply = exec(eval_op("return string.match('color', 'colou?r')", &[], &[])).await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"color".as_slice()));

        let reply = exec(eval_op(
            "return string.match('colour', 'colou?r')",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"colour".as_slice()));

        // A string without the optional-u of "color"/"colour" does not match.
        let reply = exec(eval_op("return string.match('colr', 'colou?r')", &[], &[])).await;
        assert_eq!(expect_bulk(&reply), None);
    }

    #[tokio::test]
    async fn string_match_no_match_returns_nil() {
        let reply = exec(eval_op("return string.match('foo', 'bar')", &[], &[])).await;
        assert_eq!(expect_bulk(&reply), None);
    }

    #[tokio::test]
    async fn string_match_multiple_captures() {
        let reply = exec(eval_op(
            "local a, b = string.match('12:34', '(%d+):(%d+)'); return {a, b}",
            &[],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 2);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"12".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"34".as_slice()));
    }

    #[tokio::test]
    async fn cjson_decode_object_returns_string_keyed_table() {
        let reply = exec(eval_op(
            "local o = cjson.decode('{\"id\":\"a1\",\"queueKey\":\"bull:q\"}'); return {o['id'], o['queueKey']}",
            &[],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 2);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"a1".as_slice()));
        assert_eq!(
            expect_bulk(&items[1]).as_deref(),
            Some(b"bull:q".as_slice())
        );
    }

    #[tokio::test]
    async fn cjson_decode_array() {
        let reply = exec(eval_op(
            "local a = cjson.decode('[1,2,3]'); return {a[1], a[2], a[3]}",
            &[],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 3);
        assert_eq!(expect_integer(&items[0]), 1);
        assert_eq!(expect_integer(&items[1]), 2);
        assert_eq!(expect_integer(&items[2]), 3);
    }

    #[tokio::test]
    async fn redis_type_call_ok_index() {
        let reply = exec(eval_op(
            "redis.call('SET', KEYS[1], 'x'); local t = redis.call('TYPE', KEYS[1])['ok']; return t",
            &["mykey"],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"string".as_slice()));
    }

    #[tokio::test]
    async fn redis_node_type_ok_index() {
        let reply = exec(eval_op(
            "local t = redis.call('TYPE', KEYS[1])['ok']; return t",
            &["doesnotexist"],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"none".as_slice()));
    }

    #[tokio::test]
    async fn redis_status_reply_returns_status() {
        let reply = exec(eval_op(
            "return redis.status_reply('everything ok')",
            &[],
            &[],
        ))
        .await;
        match reply {
            RespValue::SimpleString(s) => {
                assert_eq!(s.as_ref(), b"everything ok");
            }
            other => panic!("expected simple string, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn redis_error_reply_returns_error() {
        let reply = exec(eval_op(
            "return redis.error_reply('something bad')",
            &[],
            &[],
        ))
        .await;
        match reply {
            RespValue::Error(s) => {
                assert_eq!(s.as_ref(), b"something bad");
            }
            other => panic!("expected error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn redis_error_reply_used_inside_script_propagates() {
        let reply = exec(eval_op(
            "local ok, e = pcall(function() return redis.error_reply('nope') end); return e and e['err'] or 'no-err'",
            &[],
            &[],
        ))
        .await;
        // error_reply just builds a table; it does not raise. The table's err
        // field should be accessible.
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"nope".as_slice()));
    }

    #[tokio::test]
    async fn redis_call_lrange_from_script() {
        let op = eval_op(
            "redis.call('RPUSH', KEYS[1], 'a', 'b', 'c'); return redis.call('LRANGE', KEYS[1], 0, 2)",
            &["mylist"],
            &[],
        );
        let reply = exec(op).await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 3);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"a".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"b".as_slice()));
        assert_eq!(expect_bulk(&items[2]).as_deref(), Some(b"c".as_slice()));
    }

    #[tokio::test]
    async fn redis_call_lrange_string_args_from_script() {
        let op = eval_op(
            "redis.call('RPUSH', KEYS[1], 'a', 'b', 'c'); local k = KEYS[1]; local start = ARGV[1]; local stop = ARGV[2]; return redis.call('LRANGE', k, start, stop)",
            &["mylist"],
            &["0", "1"],
        );
        let reply = exec(op).await;
        let items = expect_array(&reply);
        assert_eq!(items.len(), 2);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"a".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"b".as_slice()));
    }

    // Scripts see RESP2 conversions of replies that are RESP3 types on the
    // wire (RFC 0002, section 5): maps as flat tables, doubles as strings,
    // sets as arrays.
    #[tokio::test]
    async fn redis_call_sees_resp2_shapes_of_resp3_replies() {
        let op = eval_op(
            "redis.call('HSET', 'h', 'f', 'v'); \
             redis.call('SADD', 's', 'm'); \
             redis.call('ZADD', 'z', '1.5', 'a'); \
             return {redis.call('HGETALL', 'h'), redis.call('SMEMBERS', 's'), \
                     redis.call('ZSCORE', 'z', 'a'), redis.call('ZRANGE', 'z', 0, -1, 'WITHSCORES'), \
                     redis.call('ZSCORE', 'z', 'nope')}",
            &[],
            &[],
        );
        let reply = exec(op).await;
        let items = expect_array(&reply);
        let bulks = |v: &RespValue| -> Vec<Vec<u8>> {
            expect_array(v)
                .iter()
                .map(|b| expect_bulk(b).expect("bulk").to_vec())
                .collect()
        };
        assert_eq!(bulks(&items[0]), vec![b"f".to_vec(), b"v".to_vec()]);
        assert_eq!(bulks(&items[1]), vec![b"m".to_vec()]);
        assert_eq!(expect_bulk(&items[2]).as_deref(), Some(b"1.5".as_slice()));
        assert_eq!(bulks(&items[3]), vec![b"a".to_vec(), b"1.5".to_vec()]);
        // A missing member is a null bulk, `false` in Lua; a table with a
        // trailing `false` element still returns it as a null.
        assert_eq!(items.get(4), Some(&RespValue::BulkString(None)));
    }

    // --- Compiled-script cache ---

    /// Compiles `source` and wraps it as a cache entry, for driving a
    /// [`CompiledCache`] directly.
    fn compiled(source: &str) -> Arc<CompiledScript> {
        Arc::new(compile_script(source.as_bytes()).expect("compiles"))
    }

    #[tokio::test]
    async fn cached_script_runs_isolated_from_its_previous_runs() {
        // The second run reuses the compiled code, but must not see the global
        // the first run set, nor the library it removed.
        let script = "local seen = counter; counter = 1; local had_string = string ~= nil; \
                      string = nil; return {tostring(seen), tostring(had_string)}";
        for _ in 0..2 {
            let reply = exec(eval_op(script, &[], &[])).await;
            let items = expect_array(&reply);
            assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"nil".as_slice()));
            assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"true".as_slice()));
        }
    }

    #[tokio::test]
    async fn cached_script_sees_each_runs_own_keys_and_argv() {
        let script = "return KEYS[1] .. ':' .. ARGV[1]";
        for (key, arg) in [("a", "1"), ("b", "2"), ("c", "3")] {
            let reply = exec(eval_op(script, &[key], &[arg])).await;
            let expected = format!("{key}:{arg}");
            assert_eq!(expect_bulk(&reply).as_deref(), Some(expected.as_bytes()));
        }
    }

    #[tokio::test]
    async fn compile_errors_are_not_cached() {
        let source = "return 1 +* 2 -- compile_errors_are_not_cached";
        for _ in 0..2 {
            let reply = exec(eval_op(source, &[], &[])).await;
            expect_error_contains(&reply, "Error compiling script");
        }
        let cache = compiled_cache().read().unwrap();
        assert!(cache.get(&sha1_hex(source.as_bytes())).is_none());
    }

    #[test]
    fn cache_keeps_the_first_copy_of_a_script() {
        let mut cache = CompiledCache::new(usize::MAX);
        let first = cache.insert("sha", compiled("return 1"));
        let second = cache.insert("sha", compiled("return 1"));
        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(&first, &cache.get("sha").expect("cached")));
    }

    #[test]
    fn cache_evicts_to_stay_within_its_budget() {
        let one = compiled_size(&compiled("return 1"));
        let mut cache = CompiledCache::new(one * 3);
        for i in 0..10 {
            cache.insert(&format!("sha{i}"), compiled("return 1"));
            assert!(cache.bytes <= cache.budget);
            assert!(cache.entries.len() <= 3);
        }
        // The last insert always lands; it's older entries that make room.
        assert!(cache.get("sha9").is_some());
        let tracked: usize = cache.entries.values().map(|(_, size)| size).sum();
        assert_eq!(tracked, cache.bytes);
    }

    #[test]
    fn script_larger_than_the_budget_runs_without_being_cached() {
        let script = compiled("return 1");
        let mut cache = CompiledCache::new(compiled_size(&script) - 1);
        let returned = cache.insert("sha", script.clone());
        assert!(Arc::ptr_eq(&returned, &script));
        assert!(cache.get("sha").is_none());
        assert_eq!(cache.bytes, 0);
    }

    #[test]
    fn cache_stays_consistent_under_concurrent_inserts_and_reads() {
        // Many threads share one small cache: some race to insert the same
        // scripts, others insert distinct ones and force evictions, all while
        // reading. Every lookup must return the right script, and the byte
        // accounting must survive.
        let sources: Vec<String> = (0..16).map(|i| format!("return {i}")).collect();
        let one = compiled_size(&compiled(&sources[0]));
        let cache = Arc::new(RwLock::new(CompiledCache::new(one * 8)));
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let cache = cache.clone();
                let sources = sources.clone();
                std::thread::spawn(move || {
                    for round in 0..200 {
                        let i = (t + round) % sources.len();
                        let sha = sha1_hex(sources[i].as_bytes());
                        let hit = cache.read().unwrap().get(&sha);
                        let script = match hit {
                            Some(script) => script,
                            None => cache.write().unwrap().insert(&sha, compiled(&sources[i])),
                        };
                        // The cached copy for this SHA is this source's code.
                        let expected = compiled(&sources[i]);
                        assert_eq!(script.constants.len(), expected.constants.len());
                        assert_eq!(script.opcodes.len(), expected.opcodes.len());
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("no thread panicked");
        }
        let cache = cache.read().unwrap();
        assert!(cache.bytes <= cache.budget);
        let tracked: usize = cache.entries.values().map(|(_, size)| size).sum();
        assert_eq!(tracked, cache.bytes);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn concurrent_evals_share_the_cache_correctly() {
        // 32 clients of one store run the same few scripts (and one script per
        // client) at once, on 8 worker threads. Every reply must match the
        // script and arguments of the request that produced it.
        let session = test_session();
        let (store, registry, db) = (session.store(), session.registry(), session.current_db());
        let shared = [
            "return 'a:' .. ARGV[1]",
            "return 'b:' .. ARGV[1]",
            "local n = tonumber(ARGV[1]); return n * 2",
        ];
        let clients: Vec<_> = (0..32)
            .map(|client| {
                let (store, registry) = (store.clone(), registry.clone());
                tokio::spawn(async move {
                    let run = |script: String, arg: String| {
                        let (store, registry) = (store.clone(), registry.clone());
                        async move {
                            let op = eval(
                                Bytes::from(script),
                                vec![],
                                vec![Bytes::from(arg)],
                                store.clone(),
                                registry,
                                db,
                            );
                            let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
                            let outcome = op.db_op.run(&*tx).await;
                            tx.commit().await.expect("commit");
                            op.wire_op.reply(outcome)
                        }
                    };
                    let own = format!("return 'client{client}:' .. ARGV[1]");
                    for i in 0..25 {
                        let arg = format!("{}", client * 1000 + i);
                        let reply = run(shared[i % 2].into(), arg.clone()).await;
                        let prefix = if i % 2 == 0 { "a" } else { "b" };
                        let expected = format!("{prefix}:{arg}");
                        assert_eq!(expect_bulk(&reply).as_deref(), Some(expected.as_bytes()));

                        let reply = run(shared[2].into(), arg.clone()).await;
                        assert_eq!(expect_integer(&reply), (client * 1000 + i) as i64 * 2);

                        let reply = run(own.clone(), arg.clone()).await;
                        let expected = format!("client{client}:{arg}");
                        assert_eq!(expect_bulk(&reply).as_deref(), Some(expected.as_bytes()));
                    }
                })
            })
            .collect();
        for client in clients {
            client.await.expect("client task panicked");
        }
    }

    #[tokio::test]
    async fn nested_eval_compiles_and_runs_while_outer_script_is_running() {
        // The inner EVAL looks up and inserts into the cache from inside the
        // outer script's run, on the same thread. The cache lock must not be
        // held across a run, or this deadlocks.
        let reply = exec(eval_op(
            "return redis.call('EVAL', 'return ARGV[1] .. \"!\"', 0, ARGV[1])",
            &[],
            &["nested"],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"nested!".as_slice()));
    }

    /// Runs each script in turn on this test's thread, which reuses one
    /// interpreter, and returns their replies.
    async fn exec_all(scripts: &[(&str, &[&str])]) -> Vec<RespValue> {
        let mut replies = Vec::new();
        for (script, keys) in scripts {
            replies.push(exec(eval_op(script, keys, &[])).await);
        }
        replies
    }

    #[tokio::test]
    async fn a_global_set_by_a_script_is_gone_in_the_next_run() {
        let replies = exec_all(&[("leaked = 'yes' return 1", &[]), ("return leaked", &[])]).await;
        assert_eq!(expect_bulk(&replies[1]), None);
    }

    #[tokio::test]
    async fn keys_of_an_earlier_run_are_gone() {
        let replies = exec_all(&[("return #KEYS", &["a", "b"]), ("return #KEYS", &[])]).await;
        assert_eq!(expect_integer(&replies[0]), 2);
        assert_eq!(expect_integer(&replies[1]), 0);
    }

    #[tokio::test]
    async fn library_changes_are_undone_between_runs() {
        let replies = exec_all(&[
            (
                "string.upper = function() return 'hacked' end \
                 string.extra = 1 table.insert = nil math.pi = 3 \
                 rawset(redis, 'call', nil) cjson.encode = nil \
                 return 1",
                &[],
            ),
            (
                "return {string.upper('a'), ('b'):upper(), tostring(string.extra), \
                 type(table.insert), tostring(math.pi > 3.14), type(redis.call), \
                 type(cjson.encode)}",
                &[],
            ),
        ])
        .await;
        assert_eq!(expect_integer(&replies[0]), 1);
        let items = expect_array(&replies[1]);
        let bulks: Vec<_> = items.iter().map(|r| expect_bulk(r).unwrap()).collect();
        assert_eq!(
            bulks,
            ["A", "B", "nil", "function", "true", "function", "function"]
                .map(|s| Bytes::from_static(s.as_bytes()))
        );
    }

    #[tokio::test]
    async fn replaced_and_cleared_globals_come_back() {
        let replies = exec_all(&[
            (
                "string = nil redis = nil tonumber = nil math = {} return 1",
                &[],
            ),
            (
                "return {type(string), type(redis), tonumber('7'), type(math.floor)}",
                &[],
            ),
        ])
        .await;
        assert_eq!(expect_integer(&replies[0]), 1);
        let items = expect_array(&replies[1]);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"table".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"table".as_slice()));
        assert_eq!(expect_integer(&items[2]), 7);
        assert_eq!(
            expect_bulk(&items[3]).as_deref(),
            Some(b"function".as_slice())
        );
    }

    #[tokio::test]
    async fn metatables_set_by_a_script_are_removed() {
        let replies = exec_all(&[
            (
                "setmetatable(_ENV, {__index = function() return 'ghost' end}) \
                 setmetatable(string, {__index = function() return 'ghost' end}) \
                 return 1",
                &[],
            ),
            (
                "return {tostring(undefined_name), tostring(string.nope)}",
                &[],
            ),
        ])
        .await;
        assert_eq!(expect_integer(&replies[0]), 1);
        let items = expect_array(&replies[1]);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"nil".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"nil".as_slice()));
    }

    #[tokio::test]
    async fn a_failed_run_leaves_nothing_behind() {
        let replies = exec_all(&[
            ("leaked = 1 string.upper = nil error('boom')", &[]),
            ("return {tostring(leaked), string.upper('a')}", &[]),
        ])
        .await;
        expect_error_contains(&replies[0], "boom");
        let items = expect_array(&replies[1]);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"nil".as_slice()));
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"A".as_slice()));
    }

    #[tokio::test]
    async fn a_nested_eval_does_not_share_the_outer_scripts_globals() {
        let reply = exec(eval_op(
            "outer_only = 1 \
             return redis.call('EVAL', 'inner_only = 1 return tostring(outer_only)', 0) \
                 .. ' ' .. tostring(inner_only)",
            &[],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"nil nil".as_slice()));
    }

    #[tokio::test]
    async fn nested_eval_sees_the_outer_scripts_writes() {
        let reply = exec(eval_op(
            "redis.call('SET', KEYS[1], 'outer'); \
             return redis.call('EVAL', \"return redis.call('GET', KEYS[1]) .. '!'\", 1, KEYS[1])",
            &["k"],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"outer!".as_slice()));
    }

    #[tokio::test]
    async fn redis_call_inside_a_coroutine() {
        let reply = exec(eval_op(
            "local co = coroutine.create(function() \
               redis.call('SET', KEYS[1], 'v'); \
               coroutine.yield(redis.call('GET', KEYS[1])); \
               return redis.call('INCR', KEYS[2]) \
             end); \
             local _, first = coroutine.resume(co); \
             local _, second = coroutine.resume(co); \
             return {first, second}",
            &["k", "n"],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        assert_eq!(expect_bulk(&items[0]).as_deref(), Some(b"v".as_slice()));
        assert_eq!(expect_integer(&items[1]), 1);
    }

    #[tokio::test]
    async fn lua_pcall_returns_redis_call_replies_and_errors() {
        let reply = exec(eval_op(
            "redis.call('SET', KEYS[1], 'x'); \
             local ok, v = pcall(redis.call, 'GET', KEYS[1]); \
             local ok2, err = pcall(redis.call, 'INCR', KEYS[1]); \
             return {ok and 1 or 0, v, ok2 and 1 or 0, err}",
            &["k"],
            &[],
        ))
        .await;
        let items = expect_array(&reply);
        assert_eq!(expect_integer(&items[0]), 1);
        assert_eq!(expect_bulk(&items[1]).as_deref(), Some(b"x".as_slice()));
        assert_eq!(expect_integer(&items[2]), 0);
        let err = expect_bulk(&items[3]).expect("error message");
        assert!(
            String::from_utf8_lossy(&err).contains("not an integer"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_script_makes_many_calls() {
        let reply = exec(eval_op(
            "for i = 1, 500 do redis.call('INCR', KEYS[1]) end; \
             return redis.call('GET', KEYS[1])",
            &["n"],
            &[],
        ))
        .await;
        assert_eq!(expect_bulk(&reply).as_deref(), Some(b"500".as_slice()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_scripts_calling_commands_each_see_their_own_writes() {
        // Each script's interpreter is held across its `redis.call()` awaits,
        // so it can resume on another worker thread.
        let session = test_session();
        let (store, registry, db) = (session.store(), session.registry(), session.current_db());
        let clients: Vec<_> = (0..16)
            .map(|client| {
                let (store, registry) = (store.clone(), registry.clone());
                tokio::spawn(async move {
                    let op = eval(
                        Bytes::from_static(
                            b"for i = 1, 50 do redis.call('INCR', KEYS[1]) end; \
                              return redis.call('GET', KEYS[1])",
                        ),
                        vec![Bytes::from(format!("counter{client}"))],
                        vec![],
                        store.clone(),
                        registry,
                        db,
                    );
                    let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
                    let outcome = op.db_op.run(&*tx).await;
                    tx.commit().await.expect("commit");
                    let reply = op.wire_op.reply(outcome);
                    assert_eq!(expect_bulk(&reply).as_deref(), Some(b"50".as_slice()));
                })
            })
            .collect();
        for client in clients {
            client.await.expect("client task panicked");
        }
    }

    /// Runs `args` through `session` as a client would send them.
    async fn send(session: &mut Session, args: &[&str]) -> RespValue {
        let args: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        let mut replies = crate::commands::enqueue_command(session, &args).await;
        assert_eq!(replies.len(), 1, "{replies:?}");
        replies.remove(0)
    }

    /// A command that fails after it has written fails the script, even when
    /// `redis.pcall` caught the error, so the script's transaction is
    /// discarded and none of its writes are kept.
    #[tokio::test]
    async fn a_caught_command_that_failed_after_writing_fails_the_script() {
        let mut s = test_session();
        send(&mut s, &["rpush", "src", "a", "b"]).await;
        send(&mut s, &["rpush", "dst", "x"]).await;
        // Remove the destination's only page, so RPOPLPUSH fails once it has
        // already popped the source (#156).
        let ns = crate::testutil::namespace_of(&s, b"dst").await;
        let pages = crate::testutil::entries_snapshot(&s, &ns).await;
        assert_eq!(pages.len(), 1);
        {
            let store = s.store();
            let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
            tx.delete(&pages[0].0).expect("delete");
            tx.commit().await.expect("commit");
        }
        let script = "local r = redis.pcall('rpoplpush', KEYS[1], KEYS[2]) \
                      redis.call('set', KEYS[3], 'v') return 'ok'";
        let reply = send(&mut s, &["eval", script, "3", "src", "dst", "other"]).await;
        let RespValue::Error(msg) = &reply else {
            panic!("expected an error, got {reply:?}");
        };
        assert!(
            msg.starts_with(
                b"ERR Error running script (new script): a command failed after it had written"
            ),
            "{msg:?}"
        );
        assert_eq!(
            send(&mut s, &["lrange", "src", "0", "-1"]).await,
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(Bytes::from_static(b"a"))),
                RespValue::BulkString(Some(Bytes::from_static(b"b"))),
            ]))
        );
        assert_eq!(
            send(&mut s, &["get", "other"]).await,
            RespValue::BulkString(None)
        );
    }

    /// A command that fails before it writes anything leaves nothing to
    /// undo: `redis.pcall` returns its error and the script commits, as in
    /// Redis.
    #[tokio::test]
    async fn a_caught_command_that_failed_without_writing_keeps_the_script() {
        let mut s = test_session();
        send(&mut s, &["set", "str", "x"]).await;
        let script = "redis.call('set', KEYS[1], 'v') \
                      local r = redis.pcall('lpush', KEYS[2], 'y') return 'ok'";
        let reply = send(&mut s, &["eval", script, "2", "written", "str"]).await;
        assert_eq!(
            reply,
            RespValue::BulkString(Some(Bytes::from_static(b"ok")))
        );
        assert_eq!(
            send(&mut s, &["get", "written"]).await,
            RespValue::BulkString(Some(Bytes::from_static(b"v")))
        );
    }
}
