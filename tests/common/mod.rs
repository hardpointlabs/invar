//! Shared harness for differential tests, which send the same generated command sequences to
//! Invar and to a stock Valkey server and compare every reply, then the contents of every key the
//! sequence could have touched.
//!
//! Invar is the `invar` binary of this package, started with the memory backend. Valkey is the
//! `valkey-server` binary named by `INVAR_VALKEY_SERVER`, or else the one on `PATH`. If neither is
//! available the tests are skipped, unless `INVAR_VALKEY_SERVER` is set, in which case a missing
//! server is an error. CI sets it, so the check cannot silently disappear there. Each test starts
//! both servers on free local ports, runs every case against them, and stops them when it
//! finishes, whether it passes or fails.
//!
//! Invar differs from Valkey on purpose in one way, which the comparison allows for. Inside
//! `MULTI`, a command that fails discards the whole transaction: Invar rejects a command whose
//! arguments are invalid when it is queued (#249), and aborts `EXEC` when a command fails as it
//! runs (RFC 0003). Valkey instead replies to each such command with its error in `EXEC`'s reply
//! and commits the rest. So where Invar discarded a transaction, the keys are put back on Valkey
//! as they were before `MULTI`, and Invar's replies to the transaction are accepted if they are
//! the ones it should give, given Valkey's (see [`reconcile`]).
//!
//! The number of cases is controlled by `PROPTEST_CASES`. A failing case is shrunk to a minimal
//! one, saved next to the test as `<test>.proptest-regressions` and replayed first on later runs.
//!
//! Two variables help triage, neither of them for CI:
//!
//! - With `INVAR_DIFF_SURVEY=1` a case that disagrees doesn't fail the test: a summary of the first
//!   command it disagrees on is printed, once per distinct summary, and the run carries on. This
//!   finds every kind of divergence in one run.
//! - With `INVAR_DIFF_MATCH=<text>` only a case whose summary contains `<text>` fails, so that
//!   proptest shrinks that kind of divergence to a minimal case even when others are easier to
//!   hit.

#![allow(dead_code)] // each test binary uses a different part of this module

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use proptest::test_runner::{TestCaseError, TestRunner};

/// A reply, in either protocol. Both servers are always asked in the same protocol, so replies
/// are compared exactly as parsed.
#[derive(Clone, PartialEq)]
pub enum Value {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Value>>),
    // RESP3 only
    Null,
    Double(Vec<u8>),
    Boolean(bool),
    BigNumber(Vec<u8>),
    Verbatim(Vec<u8>),
    Map(Vec<(Value, Value)>),
    Set(Vec<Value>),
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn s(b: &[u8]) -> String {
            format!("{:?}", String::from_utf8_lossy(b))
        }
        fn list(f: &mut fmt::Formatter<'_>, open: &str, items: &[Value]) -> fmt::Result {
            write!(f, "{open}")?;
            for (i, v) in items.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{v:?}")?;
            }
            write!(f, "]")
        }
        match self {
            Value::Simple(b) => write!(f, "+{}", s(b)),
            Value::Error(b) => write!(f, "-{}", s(b)),
            Value::Integer(n) => write!(f, ":{n}"),
            Value::Bulk(None) => write!(f, "(nil bulk)"),
            Value::Bulk(Some(b)) if b.len() > 40 => {
                write!(f, "{}...({} bytes)", s(&b[..20]), b.len())
            }
            Value::Bulk(Some(b)) => write!(f, "{}", s(b)),
            Value::Array(None) => write!(f, "(nil array)"),
            Value::Array(Some(items)) => list(f, "[", items),
            Value::Null => write!(f, "(null)"),
            Value::Double(b) => write!(f, ",{}", s(b)),
            Value::Boolean(b) => write!(f, "#{b}"),
            Value::BigNumber(b) => write!(f, "({}", s(b)),
            Value::Verbatim(b) => write!(f, "={}", s(b)),
            Value::Map(pairs) => {
                write!(f, "{{")?;
                for (i, (k, v)) in pairs.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{k:?}: {v:?}")?;
                }
                write!(f, "}}")
            }
            Value::Set(items) => list(f, "~[", items),
        }
    }
}

impl Value {
    /// The name/value pairs of a reply that is a map on RESP3 and a flat array of alternating
    /// names and values on RESP2.
    pub fn pairs(&self) -> Option<Vec<(Value, Value)>> {
        match self {
            Value::Map(pairs) => Some(pairs.clone()),
            Value::Array(Some(items)) if items.len() % 2 == 0 => Some(
                items
                    .chunks(2)
                    .map(|kv| (kv[0].clone(), kv[1].clone()))
                    .collect(),
            ),
            _ => None,
        }
    }
}

/// One command: its name and arguments, as sent.
pub type Cmd = Vec<Vec<u8>>;

/// Builds a [`Cmd`] from anything byte-like.
#[macro_export]
macro_rules! cmd {
    ($($arg:expr),* $(,)?) => {
        vec![$(AsRef::<[u8]>::as_ref(&$arg).to_vec()),*]
    };
}

pub fn display(cmd: &[Vec<u8>]) -> String {
    cmd.iter()
        .map(|a| {
            if a.len() > 40 {
                format!(
                    "<{} bytes {:?}..>",
                    a.len(),
                    String::from_utf8_lossy(&a[..8])
                )
            } else {
                let s = String::from_utf8_lossy(a);
                if s.is_empty() || s.contains(' ') {
                    format!("{s:?}")
                } else {
                    s.into_owned()
                }
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// A client connection to one server.
pub struct Conn {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Conn {
    fn connect(port: u16, deadline: Instant) -> Result<Self, String> {
        loop {
            match TcpStream::connect(("127.0.0.1", port)) {
                Ok(stream) => {
                    stream
                        .set_read_timeout(Some(Duration::from_secs(30)))
                        .map_err(|e| e.to_string())?;
                    stream.set_nodelay(true).map_err(|e| e.to_string())?;
                    let writer = stream.try_clone().map_err(|e| e.to_string())?;
                    return Ok(Self {
                        reader: BufReader::new(stream),
                        writer,
                    });
                }
                Err(e) if Instant::now() > deadline => {
                    return Err(format!("could not connect to port {port}: {e}"))
                }
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        }
    }

    /// Sends one command and reads its reply.
    pub fn call(&mut self, cmd: &[Vec<u8>]) -> Result<Value, String> {
        let mut out = format!("*{}\r\n", cmd.len()).into_bytes();
        for arg in cmd {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        self.writer
            .write_all(&out)
            .map_err(|e| format!("write failed: {e}"))?;
        self.read_value()
    }

    fn line(&mut self) -> Result<Vec<u8>, String> {
        let mut line = Vec::new();
        self.reader
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("read failed: {e}"))?;
        if !line.ends_with(b"\r\n") {
            return Err(format!(
                "connection closed or bad line: {:?}",
                String::from_utf8_lossy(&line)
            ));
        }
        line.truncate(line.len() - 2);
        Ok(line)
    }

    fn int(line: &[u8]) -> Result<i64, String> {
        std::str::from_utf8(line)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("bad length: {:?}", String::from_utf8_lossy(line)))
    }

    fn blob(&mut self, len: i64) -> Result<Vec<u8>, String> {
        let mut buf = vec![0; len as usize + 2];
        self.reader
            .read_exact(&mut buf)
            .map_err(|e| format!("read failed: {e}"))?;
        buf.truncate(len as usize);
        Ok(buf)
    }

    fn values(&mut self, n: i64) -> Result<Vec<Value>, String> {
        (0..n).map(|_| self.read_value()).collect()
    }

    fn read_value(&mut self) -> Result<Value, String> {
        let line = self.line()?;
        let (&kind, rest) = line.split_first().ok_or("empty reply line")?;
        Ok(match kind {
            b'+' => Value::Simple(rest.to_vec()),
            b'-' => Value::Error(rest.to_vec()),
            b':' => Value::Integer(Self::int(rest)?),
            b'$' => match Self::int(rest)? {
                -1 => Value::Bulk(None),
                n => Value::Bulk(Some(self.blob(n)?)),
            },
            b'*' => match Self::int(rest)? {
                -1 => Value::Array(None),
                n => Value::Array(Some(self.values(n)?)),
            },
            b'_' => Value::Null,
            b',' => Value::Double(rest.to_vec()),
            b'#' => Value::Boolean(rest == b"t"),
            b'(' => Value::BigNumber(rest.to_vec()),
            b'!' => {
                let n = Self::int(rest)?;
                Value::Error(self.blob(n)?)
            }
            b'=' => {
                let n = Self::int(rest)?;
                Value::Verbatim(self.blob(n)?)
            }
            b'%' => {
                let n = Self::int(rest)?;
                let mut pairs = Vec::new();
                for _ in 0..n {
                    pairs.push((self.read_value()?, self.read_value()?));
                }
                Value::Map(pairs)
            }
            b'~' => {
                let n = Self::int(rest)?;
                Value::Set(self.values(n)?)
            }
            b'|' => {
                // Attributes annotate the reply that follows them.
                let n = Self::int(rest)?;
                self.values(2 * n)?;
                self.read_value()?
            }
            other => return Err(format!("unknown reply type {:?}", other as char)),
        })
    }
}

/// A server process, stopped when dropped.
struct Server {
    what: &'static str,
    child: Child,
    conn: Conn,
    port: u16,
    /// Where the server's output goes.
    log: std::path::PathBuf,
}

impl Server {
    /// Sends `cmd`. If that fails, the error says whether the server is still running, and a
    /// new connection replaces the broken one so that later cases can run.
    fn call(&mut self, cmd: &[Vec<u8>]) -> Result<Value, String> {
        self.conn.call(cmd).map_err(|e| {
            let state = match self.child.try_wait() {
                Ok(Some(status)) => format!("{} exited ({status})", self.what),
                _ => {
                    if let Ok(conn) =
                        Conn::connect(self.port, Instant::now() + Duration::from_secs(5))
                    {
                        self.conn = conn;
                    }
                    format!("{} is still running", self.what)
                }
            };
            format!(
                "`{}` failed: {e}; {state}, see {}",
                display(cmd),
                self.log.display()
            )
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("a free port")
        .port()
}

/// The `valkey-server` binary to compare against, if there is one.
fn valkey_server() -> Option<String> {
    match std::env::var("INVAR_VALKEY_SERVER") {
        Ok(path) => Some(path),
        Err(_) => {
            let found = Command::new("valkey-server")
                .arg("--version")
                .output()
                .map(|out| out.status.success())
                .unwrap_or(false);
            found.then(|| "valkey-server".to_owned())
        }
    }
}

/// Invar and Valkey, both running.
pub struct Pair {
    invar: Server,
    valkey: Server,
}

impl Pair {
    /// Starts both servers, or returns `None` if there is no Valkey to compare against. Both are
    /// stopped when the pair is dropped.
    fn start() -> Option<Self> {
        let bin = valkey_server()?;
        let valkey = start_server(
            {
                let mut c = Command::new(&bin);
                c.args([
                    "--bind",
                    "127.0.0.1",
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                    "--protected-mode",
                    "no",
                    "--port",
                ]);
                c
            },
            "valkey",
        )
        .unwrap_or_else(|e| panic!("{e} (from {bin})"));
        let invar = start_server(
            {
                let mut c = Command::new(env!("CARGO_BIN_EXE_invar"));
                c.args(["--backend", "memory", "--redis-addr"]);
                c
            },
            "invar",
        )
        .unwrap_or_else(|e| panic!("{e}"));
        Some(Pair { invar, valkey })
    }
}

/// Runs a differential test: every case `cases` generates is checked with [`check_case`] against
/// a pair of servers started for this test, which are stopped when it finishes. Skipped if there
/// is no Valkey. `source_file` is the test's `file!()`, next to which failures are saved.
pub fn run(
    source_file: &'static str,
    cases: impl Strategy<Value = Case>,
    dump: &[Cmd],
    normalize: fn(&[Vec<u8>], Value) -> Value,
) {
    let Some(pair) = Pair::start() else {
        eprintln!("skipping: no valkey-server (set INVAR_VALKEY_SERVER to enable)");
        return;
    };
    let pair = RefCell::new(pair);
    let mut runner = TestRunner::new(config(source_file));
    let result = runner.run(&cases, |case| {
        check_case(&mut pair.borrow_mut(), &case, dump, normalize)
    });
    drop(pair);
    if let Err(e) = result {
        panic!("{e}\n{runner}");
    }
}

/// Starts a server whose command line ends with the option that takes its port (Invar's takes
/// `host:port`, so it gets the address instead).
fn start_server(mut command: Command, what: &'static str) -> Result<Server, String> {
    let port = free_port();
    if what == "invar" {
        command.arg(format!("127.0.0.1:{port}"));
    } else {
        command.arg(port.to_string());
    }
    let log = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("{}-{what}-{port}.log", env!("CARGO_CRATE_NAME")));
    let output = std::fs::File::create(&log).map_err(|e| format!("{}: {e}", log.display()))?;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(output.try_clone().map_err(|e| e.to_string())?)
        .stderr(output)
        .spawn()
        .map_err(|e| format!("could not start {what}: {e}"))?;
    let conn = match Conn::connect(port, Instant::now() + Duration::from_secs(20)) {
        Ok(conn) => conn,
        Err(e) => {
            let _ = child.kill();
            return Err(format!("{what} did not start: {e}, see {}", log.display()));
        }
    };
    Ok(Server {
        what,
        child,
        conn,
        port,
        log,
    })
}

/// A generated case: the commands to send, in order, and the protocol to send them in.
#[derive(Clone)]
pub struct Case {
    pub protocol: u8,
    pub commands: Vec<Cmd>,
}

impl fmt::Debug for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "RESP{}:", self.protocol)?;
        for cmd in &self.commands {
            writeln!(f, "    {}", display(cmd))?;
        }
        Ok(())
    }
}

/// Runs `case` on both servers from an empty keyspace, then runs `dump` (commands that read back
/// every key the case could have touched), and fails if any reply differs. `normalize` is applied
/// to every reply from both servers before comparison, for replies that legitimately differ.
fn check_case(
    pair: &mut Pair,
    case: &Case,
    dump: &[Cmd],
    normalize: fn(&[Vec<u8>], Value) -> Value,
) -> Result<(), TestCaseError> {
    let hello = cmd!["HELLO", case.protocol.to_string()];
    // The keys a case can touch: those the dump reads the type of.
    let keys: Vec<&Vec<u8>> = dump
        .iter()
        .filter(|c| c[0].eq_ignore_ascii_case(b"TYPE"))
        .map(|c| &c[1])
        .collect();
    let mut transcripts = Vec::new();
    let Pair { invar, valkey } = pair;
    for server in [invar, valkey] {
        for setup in [cmd!["HELLO", "2"], cmd!["FLUSHALL"], hello.clone()] {
            if let Value::Error(e) = server.call(&setup).map_err(TestCaseError::fail)? {
                return Err(TestCaseError::fail(format!(
                    "setup `{}` failed: {}",
                    display(&setup),
                    String::from_utf8_lossy(&e)
                )));
            }
        }
        let mut replies = Vec::new();
        // The commands queued since `MULTI`, so that the replies in `EXEC`'s are normalized too.
        let mut queued: Option<Vec<&Cmd>> = None;
        // Valkey's keys as they were before the current `MULTI`.
        let mut saved = None;
        for cmd in case.commands.iter().chain(dump) {
            let name = cmd[0].to_ascii_uppercase();
            if server.what == "valkey" && name == b"MULTI" {
                saved = Some(save(server, &keys).map_err(TestCaseError::fail)?);
            }
            let reply = match server.call(cmd) {
                Ok(reply) => reply,
                Err(_) if std::env::var_os("INVAR_DIFF_SURVEY").is_some() => {
                    let summary = format!(
                        "{}: {} dropped the connection",
                        String::from_utf8_lossy(&cmd[0]).to_uppercase(),
                        server.what
                    );
                    let commands: Vec<&Cmd> = case.commands.iter().collect();
                    survey(case, &commands, &summary);
                    return Ok(());
                }
                Err(e) => return Err(TestCaseError::fail(e)),
            };
            // Invar ran the case first. Where it discarded a transaction, Valkey's keys are put
            // back too, so that both carry on from the same state.
            if name == b"EXEC" {
                let ours = transcripts
                    .first()
                    .and_then(|t: &Vec<Value>| t.get(replies.len()));
                let discarded =
                    matches!(ours, Some(Value::Error(e)) if e.starts_with(b"EXECABORT"));
                if let Some(saved) = saved.take().filter(|_| discarded) {
                    restore(server, &saved).map_err(TestCaseError::fail)?;
                }
            }
            let reply = match (name.as_slice(), queued.take(), reply) {
                (b"MULTI", _, reply) => {
                    queued = Some(Vec::new());
                    reply
                }
                (b"EXEC", Some(q), Value::Array(Some(items))) if items.len() == q.len() => {
                    Value::Array(Some(
                        q.iter()
                            .zip(items)
                            .map(|(c, item)| normalize(c, item))
                            .collect(),
                    ))
                }
                (b"EXEC" | b"DISCARD", _, reply) => reply,
                (_, Some(mut q), reply) => {
                    q.push(cmd);
                    queued = Some(q);
                    reply
                }
                (_, None, reply) => normalize(cmd, reply),
            };
            replies.push(reply);
        }
        transcripts.push(replies);
    }
    let commands: Vec<&Cmd> = case.commands.iter().chain(dump).collect();
    let (ours, theirs) = transcripts.split_at_mut(1);
    reconcile(&commands, &ours[0], &mut theirs[0]);
    let (ours, theirs) = (&transcripts[0], &transcripts[1]);
    if ours == theirs {
        return Ok(());
    }
    let commands: Vec<&Cmd> = case.commands.iter().chain(dump).collect();
    let summary = summary(&commands, ours, theirs);
    if std::env::var_os("INVAR_DIFF_SURVEY").is_some() {
        survey(case, &commands, &summary);
        return Ok(());
    }
    if let Ok(text) = std::env::var("INVAR_DIFF_MATCH") {
        if !summary.contains(&text) {
            return Ok(());
        }
    }
    let mut report = format!("Invar and Valkey disagree (RESP{}):\n", case.protocol);
    let mut first = true;
    for (i, cmd) in case.commands.iter().chain(dump).enumerate() {
        let phase = if i < case.commands.len() {
            ""
        } else {
            "[dump] "
        };
        if ours[i] == theirs[i] {
            report.push_str(&format!(
                "    {phase}{}\n        -> {:?}\n",
                display(cmd),
                ours[i]
            ));
        } else {
            let marker = if first { ">>> " } else { "  ! " };
            first = false;
            report.push_str(&format!(
                "{marker}{phase}{}\n        invar:  {:?}\n        valkey: {:?}\n",
                display(cmd),
                ours[i],
                theirs[i]
            ));
        }
    }
    Err(TestCaseError::fail(report))
}

/// Keys and their `DUMP`, `None` for a key that does not exist.
type Saved = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// The `DUMP` of each of `keys` on `server`.
fn save(server: &mut Server, keys: &[&Vec<u8>]) -> Result<Saved, String> {
    let mut saved = Vec::with_capacity(keys.len());
    for &key in keys {
        let dump = cmd!["DUMP", key];
        let dumped = match server.call(&dump)? {
            Value::Bulk(dumped) => dumped,
            Value::Null => None,
            other => return Err(format!("`{}` replied {other:?}", display(&dump))),
        };
        saved.push((key.clone(), dumped));
    }
    Ok(saved)
}

/// Puts back keys as [`save`] found them.
fn restore(server: &mut Server, saved: &Saved) -> Result<(), String> {
    for (key, dumped) in saved {
        let restore = match dumped {
            Some(dumped) => cmd!["RESTORE", key, "0", dumped, "REPLACE"],
            None => cmd!["DEL", key],
        };
        if let Value::Error(e) = server.call(&restore)? {
            return Err(format!(
                "`{}` failed: {}",
                display(&restore),
                String::from_utf8_lossy(&e)
            ));
        }
    }
    Ok(())
}

const EXECABORT_QUEUED: &[u8] = b"EXECABORT Transaction discarded because of previous errors.";
const EXECABORT_RUN: &[u8] = b"EXECABORT Transaction discarded because of: ";

/// Allows for the one way Invar differs from Valkey on purpose (see the module docs): a
/// transaction in which a command fails is discarded as a whole. For each `MULTI` whose `EXEC`
/// reply from Valkey (`theirs`) holds an error, Invar's replies (`ours`) are accepted if:
///
/// - each command Invar rejected when it was queued was rejected with the error Valkey replied to
///   it with in `EXEC` (#249), and `EXEC` then replied that the transaction was discarded because
///   of previous errors; or
/// - Invar queued every command, and `EXEC` replied that the transaction was discarded because of
///   the first error in Valkey's reply (RFC 0003).
///
/// Accepted replies are copied over Valkey's, so that they compare equal. Any others are left as
/// they are, to be reported.
fn reconcile(commands: &[&Cmd], ours: &[Value], theirs: &mut [Value]) {
    let name = |c: &Cmd| c[0].to_ascii_uppercase();
    let mut multi = None;
    for i in 0..commands.len() {
        match name(commands[i]).as_slice() {
            b"MULTI" => multi = Some(i),
            b"EXEC" => {
                if let Some(m) = multi.take() {
                    if accepted(&ours[m + 1..=i], &theirs[m + 1..=i]) {
                        theirs[m + 1..=i].clone_from_slice(&ours[m + 1..=i]);
                    }
                }
            }
            _ => {}
        }
    }
}

/// Whether Invar's replies to the commands queued after one `MULTI`, then to its `EXEC` (`ours`),
/// are the ones it should give where Valkey's are `theirs`. See [`reconcile`].
fn accepted(ours: &[Value], theirs: &[Value]) -> bool {
    let (Some((our_exec, our_queued)), Some((their_exec, _))) =
        (ours.split_last(), theirs.split_last())
    else {
        return false;
    };
    let Value::Array(Some(items)) = their_exec else {
        return false;
    };
    if items.len() != our_queued.len() {
        return false;
    }
    let Some(first_error) = items.iter().find_map(|v| match v {
        Value::Error(e) => Some(e),
        _ => None,
    }) else {
        return false;
    };
    let mut rejected = false;
    for (ours, theirs) in our_queued.iter().zip(items) {
        match ours {
            Value::Simple(s) if s == b"QUEUED" => {}
            Value::Error(_) if ours == theirs => rejected = true,
            _ => return false,
        }
    }
    let Value::Error(exec) = our_exec else {
        return false;
    };
    if rejected {
        exec == EXECABORT_QUEUED
    } else {
        exec.strip_prefix(EXECABORT_RUN) == Some(first_error.as_slice())
    }
}

/// A summary of the first command the transcripts disagree on: its name and both replies. For an
/// `EXEC` it is the queued command whose reply differs first.
fn summary(commands: &[&Cmd], ours: &[Value], theirs: &[Value]) -> String {
    let i = (0..ours.len())
        .find(|&i| ours[i] != theirs[i])
        .expect("a difference");
    let name = |c: &Cmd| String::from_utf8_lossy(&c[0]).to_uppercase();
    if let (Value::Array(Some(a)), Value::Array(Some(b))) = (&ours[i], &theirs[i]) {
        if name(commands[i]) == "EXEC" && a.len() == b.len() {
            let multi = (0..i).rev().find(|&m| name(commands[m]) == "MULTI");
            if let (Some(m), Some(j)) = (multi, (0..a.len()).find(|&j| a[j] != b[j])) {
                if let Some(queued) = commands.get(m + 1 + j) {
                    return format!(
                        "{} (in EXEC): invar {} / valkey {}",
                        name(queued),
                        shape(&a[j]),
                        shape(&b[j])
                    );
                }
            }
        }
    }
    format!(
        "{}: invar {} / valkey {}",
        name(commands[i]),
        shape(&ours[i]),
        shape(&theirs[i])
    )
}

/// A reply with its contents left out, other than errors and small integers, so that summaries of
/// the same kind of divergence are the same.
fn shape(v: &Value) -> String {
    match v {
        Value::Error(e) => format!("-{:?}", String::from_utf8_lossy(e)),
        Value::Integer(n) if (-1..=1).contains(n) => format!(":{n}"),
        Value::Integer(_) => ":N".to_owned(),
        Value::Bulk(Some(_)) => "bulk".to_owned(),
        Value::Array(Some(items)) if items.is_empty() => "[]".to_owned(),
        Value::Array(Some(_)) => "array".to_owned(),
        Value::Map(pairs) => format!("map of {}", pairs.len()),
        Value::Set(_) => "set".to_owned(),
        other => format!("{other:?}"),
    }
}

/// Prints the end of a case that disagrees, if no case with the same summary has been printed in
/// this run.
fn survey(case: &Case, commands: &[&Cmd], summary: &str) {
    static SEEN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    if !SEEN.lock().unwrap().insert(summary.to_owned()) {
        return;
    }
    let i = commands.len().min(case.commands.len());
    let context: Vec<String> = commands[i.saturating_sub(8)..i]
        .iter()
        .map(|c| display(c))
        .collect();
    eprintln!(
        "DIVERGENCE {summary}\n    RESP{} ...\n    {}\n",
        case.protocol,
        context.join("\n    ")
    );
}

/// The proptest configuration for differential tests: the default (so `PROPTEST_CASES` applies),
/// with failures saved next to `source_file`.
fn config(source_file: &'static str) -> ProptestConfig {
    ProptestConfig {
        source_file: Some(source_file),
        failure_persistence: Some(Box::new(
            proptest::test_runner::FileFailurePersistence::WithSource("proptest-regressions"),
        )),
        ..ProptestConfig::default()
    }
}

/// Cases of up to 30 steps, each one command or a few inside `MULTI`/`EXEC`, in RESP2 or RESP3.
pub fn cases(command: BoxedStrategy<Cmd>) -> impl Strategy<Value = Case> {
    let step = prop_oneof![
        9 => command.clone().prop_map(|c| vec![c]),
        1 => prop::collection::vec(command, 1..5).prop_map(|cs| {
            let mut out = vec![cmd!["MULTI"]];
            out.extend(cs);
            out.push(cmd!["EXEC"]);
            out
        }),
    ];
    (
        prop_oneof![Just(2u8), Just(3u8)],
        prop::collection::vec(step, 1..30),
    )
        .prop_map(|(protocol, steps)| Case {
            protocol,
            commands: steps.into_iter().flatten().collect(),
        })
}
