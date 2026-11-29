//! Rustler NIF bridging glider to the BEAM.
//!
//! Three things about this boundary are not optional, and everything below is
//! shaped by them:
//!
//! 1. **glider is not thread-safe.** A graph owns its page cache and write
//!    state and mutates them in place. The BEAM will happily call a NIF for the same
//!    resource from every scheduler at once, so the handle wraps a `Mutex`.
//!    That serialises access, which is the same bargain `glider serve` makes.
//!
//! 2. **A NIF must not block a scheduler.** Anything that can run long — a
//!    query, an algorithm, opening a file, a bulk import — is marked
//!    `DirtyCpu`, or `DirtyIo` where it waits on disk. Running PageRank over a
//!    million nodes on a normal scheduler would stall the whole VM.
//!
//! 3. **Atoms are never garbage collected.** Property keys and label names are
//!    arbitrary user data, so they cross as binaries. Turning them into atoms
//!    would be an unbounded leak that eventually kills the node.
//!
//! 4. **A transaction belongs to a process.** `begin` records the calling
//!    process as the owner; calls from any other process wait until it
//!    commits or rolls back, so nobody sees or joins half a transaction. The
//!    owner is monitored: if it dies mid-transaction, the transaction is
//!    rolled back and the handle freed.
//!
//!    **A waiter holds no scheduler.** A call that finds the handle taken
//!    (another process's transaction open, or another call running) does
//!    not wait in here: it joins the handle's line and returns
//!    `{:error, {:glider_wait, ticket}}` at once, and the Elixir side
//!    (`Glider.Turn`) waits in `receive` for `{:glider_turn, ticket}`, then
//!    calls again. The line is first come, first served: when the handle
//!    comes free its head is sent its turn and nobody else may start until
//!    it has taken it, left the line (`leave/2`, on its timeout) or died
//!    (every waiter is monitored). The transaction's owner never queues
//!    behind the line it caused. It is opened with the engine's
//!    `Graph::begin()`, so the engine can see it start and end: an operation
//!    that commits on its own (`COMPACT`, an import, a batch) is refused
//!    inside it instead of committing its pending writes, and a block the
//!    engine rolled back (a failed write or hook, a full memory graph) is
//!    spent until it ends, so no part of it can commit.
//!
//! Results are built as native Erlang terms rather than JSON. Every fallible
//! NIF returns `Result<_, String>`, which rustler encodes as `{:ok, _}` or
//! `{:error, reason}`.
//!
//! 5. **A replication pass holds the handle only to capture and to
//!    acknowledge.** A memory database's pass (glider's `stream::memory`)
//!    takes the handle's mutex to snapshot the page table or copy the log,
//!    lets go of it for the upload, and takes it again to record what was
//!    shipped, all inside one dirty I/O call: other processes' queries on
//!    the handle run while a base is in the air.
//!
//! Telemetry: `query` hands back the engine's report on the statement (rows,
//! pages read and hit, duration) alongside the result, and on failure, so the
//! Elixir side can put it on `:telemetry` events and OpenTelemetry spans. The
//! report is returned in-band rather than read afterwards because the next
//! NIF call may land on a different dirty scheduler thread, and the engine
//! keeps "last statement" per thread.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use rustler::{
    Atom, Binary, Encoder, Env, LocalPid, Monitor, Resource, ResourceArc, Term, TermType,
};

use glider::api::{self, Entity};
use glider::graph::{Dir, Graph, OpenOptions};
use glider::query::{self, QueryResult};
use glider::store::Sync as GliderSync;
use glider::storage::log::DEFAULT_LOG_CAP;
use glider::stream::config::{self as stream_config, ReplicaConfig};
use glider::stream::memory::{self as stream_memory, MemoryReplicator};
use glider::stream::paged::{self, PagedReplicator};
use glider::telemetry::{self, DbMetrics, OpReport};
use glider::value::Value;

mod atoms {
    rustler::atoms! {
        ok,
        nil,
        always,
        normal,
        off,
        glider_wait,
        glider_turn,
        glider_watch,
        glider_reply,
        later,
        transaction,
        any,
        abandon,
        granted,
        left,
        waiting,
    }
}

// ------------------------------------------------------------------ resource

/// The handle Elixir holds. `ResourceArc` refcounts it and runs `Drop` when the
/// last reference is collected, so a graph is released — and its file lock
/// dropped — even if nobody calls `close/1`.
pub struct DbResource {
    /// The graph, locked only by the one call that holds the turn (and by
    /// the few readers below that take it directly for a moment).
    state: Mutex<State>,
    /// Who may use the graph: the transaction's owner, whether a call is
    /// running, and the line of waiting processes. Held only for a moment,
    /// never while a statement runs.
    sched: Mutex<Sched>,
    /// A memory database's replicators, one per replica (its url and
    /// endpoint), kept with the handle: what each has learned of its backend
    /// outlives a pass, so only the first pass to a replica looks first.
    replicators: Mutex<HashMap<String, Arc<Mutex<MemoryReplicator>>>>,
    /// A storage read error taken from the engine by `read_error/1`, which
    /// reads it without clearing it: the engine's record is taken when read,
    /// so it is kept here and reported by the next statement instead, as
    /// the engine would have (see `report_damage`).
    damage: Mutex<Option<String>>,
    /// The metrics last read from the graph (at open, and whenever a
    /// metrics read found the graph free): a metrics read never waits.
    metrics: Mutex<Option<(String, DbMetrics)>>,
}

struct State {
    graph: Option<Graph>,
}

struct Sched {
    /// The process holding an open transaction, and its monitor.
    owner: Option<(LocalPid, Option<Monitor>)>,
    /// The first error that failed a statement inside the transaction: only
    /// rollback is allowed.
    aborted: Option<String>,
    /// A call holds the turn and is using the graph.
    running: bool,
    /// The processes waiting for the handle, in the order they came.
    line: VecDeque<Waiter>,
    /// The head of the line, sent its turn and not yet come for it, and
    /// since when. A turn not taken within its hold is passed on (see
    /// `pass_over`), so a head that does not come cannot hold the graph.
    granted: Option<(LocalPid, Instant)>,
    /// The waiter told to watch the pending turn (the second in line).
    watched: Option<LocalPid>,
    /// The owner died while its last call was running: that call's end
    /// rolls the transaction back.
    dead_owner: bool,
}

struct Waiter {
    pid: LocalPid,
    ticket: u64,
    monitor: Option<Monitor>,
    /// `close/1`: it goes to the front of the line and does not wait for a
    /// transaction (it rolls it back).
    urgent: bool,
}

/// What a call needs of the handle.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// A call on the graph: waits for another process's transaction and
    /// for its place in the line.
    Normal,
    /// Reads what belongs to no transaction (`read_error/1`): waits only
    /// for a running call.
    Peek,
    /// `close/1`: waits only for a running call, ahead of the line.
    Close,
}

/// Tickets are unique across handles, so a turn message names one wait.
static TICKETS: AtomicU64 = AtomicU64::new(1);

/// Why a call returned without running: it failed, or it must wait for its
/// turn (`{:glider_wait, ticket}`, which `Glider.Turn` handles).
pub enum Fail {
    Msg(String),
    Wait(u64),
}

impl From<String> for Fail {
    fn from(s: String) -> Fail {
        Fail::Msg(s)
    }
}

impl From<&str> for Fail {
    fn from(s: &str) -> Fail {
        Fail::Msg(s.to_string())
    }
}

impl Encoder for Fail {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Fail::Msg(m) => m.encode(env),
            Fail::Wait(t) => (atoms::glider_wait(), *t).encode(env),
        }
    }
}

/// How a turn message is sent: from a NIF call, through its process-bound
/// environment; from a monitor's callback, by a thread of our own (the
/// callback's environment cannot send).
#[derive(Clone, Copy)]
enum Via<'a> {
    Env(Env<'a>),
    Thread,
}

fn send_turn(via: Via, pid: LocalPid, ticket: u64) -> bool {
    send_note(via, pid, atoms::glider_turn(), ticket)
}

fn send_note(via: Via, pid: LocalPid, what: Atom, ticket: u64) -> bool {
    match via {
        Via::Env(env) => env.send(&pid, (what, ticket)).is_ok(),
        Via::Thread => {
            std::thread::spawn(move || {
                let mut owned = rustler::OwnedEnv::new();
                let _ = owned.send_and_clear(&pid, |e| (what, ticket).encode(e));
            });
            true
        }
    }
}

/// While a turn is pending, the second in line is told to watch it: it
/// waits the hold out and then asks `pass_over/3` to pass the turn on if
/// it has not been taken. Only the one watcher has a timer, and only while
/// a turn is pending: an idle line costs nothing.
fn watch(s: &mut Sched, via: Via) {
    if s.granted.is_none() {
        s.watched = None;
        return;
    }
    let Some(second) = s.line.get(1) else {
        s.watched = None;
        return;
    };
    if s.watched == Some(second.pid) {
        return;
    }
    let (pid, ticket) = (second.pid, second.ticket);
    if send_note(via, pid, atoms::glider_watch(), ticket) {
        s.watched = Some(pid);
    }
}

#[rustler::resource_impl]
impl Resource for DbResource {
    fn down<'a>(&'a self, _env: Env<'a>, pid: LocalPid, _monitor: Monitor) {
        let mut s = self.sched();
        // A waiter that died leaves the line; if it had been sent its turn,
        // the turn goes to the next.
        s.line.retain(|w| w.pid != pid);
        if matches!(s.granted, Some((p, _)) if p == pid) {
            s.granted = None;
        }
        if s.watched == Some(pid) {
            s.watched = None;
        }
        if !matches!(&s.owner, Some((p, _)) if *p == pid) {
            dispatch(&mut s, Via::Thread, None);
            watch(&mut s, Via::Thread);
            return;
        }
        if s.running {
            // Its last call is still running (a killed process's NIF runs to
            // its end); that call's end rolls back. Nothing blocks here.
            s.dead_owner = true;
            return;
        }
        s.running = true;
        drop(s);
        rollback_dead_owner(self);
        let mut s = self.sched();
        s.running = false;
        dispatch(&mut s, Via::Thread, None);
    }
}

/// The owner died: roll its transaction back (this caller holds the turn)
/// and forget it.
fn rollback_dead_owner(db: &DbResource) {
    let mut st = db.lock();
    if let Some(g) = st.graph.as_mut() {
        // Ends the `begin()` block too.
        let _ = g.rollback();
    }
    drop(st);
    let mut s = db.sched();
    s.owner = None;
    s.aborted = None;
    s.dead_owner = false;
}

/// If the handle is free, send the head of the line its turn. A head that
/// cannot be sent to (it died) is dropped and the next tried.
fn dispatch(s: &mut Sched, via: Via, db: Option<(&ResourceArc<DbResource>, Env)>) {
    while !s.running && s.granted.is_none() {
        let Some(head) = s.line.front() else { return };
        if s.owner.is_some() && !head.urgent {
            return;
        }
        let (pid, ticket) = (head.pid, head.ticket);
        if send_turn(via, pid, ticket) {
            s.granted = Some((pid, Instant::now()));
            s.watched = None;
            watch(s, via);
            return;
        }
        if let Some(w) = s.line.pop_front() {
            if let (Some((db, env)), Some(m)) = (db, w.monitor) {
                env.demonitor(db, &m);
            }
        }
    }
}

/// The turn on a handle: the graph's lock, held for one call. Letting go
/// of it hands the handle to the next in line.
struct Turn<'d, 'e> {
    st: Option<MutexGuard<'d, State>>,
    db: &'d ResourceArc<DbResource>,
    env: Env<'e>,
    /// The caller holds the open transaction.
    in_tx: bool,
}

impl std::ops::Deref for Turn<'_, '_> {
    type Target = State;
    fn deref(&self) -> &State {
        self.st.as_ref().expect("held until drop")
    }
}

impl std::ops::DerefMut for Turn<'_, '_> {
    fn deref_mut(&mut self) -> &mut State {
        self.st.as_mut().expect("held until drop")
    }
}

impl Drop for Turn<'_, '_> {
    fn drop(&mut self) {
        drop(self.st.take());
        let dead = std::mem::take(&mut self.db.sched().dead_owner);
        if dead {
            rollback_dead_owner(self.db);
        }
        let mut s = self.db.sched();
        s.running = false;
        dispatch(&mut s, Via::Env(self.env), Some((self.db, self.env)));
    }
}

/// Take the turn on `db` for the calling process, or join the line and
/// return `Fail::Wait`. With `peek`, the call only reads what does not
/// belong to a transaction (`read_error/1`): it waits for a running call
/// but not for another process's transaction or the line.
fn enter<'d, 'e>(
    db: &'d ResourceArc<DbResource>,
    env: Env<'e>,
    mode: Mode,
) -> Result<Turn<'d, 'e>, Fail> {
    let caller = env.pid();
    let mut s = db.sched();
    let owner = s.owner.as_ref().map(|(p, _)| *p);
    let is_owner = owner == Some(caller);
    let granted_me = matches!(s.granted, Some((p, _)) if p == caller);
    let free = !s.running
        && (mode != Mode::Normal
            || is_owner
            || (owner.is_none() && (granted_me || (s.line.is_empty() && s.granted.is_none()))));
    if !free {
        if let Some(w) = s.line.iter().find(|w| w.pid == caller) {
            return Err(Fail::Wait(w.ticket));
        }
        let ticket = TICKETS.fetch_add(1, Ordering::Relaxed);
        let monitor = db.monitor(Some(env), &caller);
        if monitor.is_none() {
            return Err(Fail::Msg(
                "the calling process is not alive; it does not wait for the handle".into(),
            ));
        }
        let urgent = mode == Mode::Close;
        let w = Waiter { pid: caller, ticket, monitor, urgent };
        if urgent {
            s.line.push_front(w);
        } else {
            s.line.push_back(w);
        }
        // Should the handle have come free meanwhile, the head (perhaps
        // this caller) is sent its turn now; and if a turn is pending, the
        // second in line watches it.
        dispatch(&mut s, Via::Env(env), Some((db, env)));
        watch(&mut s, Via::Env(env));
        return Err(Fail::Wait(ticket));
    }
    // Whatever kind of call takes the turn, it is taken: the line moves on
    // when this call ends.
    if granted_me {
        s.granted = None;
        s.watched = None;
        if let Some(i) = s.line.iter().position(|w| w.pid == caller) {
            if let Some(w) = s.line.remove(i) {
                if let Some(m) = w.monitor {
                    env.demonitor(db, &m);
                }
            }
        }
    }
    s.running = true;
    drop(s);
    let st = db.lock();
    Ok(Turn { st: Some(st), db, env, in_tx: is_owner })
}

fn aborted_error(first: &str) -> String {
    format!("the transaction was aborted by an earlier error ({first}); roll it back")
}

/// Run `f` on the graph with the turn. Inside the caller's transaction, a
/// failure aborts it: later calls are refused naming the first failure.
fn with<T>(
    db: &ResourceArc<DbResource>,
    env: Env,
    f: impl FnOnce(&mut Graph) -> Result<T, String>,
) -> Result<T, Fail> {
    let mut turn = enter(db, env, Mode::Normal)?;
    let in_tx = turn.in_tx;
    if in_tx {
        let first = db.sched().aborted.clone();
        if let Some(first) = first {
            return Err(Fail::Msg(aborted_error(&first)));
        }
    }
    let r = match turn.graph.as_mut() {
        Some(g) => f(g),
        None => Err("this graph is closed".to_string()),
    };
    if in_tx {
        if let Err(e) = &r {
            db.sched().aborted.get_or_insert_with(|| e.clone());
        }
    }
    r.map_err(Fail::Msg)
}

/// `with` for a statement that writes nothing (`Glider.health/2`'s): its
/// failure does not abort the caller's transaction, since nothing of the
/// transaction was touched (the engine rolls back a block only on a
/// failed write).
fn with_probe<T>(
    db: &ResourceArc<DbResource>,
    env: Env,
    f: impl FnOnce(&mut Graph) -> Result<T, String>,
) -> Result<T, Fail> {
    let mut turn = enter(db, env, Mode::Normal)?;
    if turn.in_tx {
        let first = db.sched().aborted.clone();
        if let Some(first) = first {
            return Err(Fail::Msg(aborted_error(&first)));
        }
    }
    match turn.graph.as_mut() {
        Some(g) => f(g).map_err(Fail::Msg),
        None => Err(Fail::Msg("this graph is closed".to_string())),
    }
}

impl DbResource {
    /// Take the graph's lock, recovering from poisoning.
    ///
    /// A panic inside one call poisons the mutex. Propagating that would turn a
    /// single bad query into a permanently dead handle, so the guard is
    /// recovered instead. glider commits transactionally, so the graph is not
    /// left half-written.
    fn lock(&self) -> MutexGuard<'_, State> {
        match self.state.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn sched(&self) -> MutexGuard<'_, Sched> {
        self.sched.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn damage(&self) -> MutexGuard<'_, Option<String>> {
        self.damage.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Report a read error kept by `read_error/1`, once, as the engine
    /// reports its own: the statement fails instead of running. `STATS`
    /// is the one statement the engine lets through with a read error
    /// pending, and so is this.
    fn report_damage(&self, src: Option<&str>) -> Result<(), String> {
        if src.is_some_and(|q| q.trim().eq_ignore_ascii_case("stats")) {
            return Ok(());
        }
        match self.damage().take() {
            Some(e) => Err(damaged(&e)),
            None => Ok(()),
        }
    }
}

/// The engine's words for a statement that met a read error.
fn damaged(e: &str) -> String {
    format!(
        "database image is damaged: {e}. Run `glider <db> verify`; \
         restore from a replica if it confirms the damage"
    )
}

fn new_handle(graph: Graph) -> ResourceArc<DbResource> {
    let metrics = Some((graph.telemetry_name(), graph.telemetry()));
    ResourceArc::new(DbResource {
        metrics: Mutex::new(metrics),
        state: Mutex::new(State { graph: Some(graph) }),
        sched: Mutex::new(Sched {
            owner: None,
            aborted: None,
            running: false,
            line: VecDeque::new(),
            granted: None,
            watched: None,
            dead_owner: false,
        }),
        replicators: Mutex::new(HashMap::new()),
        damage: Mutex::new(None),
    })
}

/// An Elixir term as a glider value: nil, booleans, integers, floats,
/// binaries and lists of those. Anything else is refused rather than
/// guessed at. `depth` is the number of lists around `t`: a list nested
/// deeper than glider lets any value be is refused here, with glider's own
/// message, before anything recurses over it.
fn term_value(t: Term, remaining: &mut u64, depth: usize) -> Result<Value, String> {
    if *remaining < 64 {
        return Err("parameter work_mem exceeded".into());
    }
    *remaining -= 64;
    match t.get_type() {
        TermType::Atom => {
            if t == atoms::nil().encode(t.get_env()) {
                Ok(Value::Null)
            } else if let Ok(b) = t.decode::<bool>() {
                Ok(Value::Bool(b))
            } else {
                Ok(Value::Text(t.atom_to_string().map_err(|_| "bad atom")?))
            }
        }
        TermType::Integer => t
            .decode::<i64>()
            .map(Value::Int)
            .map_err(|_| "integer parameter out of 64-bit range".to_string()),
        TermType::Float => t
            .decode::<f64>()
            .map(Value::Float)
            .map_err(|_| "bad float".into()),
        TermType::Binary => {
            let bytes = t.decode::<Binary>().map_err(|_| "bad binary")?;
            if bytes.len() as u64 > *remaining {
                return Err("parameter work_mem exceeded".into());
            }
            *remaining -= bytes.len() as u64;
            std::str::from_utf8(bytes.as_slice())
                .map(|s| Value::Text(s.to_owned()))
                .map_err(|_| "binary parameter is not valid UTF-8".into())
        }
        TermType::List => {
            if depth >= glider::value::MAX_DEPTH {
                return Err(glider::value::too_deep("list"));
            }
            let items: rustler::types::list::ListIterator = t.decode().map_err(|_| "bad list")?;
            let mut values = Vec::new();
            for item in items {
                values.push(term_value(item, remaining, depth + 1)?);
            }
            Ok(Value::List(values))
        }
        other => Err(format!("unsupported parameter value ({other:?})")),
    }
}

fn params_of(params: Term, remaining: &mut u64) -> Result<Vec<(String, Value)>, String> {
    let items: rustler::types::list::ListIterator =
        params.decode().map_err(|_| "bad parameters")?;
    let mut out = Vec::new();
    for item in items {
        if out.len() >= 1000 {
            return Err("too many query parameters".into());
        }
        let (key, value): (Binary, Term) = item.decode().map_err(|_| "bad parameter pair")?;
        if key.len() > 1024 || key.len() as u64 > *remaining {
            return Err("parameter name too long".into());
        }
        *remaining -= key.len() as u64;
        let key = std::str::from_utf8(key.as_slice())
            .map_err(|_| "parameter name is not UTF-8")?
            .to_owned();
        out.push((key, term_value(value, remaining, 0)?));
    }
    Ok(out)
}

fn source_of<'a>(binary: Binary<'a>) -> Result<&'a str, String> {
    if binary.len() > 1 << 20 {
        return Err("query source exceeds work_mem".into());
    }
    let src = std::str::from_utf8(binary.as_slice()).map_err(|_| "query is not UTF-8")?;
    // The transaction is the handle's and is owned by one process at a time
    // (`begin`, `commit`, `rollback` below). As text, BEGIN would turn
    // autocommit off for every process using the handle, with no owner to
    // roll it back when its process dies.
    if query::controls_transaction(src) {
        return Err(
            "BEGIN, COMMIT and ROLLBACK are not run as statements here: use Glider.transaction/2"
                .into(),
        );
    }
    Ok(src)
}

// -------------------------------------------------------------------- terms

fn atom_term<'a>(env: Env<'a>, name: &str) -> Term<'a> {
    Atom::from_str(env, name)
        .expect("atom table exhausted")
        .encode(env)
}

/// A glider `Value` as the corresponding Elixir term. Values are flat, so this
/// is total.
fn value_term<'a>(env: Env<'a>, v: &Value) -> Term<'a> {
    match v {
        Value::Null => atoms::nil().encode(env),
        Value::Bool(b) => b.encode(env),
        Value::Int(i) => i.encode(env),
        Value::Float(f) => f.encode(env),
        Value::Text(s) => s.encode(env),
        Value::List(items) => items
            .iter()
            .map(|i| value_term(env, i))
            .collect::<Vec<_>>()
            .encode(env),
    }
}

/// Properties as a map keyed by binary. See the note on atoms above.
fn props_term<'a>(env: Env<'a>, pairs: &[(String, Value)]) -> Term<'a> {
    let keys: Vec<Term<'a>> = pairs.iter().map(|(k, _)| k.encode(env)).collect();
    let values: Vec<Term<'a>> = pairs.iter().map(|(_, v)| value_term(env, v)).collect();
    Term::map_from_arrays(env, &keys, &values).expect("duplicate property key")
}

/// Build `%Glider.Node{}`. An Elixir struct is a map carrying `:__struct__`,
/// so this is constructed directly rather than through a NifStruct derive —
/// which would also force `props` to be a list of tuples instead of a map.
fn node_term<'a>(env: Env<'a>, g: &Graph, id: u64) -> Term<'a> {
    let labels: Vec<Term<'a>> = g.node_labels(id).iter().map(|l| l.encode(env)).collect();
    let keys = [
        atom_term(env, "__struct__"),
        atom_term(env, "id"),
        atom_term(env, "labels"),
        atom_term(env, "props"),
    ];
    let values = [
        atom_term(env, "Elixir.Glider.Node"),
        id.encode(env),
        labels.encode(env),
        props_term(env, &g.node_props(id)),
    ];
    Term::map_from_arrays(env, &keys, &values).expect("node struct")
}

/// Build `%Glider.Rel{}`, or `nil` if the edge has gone.
fn rel_term<'a>(env: Env<'a>, g: &Graph, id: u64) -> Term<'a> {
    let Some(e) = g.edge(id) else {
        return atoms::nil().encode(env);
    };
    let keys = [
        atom_term(env, "__struct__"),
        atom_term(env, "id"),
        atom_term(env, "type"),
        atom_term(env, "from"),
        atom_term(env, "to"),
        atom_term(env, "props"),
    ];
    let values = [
        atom_term(env, "Elixir.Glider.Rel"),
        id.encode(env),
        g.edge_type_name(id).unwrap_or("").encode(env),
        e.from.encode(env),
        e.to.encode(env),
        props_term(env, &g.edge_props(id)),
    ];
    Term::map_from_arrays(env, &keys, &values).expect("rel struct")
}

fn graph_term<'a>(
    env: Env<'a>,
    g: &Graph,
    nodes: &BTreeSet<u64>,
    edges: &BTreeSet<u64>,
) -> Term<'a> {
    let n: Vec<Term<'a>> = nodes.iter().map(|id| node_term(env, g, *id)).collect();
    let e: Vec<Term<'a>> = edges.iter().map(|id| rel_term(env, g, *id)).collect();
    let keys = [atom_term(env, "nodes"), atom_term(env, "edges")];
    let values = [n.encode(env), e.encode(env)];
    Term::map_from_arrays(env, &keys, &values).expect("graph map")
}

/// A map with atom keys. Keys here are fixed names, never user data.
fn map_term<'a>(env: Env<'a>, pairs: Vec<(&str, Term<'a>)>) -> Term<'a> {
    let keys: Vec<Term<'a>> = pairs.iter().map(|(k, _)| atom_term(env, k)).collect();
    let values: Vec<Term<'a>> = pairs.into_iter().map(|(_, v)| v).collect();
    Term::map_from_arrays(env, &keys, &values).expect("fixed keys")
}

fn opt_term<'a, T: Encoder>(env: Env<'a>, v: Option<T>) -> Term<'a> {
    match v {
        Some(v) => v.encode(env),
        None => atoms::nil().encode(env),
    }
}

/// The engine's report on one statement, and the name telemetry gives the
/// graph it ran against.
fn op_term<'a>(env: Env<'a>, r: &OpReport, db: &str) -> Term<'a> {
    map_term(
        env,
        vec![
            ("db", db.encode(env)),
            ("op", r.op.encode(env)),
            ("procedure", opt_term(env, r.procedure.as_deref())),
            ("rows", r.rows.encode(env)),
            ("touched", r.touched.encode(env)),
            ("page_reads", r.page_reads.encode(env)),
            ("page_writes", r.page_writes.encode(env)),
            ("page_hits", r.page_hits.encode(env)),
            ("page_misses", r.page_misses.encode(env)),
            ("duration_ns", opt_term(env, r.duration_ns)),
        ],
    )
}

fn db_metrics_term<'a>(env: Env<'a>, name: &str, m: &DbMetrics) -> Term<'a> {
    map_term(
        env,
        vec![
            ("name", name.encode(env)),
            ("nodes", m.nodes.encode(env)),
            ("edges", m.edges.encode(env)),
            ("bytes", m.bytes.encode(env)),
            ("memory_limit", opt_term(env, m.memory_limit)),
            ("page_size", m.page_size.encode(env)),
            ("resident_pages", m.resident_pages.encode(env)),
            ("allocated_pages", m.allocated_pages.encode(env)),
            ("log_bytes", m.log_bytes.encode(env)),
            ("page_reads", m.page_reads.encode(env)),
            ("page_writes", m.page_writes.encode(env)),
            ("page_hits", m.page_hits.encode(env)),
            ("page_misses", m.page_misses.encode(env)),
            ("evictions", m.evictions.encode(env)),
            ("hot_pages", m.hot_pages.encode(env)),
            ("hot_hits", m.hot_hits.encode(env)),
            ("promotions", m.promotions.encode(env)),
            ("demotions", m.demotions.encode(env)),
            ("prewarmed", m.prewarmed.encode(env)),
            ("commits", m.commits.encode(env)),
            ("rollbacks", m.rollbacks.encode(env)),
            ("checkpoints", m.checkpoints.encode(env)),
        ],
    )
}

/// Turn a QueryResult into the map Elixir wraps as `%Glider.Result{}`,
/// including the deduplicated graph projection.
fn result_term<'a>(
    env: Env<'a>,
    g: &Graph,
    r: &QueryResult,
    projection: bool,
    max_bytes: u64,
) -> Result<Term<'a>, String> {
    let mut node_ids: BTreeSet<u64> = BTreeSet::new();
    let mut edge_ids: BTreeSet<u64> = BTreeSet::new();

    // Preflight the optional endpoint projection before creating BEAM terms.
    let mut used = r.rows.iter().map(|row| query::row_bytes(row)).sum::<u64>();
    if projection {
        for value in r.rows.iter().flatten() {
            match api::classify(g, value) {
                Some(Entity::Node(id)) => {
                    node_ids.insert(id);
                }
                Some(Entity::Edge(id)) => {
                    edge_ids.insert(id);
                }
                None => {}
            }
        }
        for id in &edge_ids {
            if let Some(edge) = g.edge(*id) {
                node_ids.insert(edge.from);
                node_ids.insert(edge.to);
            }
        }
        for id in &node_ids {
            used = used.saturating_add(query::node_value(g, *id).memory_bytes().saturating_mul(2));
            if used > max_bytes {
                return Err("graph projection exceeds result byte cap".into());
            }
        }
        for id in &edge_ids {
            used = used.saturating_add(query::edge_value(g, *id).memory_bytes().saturating_mul(2));
            if used > max_bytes {
                return Err("graph projection exceeds result byte cap".into());
            }
        }
    }
    let rows: Vec<Term<'a>> = r
        .rows
        .iter()
        .map(|row| {
            let cells: Vec<Term<'a>> = row
                .iter()
                .map(|v| match api::classify(g, v) {
                    Some(Entity::Node(id)) => {
                        if projection {
                            node_ids.insert(id);
                        }
                        node_term(env, g, id)
                    }
                    Some(Entity::Edge(id)) => {
                        if projection {
                            edge_ids.insert(id);
                        }
                        rel_term(env, g, id)
                    }
                    None => value_term(env, v),
                })
                .collect();
            cells.encode(env)
        })
        .collect();

    // An edge whose endpoints are absent cannot be drawn, so pull them in.
    // This is why `MATCH ()-[r]->() RETURN r` still yields both endpoints.
    for eid in edge_ids.iter().copied().collect::<Vec<_>>() {
        if let Some(e) = g.edge(eid) {
            node_ids.insert(e.from);
            node_ids.insert(e.to);
        }
    }

    let columns: Vec<Term<'a>> = r.columns.iter().map(|c| c.encode(env)).collect();
    let message = match &r.message {
        Some(m) => m.encode(env),
        None => atoms::nil().encode(env),
    };

    let keys = [
        atom_term(env, "columns"),
        atom_term(env, "rows"),
        atom_term(env, "graph"),
        atom_term(env, "message"),
        atom_term(env, "touched"),
    ];
    let values = [
        columns.encode(env),
        rows.encode(env),
        graph_term(env, g, &node_ids, &edge_ids),
        message,
        r.touched.encode(env),
    ];
    Ok(Term::map_from_arrays(env, &keys, &values).expect("result map"))
}

// Cursor entities use the values captured in the spool, even if the source
// graph has since changed or closed. No database lock is needed to fetch.
fn snapshot_value_term<'a>(env: Env<'a>, value: &Value) -> Term<'a> {
    if let Value::Text(text) = value {
        if let Ok(j) = glider::value::parse_json(text) {
            if let Some(id) = j.get("id").and_then(|v| v.as_u64()) {
                if let Some(glider::value::Json::Object(props)) = j.get("props") {
                    let props = props
                        .iter()
                        .map(|(k, v)| (k.clone(), v.to_value()))
                        .collect::<Vec<_>>();
                    if let Some(glider::value::Json::Array(labels)) = j.get("labels") {
                        let labels = labels.iter().filter_map(|v| v.as_str()).collect::<Vec<_>>();
                        return map_term(
                            env,
                            vec![
                                ("__struct__", atom_term(env, "Elixir.Glider.Node")),
                                ("id", id.encode(env)),
                                ("labels", labels.encode(env)),
                                ("props", props_term(env, &props)),
                            ],
                        );
                    }
                    if let (Some(from), Some(to), Some(kind)) = (
                        j.get("from").and_then(|v| v.as_u64()),
                        j.get("to").and_then(|v| v.as_u64()),
                        j.get("type").and_then(|v| v.as_str()),
                    ) {
                        return map_term(
                            env,
                            vec![
                                ("__struct__", atom_term(env, "Elixir.Glider.Rel")),
                                ("id", id.encode(env)),
                                ("from", from.encode(env)),
                                ("to", to.encode(env)),
                                ("type", kind.encode(env)),
                                ("props", props_term(env, &props)),
                            ],
                        );
                    }
                }
            }
        }
    }
    value_term(env, value)
}

fn workspace(g: &Graph) -> Result<glider::budget::Lease, String> {
    glider::budget::ensure()
        .work
        .lease(g.query_memory())
        .ok_or_else(|| "busy: process query workspace budget exhausted".into())
}

struct LimitedWriter {
    bytes: Vec<u8>,
    max: u64,
}
impl std::io::Write for LimitedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if (self.bytes.len() as u64).saturating_add(bytes.len() as u64) > self.max {
            return Err(std::io::Error::other(
                "export exceeds work_mem; use export_file",
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub struct CursorResource {
    cursor: Mutex<Option<query::Cursor>>,
}
#[rustler::resource_impl]
impl Resource for CursorResource {}

#[rustler::nif(schedule = "DirtyIo")]
fn memory_budget(env: Env) -> Term {
    let b = glider::budget::ensure();
    let native = glider::budget::native();
    map_term(
        env,
        vec![
            ("limit_bytes", b.config.limit.encode(env)),
            ("budget_bytes", b.config.budget.encode(env)),
            ("cache_limit_bytes", b.cache.limit().encode(env)),
            ("cache_used_bytes", b.cache.used().encode(env)),
            ("work_limit_bytes", b.work.limit().encode(env)),
            ("work_used_bytes", b.work.used().encode(env)),
            ("beam_bytes", b.config.beam.encode(env)),
            ("native_held_bytes", native.map(|n| n.held).encode(env)),
            ("native_used_bytes", native.map(|n| n.used).encode(env)),
            ("native_free_bytes", native.map(|n| n.free).encode(env)),
            (
                "native_released_bytes",
                glider::budget::released().encode(env),
            ),
        ],
    )
}

#[rustler::nif(schedule = "DirtyIo")]
fn resize_cache(bytes: u64) -> u64 {
    glider::budget::ensure();
    glider::storage::pager::resize_shared_cache(bytes).unwrap_or(0)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn query_bounded<'a>(
    env: Env<'a>,
    db: ResourceArc<DbResource>,
    q: Binary<'a>,
    params: Term<'a>,
    max_rows: usize,
    max_bytes: u64,
    projection: bool,
    millis_steps: (u64, u64),
    probe: bool,
) -> Result<Term<'a>, Fail> {
    let q = source_of(q)?;
    let (max_millis, max_steps) = millis_steps;
    let run = |g: &mut Graph| {
        let _lease = workspace(g)?;
        let params = params_of(params, &mut (g.query_memory() / 8))?;
        let limits = query::QueryLimits {
            max_rows,
            max_bytes: max_bytes.min(g.query_memory() / 4),
            max_millis: (max_millis > 0).then_some(max_millis),
            max_steps: (max_steps > 0).then_some(max_steps),
        };
        let r = query::execute_capped(g, &q, &params, limits).map_err(|e| e.to_string())?;
        result_term(env, g, &r, projection, limits.max_bytes)
    };
    if probe {
        // A probe leaves a read error where it finds it: one the engine
        // recorded is moved here first, so the statement cannot take it.
        with_probe(&db, env, |g| {
            if let Some(e) = g.integrity_error() {
                db.damage().get_or_insert(e);
            }
            // One the statement met itself, the engine reported and cleared:
            // kept here too, so the next statement still reports it.
            run(g).inspect_err(|e| {
                if let Some(inner) = e.strip_prefix("database image is damaged: ") {
                    let inner = inner.split(". Run `glider <db> verify`").next().unwrap_or(inner);
                    db.damage().get_or_insert(inner.to_string());
                }
            })
        })
    } else {
        with(&db, env, |g| {
            db.report_damage(Some(q))?;
            run(g)
        })
    }
}

#[rustler::nif(schedule = "DirtyIo")]
fn cursor_open(
    env: Env,
    db: ResourceArc<DbResource>,
    q: Binary,
    params: Term,
    max_rows: usize,
    max_bytes: u64,
    max_millis: u64,
    max_steps: u64,
) -> Result<ResourceArc<CursorResource>, Fail> {
    let q = source_of(q)?;
    let cursor = with(&db, env, |g| {
        db.report_damage(Some(q))?;
        let _lease = workspace(g)?;
        let params = params_of(params, &mut (g.query_memory() / 8))?;
        query::Cursor::open(
            g,
            &q,
            &params,
            query::QueryLimits {
                max_rows,
                max_bytes: max_bytes.min(g.query_memory() / 4),
                max_millis: (max_millis > 0).then_some(max_millis),
                max_steps: (max_steps > 0).then_some(max_steps),
            },
        )
        .map_err(|e| e.to_string())
    })?;
    Ok(ResourceArc::new(CursorResource {
        cursor: Mutex::new(Some(cursor)),
    }))
}

#[rustler::nif(schedule = "DirtyIo")]
fn cursor_next<'a>(
    env: Env<'a>,
    cursor: ResourceArc<CursorResource>,
) -> Result<(Term<'a>, bool), String> {
    let mut state = cursor.cursor.lock().unwrap_or_else(|e| e.into_inner());
    let c = state.as_mut().ok_or("cursor is closed")?;
    let _lease = glider::budget::ensure()
        .work
        .lease(c.batch_workspace())
        .ok_or("busy: query workspace budget exhausted")?;
    let (result, done) = c.next_batch().map_err(|e| e.to_string())?;
    let rows = result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| snapshot_value_term(env, v))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let empty = Vec::<Term>::new();
    let graph = map_term(
        env,
        vec![("nodes", empty.encode(env)), ("edges", empty.encode(env))],
    );
    Ok((
        map_term(
            env,
            vec![
                ("columns", result.columns.encode(env)),
                ("rows", rows.encode(env)),
                ("graph", graph),
            ],
        ),
        done,
    ))
}

#[rustler::nif(schedule = "DirtyIo")]
fn cursor_close(cursor: ResourceArc<CursorResource>) -> Atom {
    cursor
        .cursor
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();
    atoms::ok()
}

#[rustler::nif(schedule = "DirtyIo")]
fn export_file(env: Env, db: ResourceArc<DbResource>, path: String) -> Result<Atom, Fail> {
    with(&db, env, |g| {
        db.report_damage(None)?;
        let _lease = workspace(g)?;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| e.to_string())?;
        let mut writer = std::io::BufWriter::new(file);
        query::export_jsonl_to(g, &mut writer).map_err(|e| e.to_string())?;
        std::io::Write::flush(&mut writer).map_err(|e| e.to_string())?;
        Ok(atoms::ok())
    })
}

#[rustler::nif(schedule = "DirtyIo")]
fn import_file(
    env: Env,
    db: ResourceArc<DbResource>,
    path: String,
    max_record_bytes: u64,
) -> Result<(usize, usize), Fail> {
    with(&db, env, |g| {
        db.report_damage(None)?;
        let _lease = workspace(g)?;
        let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
        query::import_jsonl_from(
            g,
            &mut std::io::BufReader::new(file),
            max_record_bytes.min(g.query_memory() / 8),
        )
        .map_err(|e| e.to_string())
    })
}

#[rustler::nif(schedule = "DirtyIo")]
fn write_batch(env: Env, db: ResourceArc<DbResource>, statements: Term) -> Result<usize, Fail> {
    with(&db, env, |g| {
        db.report_damage(None)?;
        let _lease = workspace(g)?;
        let items: rustler::types::list::ListIterator =
            statements.decode().map_err(|_| "bad write slice")?;
        let mut remaining = g.query_memory() / 8;
        let mut decoded = Vec::new();
        for item in items {
            if decoded.len() >= 1000 {
                return Err("write slice exceeds 1000 statements".into());
            }
            let (q, params): (Binary, Term) = item.decode().map_err(|_| "bad write pair")?;
            let q = source_of(q)?;
            // Account for both the source and parsed AST before making a copy.
            let charge = q.len() as u64 * 32;
            if charge > remaining {
                return Err("write slice exceeds work_mem".into());
            }
            remaining -= charge;
            decoded.push((q.to_owned(), params_of(params, &mut remaining)?));
        }
        query::execute_batch(g, &decoded).map_err(|e| e.to_string())
    })
}

// --------------------------------------------------------------------- NIFs

/// `max_bytes` for a memory graph: 0 means as much as the process budget
/// gives the BEAM's graphs, and never more.
fn memory_limit(max_bytes: u64) -> u64 {
    let budget = glider::budget::ensure();
    if max_bytes == 0 {
        budget.config.beam
    } else {
        max_bytes.min(budget.config.beam)
    }
}

fn memory_handle(mut g: Graph) -> ResourceArc<DbResource> {
    let budget = glider::budget::ensure();
    g.set_work_mem((32 << 20).min(budget.config.work / 2));
    new_handle(g)
}

/// An in-memory graph; `max_bytes` 0 means the machine's physical memory.
/// Past the limit, writes fail with "graph is full" and roll back. With
/// `log`, it keeps its log in memory, at most `log_cap` bytes (0: the
/// engine's default) of it committed and not yet shipped, so it can be
/// replicated.
#[rustler::nif]
fn open_memory(max_bytes: u64, log: bool, log_cap: u64) -> Result<ResourceArc<DbResource>, String> {
    let mut g = Graph::memory_with_limit(memory_limit(max_bytes));
    if log {
        g.enable_log(if log_cap == 0 { DEFAULT_LOG_CAP } else { log_cap })
            .map_err(|e| e.to_string())?;
    }
    Ok(memory_handle(g))
}

/// Opening reads a superblock, replays whatever log a crash left and loads
/// the hot list a previous open left, all of which waits on disk: DirtyIo.
/// Sizes of 0 mean the engine's defaults; `hot_size` 0 is no hot set.
#[rustler::nif(schedule = "DirtyIo")]
fn open_file(
    path: String,
    sync: Atom,
    cache_size: u64,
    work_mem: u64,
    checkpoint_bytes: u64,
    hot_size: u64,
) -> Result<ResourceArc<DbResource>, String> {
    let mode = if sync == atoms::always() {
        GliderSync::Always
    } else if sync == atoms::off() {
        GliderSync::Off
    } else {
        GliderSync::Normal
    };
    let budget = glider::budget::ensure();
    let d = OpenOptions::default();
    let opts = OpenOptions {
        sync: mode,
        cache_size: if cache_size == 0 {
            budget.config.cache
        } else {
            cache_size.min(budget.config.cache)
        },
        work_mem: if work_mem == 0 {
            (32 << 20).min(budget.config.work / 2)
        } else {
            work_mem.min(budget.config.work / 2)
        },
        checkpoint_bytes: if checkpoint_bytes == 0 {
            d.checkpoint_bytes
        } else {
            checkpoint_bytes
        },
        hot_size,
        ..d
    };
    let graph = Graph::open_opts(Path::new(&path), opts).map_err(|e| e.to_string())?;
    Ok(new_handle(graph))
}

/// Queries are unbounded — a whole-graph algorithm can run for minutes — so
/// this never touches a normal scheduler. `params` are `$name` values.
///
/// Returns `{:ok, {result, op}}` or `{:error, {reason, op | nil}}`, where
/// `op` is the engine's report on the statement (nil when it never ran:
/// bad parameters, a closed handle, an aborted transaction).
#[rustler::nif(schedule = "DirtyCpu")]
fn query<'a>(
    env: Env<'a>,
    db: ResourceArc<DbResource>,
    q: Binary<'a>,
    params: Term<'a>,
) -> Result<(Term<'a>, Term<'a>), (Fail, Term<'a>)> {
    let nil = atoms::nil().encode(env);
    let q = source_of(q).map_err(|e| (Fail::Msg(e), nil))?;
    let mut ran = None;
    let out = with(&db, env, |g| {
        ran = Some(g.telemetry_name());
        db.report_damage(Some(q))?;
        let _lease = workspace(g)?;
        let params = params_of(params, &mut (g.query_memory() / 8))?;
        let limits = query::QueryLimits {
            max_bytes: (8 << 20).min(g.query_memory() / 4),
            ..Default::default()
        };
        let r = query::execute_capped(g, &q, &params, limits).map_err(|e| e.to_string())?;
        result_term(env, g, &r, false, g.query_memory() / 4)
    });
    // Same thread as the statement: the engine's per-thread report is ours.
    let op = match (telemetry::last_op(), ran) {
        (Some(r), Some(name)) => op_term(env, &r, &name),
        _ => nil,
    };
    match out {
        Ok(result) => Ok((result, op)),
        Err(e) => Err((e, op)),
    }
}

/// The process-wide counters: statements by operation and outcome, rows,
/// touched, page traffic, the duration histogram. Atomics only: no lock, so
/// a normal scheduler.
#[rustler::nif]
fn telemetry_snapshot(env: Env) -> Term {
    let s = telemetry::snapshot();
    let queries: Vec<Term> = s
        .queries
        .iter()
        .map(|(op, ok, err)| {
            map_term(
                env,
                vec![
                    ("op", op.encode(env)),
                    ("ok", ok.encode(env)),
                    ("error", err.encode(env)),
                ],
            )
        })
        .collect();
    map_term(
        env,
        vec![
            ("queries", queries.encode(env)),
            ("rows", s.rows.encode(env)),
            ("touched", s.touched.encode(env)),
            ("page_reads", s.page_reads.encode(env)),
            ("page_writes", s.page_writes.encode(env)),
            ("page_hits", s.page_hits.encode(env)),
            ("page_misses", s.page_misses.encode(env)),
            ("duration_count", s.duration_count.encode(env)),
            ("duration_sum_ns", s.duration_sum_ns.encode(env)),
            (
                "duration_bounds",
                telemetry::DURATION_BOUNDS.to_vec().encode(env),
            ),
            ("duration_buckets", s.duration_buckets.encode(env)),
        ],
    )
}

/// `(name, metrics)` for each open handle. A metrics read never waits (it
/// is scraped on a timer by something that cannot know a long statement is
/// running): it reads the graph when nobody is using it, and otherwise
/// reports what the last read found (at open, at the latest).
fn db_list(dbs: &[ResourceArc<DbResource>]) -> Vec<(String, DbMetrics)> {
    dbs.iter().filter_map(|db| metrics_of(db)).collect()
}

fn metrics_of(db: &DbResource) -> Option<(String, DbMetrics)> {
    if let Ok(st) = db.state.try_lock() {
        let fresh = st.graph.as_ref().map(|g| (g.telemetry_name(), g.telemetry()));
        drop(st);
        let mut kept = db.metrics.lock().unwrap_or_else(|e| e.into_inner());
        *kept = fresh.clone();
        return fresh;
    }
    db.metrics.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// One graph's counts, size, cache and commit counters.
#[rustler::nif(schedule = "DirtyIo")]
fn db_metrics(env: Env, db: ResourceArc<DbResource>) -> Result<Term, String> {
    let (name, m) = metrics_of(&db).ok_or("this graph is closed")?;
    Ok(db_metrics_term(env, &name, &m))
}

/// Process counters and `dbs` in the Prometheus text format.
#[rustler::nif(schedule = "DirtyIo")]
fn metrics_prometheus(dbs: Vec<ResourceArc<DbResource>>) -> String {
    telemetry::prometheus(&db_list(&dbs))
}

/// Process counters and `dbs` as an OTLP/HTTP JSON metrics request.
#[rustler::nif(schedule = "DirtyIo")]
fn metrics_otlp(dbs: Vec<ResourceArc<DbResource>>, service: String) -> String {
    let res = telemetry::default_resource(&service);
    let now = telemetry::now_unix_ns().unwrap_or(0);
    telemetry::otlp_metrics_json(&res, now, &db_list(&dbs))
}

/// Start the engine's own OTLP exporter from the `OTEL_*` environment, with
/// spans on or off. Returns whether one is running.
#[rustler::nif]
fn start_exporter(service: String, traces: bool) -> Result<bool, String> {
    telemetry::otlp::install_from_env_signals(&service, traces)
}

/// Push the engine exporter's pending spans and metrics now: a blocking HTTP
/// round trip, so DirtyIo.
#[rustler::nif(schedule = "DirtyIo")]
fn flush_exporter() -> Atom {
    telemetry::otlp::flush();
    atoms::ok()
}

#[rustler::nif(schedule = "DirtyCpu")]
fn schema(env: Env, db: ResourceArc<DbResource>) -> Result<String, Fail> {
    with(&db, env, api::schema_json)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn expand<'a>(
    env: Env<'a>,
    db: ResourceArc<DbResource>,
    id: u64,
    limit: usize,
) -> Result<Term<'a>, Fail> {
    with(&db, env, |g| {
        if g.node(id).is_none() {
            return Err(format!("no node with id {}", id));
        }
        let mut nodes: BTreeSet<u64> = BTreeSet::new();
        let mut edges: BTreeSet<u64> = BTreeSet::new();
        nodes.insert(id);
        for a in g.neighbors_limited(id, Dir::Both, limit.min(10_000)) {
            edges.insert(a.edge);
            nodes.insert(a.other);
        }
        Ok(graph_term(env, g, &nodes, &edges))
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn import_jsonl(
    env: Env,
    db: ResourceArc<DbResource>,
    jsonl: Binary,
) -> Result<(usize, usize), Fail> {
    with(&db, env, |g| {
        db.report_damage(None)?;
        let _lease = workspace(g)?;
        if jsonl.len() as u64 > g.query_memory() / 8 {
            return Err("import exceeds work_mem; use import_file".into());
        }
        query::import_jsonl_from(
            g,
            &mut std::io::Cursor::new(jsonl.as_slice()),
            (1 << 20).min(g.query_memory() / 8),
        )
        .map_err(|e| e.to_string())
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn export_jsonl(env: Env, db: ResourceArc<DbResource>) -> Result<String, Fail> {
    with(&db, env, |g| {
        db.report_damage(None)?;
        let _lease = workspace(g)?;
        let mut writer = LimitedWriter {
            bytes: Vec::new(),
            max: g.query_memory() / 4,
        };
        query::export_jsonl_to(g, &mut writer).map_err(|e| e.to_string())?;
        String::from_utf8(writer.bytes).map_err(|e| e.to_string())
    })
}

/// Flushing waits on the filesystem.
#[rustler::nif(schedule = "DirtyIo")]
fn checkpoint(env: Env, db: ResourceArc<DbResource>) -> Result<Atom, Fail> {
    with(&db, env, |g| {
        if g.uncommitted() > 0 {
            return Err("cannot checkpoint inside a transaction".into());
        }
        g.checkpoint().map_err(|e| e.to_string())
    })?;
    Ok(atoms::ok())
}

/// The storage read error the engine has recorded and not yet reported,
/// read without clearing it and without touching any transaction (it waits
/// only for a call running now, not for another process's transaction or
/// the line). The engine's own record is taken when read, so it is kept on
/// the handle, and the next statement reports it as the engine would have.
/// A native function because reading it through a statement is what clears
/// it.
#[rustler::nif(schedule = "DirtyIo")]
fn read_error(env: Env, db: ResourceArc<DbResource>) -> Result<Option<String>, Fail> {
    let mut turn = enter(&db, env, Mode::Peek)?;
    let Some(g) = turn.graph.as_mut() else {
        return Err("this graph is closed".into());
    };
    let mut kept = db.damage();
    if let Some(e) = g.integrity_error() {
        kept.get_or_insert(e);
    }
    Ok(kept.clone())
}

/// Start a transaction owned by the calling process.
#[rustler::nif(schedule = "DirtyIo")]
fn begin(env: Env, db: ResourceArc<DbResource>) -> Result<Atom, Fail> {
    let caller = env.pid();
    let mut turn = enter(&db, env, Mode::Normal)?;
    if turn.in_tx {
        return Err("a transaction is already open in this process".into());
    }
    if turn.graph.is_none() {
        return Err("this graph is closed".into());
    }
    // Ownership is tied to a live process before anything is opened: a
    // caller that cannot be monitored takes nothing. (A caller that dies
    // after this point is monitored: `down` rolls back.)
    let Some(mon) = env.monitor(&db, &caller) else {
        return Err("the calling process is not alive; no transaction was opened".into());
    };
    let g = turn.graph.as_mut().expect("checked above");
    // A block the engine can see, not `autocommit = false`: see the header.
    if let Err(e) = g.begin() {
        env.demonitor(&db, &mon);
        return Err(Fail::Msg(e.to_string()));
    }
    let mut s = db.sched();
    s.owner = Some((caller, Some(mon)));
    s.aborted = None;
    Ok(atoms::ok())
}

fn end_tx(env: Env, db: &ResourceArc<DbResource>, commit: bool) -> Result<Atom, Fail> {
    let mut turn = enter(db, env, Mode::Normal)?;
    if !turn.in_tx {
        return Err("no transaction is open".into());
    }
    let aborted = db.sched().aborted.take();
    let r = match turn.graph.as_mut() {
        Some(g) => {
            // Either ends the `begin()` block and puts autocommit back.
            if commit && aborted.is_none() {
                g.commit().map_err(|e| e.to_string())
            } else {
                g.rollback().map_err(|e| e.to_string())
            }
        }
        None => Ok(()),
    };
    let owner = db.sched().owner.take();
    if let Some((_, Some(mon))) = owner {
        env.demonitor(db, &mon);
    }
    // Letting go of the turn hands the handle to the head of the line.
    drop(turn);
    r?;
    if let (true, Some(first)) = (commit, aborted) {
        return Err(Fail::Msg(format!(
            "nothing was committed: the transaction was rolled back because a statement in it failed ({first})"
        )));
    }
    Ok(atoms::ok())
}

#[rustler::nif(schedule = "DirtyIo")]
fn commit(env: Env, db: ResourceArc<DbResource>) -> Result<Atom, Fail> {
    end_tx(env, &db, true)
}

#[rustler::nif(schedule = "DirtyIo")]
fn rollback(env: Env, db: ResourceArc<DbResource>) -> Result<Atom, Fail> {
    end_tx(env, &db, false)
}

/// The first error that failed a statement of the caller's open
/// transaction, if one did: such a transaction will not commit. Reads the
/// line's state only, held for a moment: a normal scheduler.
#[rustler::nif]
fn transaction_failure(env: Env, db: ResourceArc<DbResource>) -> Option<String> {
    let s = db.sched();
    match &s.owner {
        Some((p, _)) if *p == env.pid() => s.aborted.clone(),
        _ => None,
    }
}

/// Whether the calling process holds an open transaction on this handle.
#[rustler::nif]
fn in_transaction(env: Env, db: ResourceArc<DbResource>) -> bool {
    let s = db.sched();
    s.owner
        .as_ref()
        .map(|(p, _)| *p == env.pid())
        .unwrap_or(false)
}

/// How many processes are waiting in the handle's line.
#[rustler::nif]
fn waiting(db: ResourceArc<DbResource>) -> usize {
    db.sched().line.len()
}

/// A waiter whose time ran out asks to leave the line: `left` if it has
/// (another process's transaction is open, so the wait was for it),
/// `granted` if its turn has been sent meanwhile (it calls again), and
/// `waiting` if what it waits behind is only a running call or the line,
/// not a transaction (it keeps its place).
#[rustler::nif]
fn leave(env: Env, db: ResourceArc<DbResource>, ticket: u64, why: Atom) -> Atom {
    let caller = env.pid();
    let mut s = db.sched();
    let abandon = why == atoms::abandon();
    let force = abandon || why == atoms::any();
    if matches!(s.granted, Some((p, _)) if p == caller) {
        if !abandon {
            return atoms::granted();
        }
        // It will not come for the turn it was sent (it raised): the turn
        // goes to the next.
        s.granted = None;
        s.watched = None;
    }
    let Some(i) = s.line.iter().position(|w| w.ticket == ticket && w.pid == caller) else {
        // Not in the line (its turn came and went, or the handle closed):
        // calling again finds out.
        return atoms::granted();
    };
    let tx = matches!(&s.owner, Some((p, _)) if *p != caller);
    if !tx && !force {
        return atoms::waiting();
    }
    if let Some(w) = s.line.remove(i) {
        if let Some(m) = w.monitor {
            env.demonitor(&db, &m);
        }
    }
    if s.watched == Some(caller) {
        s.watched = None;
    }
    dispatch(&mut s, Via::Env(env), Some((&db, env)));
    watch(&mut s, Via::Env(env));
    atoms::left()
}

/// The watcher of a pending turn (see `watch`) asks for it to be passed on.
/// If the head has held its turn untaken for `hold_ms` or more, it goes to
/// the back of the line (it is still waiting; calling, it finds its place)
/// and the turn goes to the next: `ok`. If the hold has not run out,
/// `{later, ms}`. If no turn is pending (it was taken), `ok`.
#[rustler::nif]
fn pass_over<'a>(env: Env<'a>, db: ResourceArc<DbResource>, ticket: u64, hold_ms: u64) -> Term<'a> {
    let caller = env.pid();
    let mut s = db.sched();
    let _ = ticket;
    if let Some((head, at)) = s.granted {
        if head != caller && !s.running {
            let hold = Duration::from_millis(hold_ms);
            let held = at.elapsed();
            if held < hold {
                let left = (hold - held).as_millis() as u64 + 1;
                return (atoms::later(), left).encode(env);
            }
            if let Some(i) = s.line.iter().position(|w| w.pid == head) {
                if let Some(w) = s.line.remove(i) {
                    s.line.push_back(w);
                }
            }
            s.granted = None;
            s.watched = None;
            dispatch(&mut s, Via::Env(env), Some((&db, env)));
        }
    }
    if s.watched == Some(caller) {
        s.watched = None;
    }
    watch(&mut s, Via::Env(env));
    atoms::ok().encode(env)
}

/// Act on a replicator's request now, for a handle that may sit idle
/// (see glider's docs/REPLICATION.md).
#[rustler::nif(schedule = "DirtyIo")]
fn poll_replication(env: Env, db: ResourceArc<DbResource>) -> Result<Atom, Fail> {
    with(&db, env, |g| {
        g.poll_replication().map_err(|e| e.to_string())
    })?;
    Ok(atoms::ok())
}

/// Drop the graph now rather than at garbage collection, releasing the file
/// lock so the path can be reopened. An open transaction is rolled back.
/// Idempotent.
#[rustler::nif(schedule = "DirtyIo")]
fn close(env: Env, db: ResourceArc<DbResource>) -> Result<Atom, Fail> {
    // Waits, in line like any call, only for a call running now: ahead of
    // the line, and not for another process's transaction (it rolls it
    // back).
    let mut turn = enter(&db, env, Mode::Close)?;
    let owner = {
        let mut s = db.sched();
        s.aborted = None;
        s.dead_owner = false;
        s.owner.take()
    };
    if let Some(g) = turn.graph.as_mut() {
        if owner.is_some() {
            let _ = g.rollback();
        }
    }
    if let Some((_, Some(mon))) = owner {
        env.demonitor(&db, &mon);
    }
    turn.graph = None;
    *db.metrics.lock().unwrap_or_else(|e| e.into_inner()) = None;
    // Everyone in the line is woken: calling again, each is told the graph
    // is closed.
    {
        let mut s = db.sched();
        s.granted = None;
        s.watched = None;
        for w in s.line.drain(..) {
            if let Some(m) = w.monitor {
                env.demonitor(&db, &m);
            }
            send_turn(Via::Env(env), w.pid, w.ticket);
        }
    }
    drop(turn);
    // Its page cache and buffers are free in the allocator: back to the OS.
    glider::budget::after_operation(true);
    Ok(atoms::ok())
}

#[rustler::nif]
fn version() -> &'static str {
    glider::VERSION
}

/// The kind of legacy (pre-paged) file at `path`, or nothing if it is a paged
/// database, absent, or not glider's at all. A stat and a header read.
#[rustler::nif(schedule = "DirtyIo")]
fn legacy_kind(path: String) -> Option<String> {
    glider::legacy::detect(Path::new(&path)).map(|k| k.to_string())
}

/// Convert a legacy log-format database into a paged one, in place: the new
/// database is built beside the old under `<path>.migrating`, then swapped in,
/// and the original is kept as `<path>.legacy.bak`. Returns the node and edge
/// counts copied. Reads and writes the whole graph, so DirtyIo.
#[rustler::nif(schedule = "DirtyIo")]
fn migrate(path: String) -> Result<(u64, u64), String> {
    let db = Path::new(&path);
    if glider::legacy::detect(db).is_none() {
        return Err(format!(
            "{path} is not a legacy glider file; nothing to migrate"
        ));
    }
    let old =
        glider::legacy::graph::Graph::open(db, GliderSync::Normal).map_err(|e| e.to_string())?;
    let tmp = format!("{path}.migrating");
    for suffix in ["", "-wal", "-data", ".lock"] {
        let _ = std::fs::remove_file(format!("{tmp}{suffix}"));
    }
    let mut g = Graph::open(Path::new(&tmp), GliderSync::Off).map_err(|e| e.to_string())?;
    g.import_legacy(&old).map_err(|e| e.to_string())?;
    g.checkpoint().map_err(|e| e.to_string())?;
    let (n, e) = (g.node_count() as u64, g.edge_count() as u64);
    drop(g);
    drop(old);
    std::fs::rename(db, format!("{path}.legacy.bak")).map_err(|e| e.to_string())?;
    for (from, to) in [
        (tmp.clone(), path.clone()),
        (format!("{tmp}-wal"), format!("{path}-wal")),
        (format!("{tmp}-data"), format!("{path}-data")),
    ] {
        if Path::new(&from).exists() {
            std::fs::rename(&from, &to).map_err(|e| e.to_string())?;
        }
    }
    let _ = std::fs::remove_file(format!("{tmp}.lock"));
    let _ = std::fs::remove_file(format!("{path}.lock"));
    Ok((n, e))
}

// ------------------------------------------------------------- replication
//
// glider-stream's paged replication (glider's src/stream/paged.rs): base
// snapshots plus the write-ahead log, uploaded to S3, a directory or an exec:
// command, and restored from there. Every call does network or disk I/O and
// can take a while, so all of them run on the dirty I/O schedulers. Options
// arrive as a map with string keys (never atoms; see 3. above).

fn opt_str(opts: &HashMap<String, Term>, k: &str) -> Option<String> {
    opts.get(k)
        .and_then(|t| t.decode::<String>().ok())
        .filter(|s| !s.is_empty())
}

fn opt_u64(opts: &HashMap<String, Term>, k: &str) -> Option<u64> {
    opts.get(k).and_then(|t| t.decode::<u64>().ok())
}

fn opt_bool(opts: &HashMap<String, Term>, k: &str) -> Option<bool> {
    opts.get(k).and_then(|t| t.decode::<bool>().ok())
}

fn replica_config(url: &str, opts: &HashMap<String, Term>) -> ReplicaConfig {
    let mut rc = ReplicaConfig {
        url: url.to_string(),
        min_bytes: 0,
        ..ReplicaConfig::default()
    };
    rc.endpoint = opt_str(opts, "endpoint");
    if let Some(r) = opt_str(opts, "region") {
        rc.region = r;
    }
    rc.access_key = opt_str(opts, "access_key_id");
    rc.secret_key = opt_str(opts, "secret_access_key");
    rc.spool = opt_str(opts, "spool");
    if let Some(n) = opt_u64(opts, "min_bytes") {
        rc.min_bytes = n;
    }
    if let Some(s) = opt_u64(opts, "snapshot_interval") {
        rc.snapshot_interval = Duration::from_secs(s);
    }
    if let Some(s) = opt_u64(opts, "retention") {
        rc.retention = Duration::from_secs(s);
    }
    if let Some(b) = opt_bool(opts, "retention_enabled") {
        rc.retention_enabled = b;
    }
    rc
}

fn paged_replicator(
    db: &str,
    url: &str,
    opts: &HashMap<String, Term>,
) -> Result<PagedReplicator, String> {
    if !glider::replica::is_paged(Path::new(db)) {
        return Err(format!(
            "{db} is not a paged database (files from before paged storage replicate with glider-stream)"
        ));
    }
    let rc = replica_config(url, opts);
    let spool = rc
        .spool
        .clone()
        .map(PathBuf::from)
        .unwrap_or_else(|| paged::default_spool(Path::new(db), url));
    let backend = stream_config::open_backend(&rc).map_err(|e| e.to_string())?;
    Ok(PagedReplicator::new(Path::new(db), spool, backend, rc))
}

fn backend_for(
    url: &str,
    opts: &HashMap<String, Term>,
) -> Result<std::sync::Arc<dyn glider::stream::backend::Backend>, String> {
    stream_config::open_backend(&replica_config(url, opts)).map_err(|e| e.to_string())
}

/// One replication pass over a paged database file: the tailer ships into
/// the spool, then what it completed is uploaded. With `force_snapshot` a new
/// base is taken now; with `enforce_retention` retention runs afterwards.
/// A writer holding the file open in this VM must poll for replication while
/// a base is copied (`Glider.Replication.sync/3` does, given `db:`).
#[rustler::nif(schedule = "DirtyIo")]
fn replication_sync<'a>(
    env: Env<'a>,
    db: String,
    url: String,
    opts: HashMap<String, Term<'a>>,
    force_snapshot: bool,
    enforce_retention: bool,
) -> Result<Term<'a>, String> {
    let r = paged_replicator(&db, &url, &opts)?;
    let s = r
        .sync(force_snapshot, enforce_retention)
        .map_err(|e| e.to_string())?;
    let lag = r.lag(&s.generation).ok();
    Ok(sync_report(env, &s, lag))
}

/// Delete bases, log and idle generations past the retention period.
#[rustler::nif(schedule = "DirtyIo")]
fn replication_enforce_retention(
    db: String,
    url: String,
    opts: HashMap<String, Term>,
) -> Result<usize, String> {
    paged_replicator(&db, &url, &opts)?
        .enforce_retention()
        .map_err(|e| e.to_string())
}

/// Committed log not yet in the backend, in bytes.
#[rustler::nif(schedule = "DirtyIo")]
fn replication_lag(db: String, url: String, opts: HashMap<String, Term>) -> Result<u64, String> {
    let r = paged_replicator(&db, &url, &opts)?;
    let gen = glider::replica::generation_hex(Path::new(&db)).map_err(|e| e.to_string())?;
    r.lag(&gen).map_err(|e| e.to_string())
}

/// Rebuild a paged database at `out` from the newest base at or before
/// `as_of` (unix seconds; nil for now) and the log after it. Open the result
/// to finish: opening replays the log.
#[rustler::nif(schedule = "DirtyIo")]
fn replication_restore<'a>(
    env: Env<'a>,
    url: String,
    out: String,
    generation: Option<String>,
    as_of: Option<u64>,
    opts: HashMap<String, Term<'a>>,
) -> Result<Term<'a>, String> {
    if Path::new(&out).exists() {
        return Err(format!("{out} already exists; refusing to overwrite"));
    }
    let backend = backend_for(&url, &opts)?;
    let r = paged::restore(
        backend.as_ref(),
        generation.as_deref(),
        as_of,
        Path::new(&out),
    )
    .map_err(|e| e.to_string())?;
    Ok(restore_report(env, &r))
}

/// Generations of paged replicas in the backend, least recently active first.
#[rustler::nif(schedule = "DirtyIo")]
fn replication_generations(
    url: String,
    opts: HashMap<String, Term>,
) -> Result<Vec<String>, String> {
    let backend = backend_for(&url, &opts)?;
    paged::generations(backend.as_ref()).map_err(|e| e.to_string())
}

/// What the backend holds for one generation.
#[rustler::nif(schedule = "DirtyIo")]
fn replication_listing<'a>(
    env: Env<'a>,
    url: String,
    generation: String,
    opts: HashMap<String, Term<'a>>,
) -> Result<Term<'a>, String> {
    let backend = backend_for(&url, &opts)?;
    let l = paged::listing(backend.as_ref(), &generation).map_err(|e| e.to_string())?;
    let bases: Vec<Term<'a>> = l
        .bases
        .iter()
        .map(|b| {
            map_term(
                env,
                vec![
                    ("lsn", b.lsn.encode(env)),
                    ("epoch", b.epoch.encode(env)),
                    ("ts", b.ts.encode(env)),
                    ("bytes", b.bytes.encode(env)),
                ],
            )
        })
        .collect();
    let segments: Vec<Term<'a>> = l
        .segments
        .iter()
        .map(|s| {
            map_term(
                env,
                vec![
                    ("offset", s.seg.offset.encode(env)),
                    ("len", s.seg.len.encode(env)),
                    ("ts", s.seg.ts.encode(env)),
                ],
            )
        })
        .collect();
    Ok(map_term(
        env,
        vec![
            ("generation", l.generation.encode(env)),
            ("bases", bases.encode(env)),
            ("segments", segments.encode(env)),
            ("complete_to", l.complete_to().encode(env)),
            ("log_bytes", l.log_bytes().encode(env)),
            ("last_ts", l.last_ts().encode(env)),
        ],
    ))
}

// ------------------------------------------------------ memory replication
//
// The same replicas, shipped from a memory database with a log
// (glider's src/stream/memory.rs) and restored into one. Same options, same
// report.

fn sync_report<'a>(env: Env<'a>, s: &paged::SyncReport, lag: Option<u64>) -> Term<'a> {
    map_term(
        env,
        vec![
            ("generation", s.generation.encode(env)),
            ("bases_uploaded", s.bases_uploaded.encode(env)),
            ("segments_uploaded", s.segments_uploaded.encode(env)),
            ("bytes", s.bytes.encode(env)),
            ("deleted", s.deleted.encode(env)),
            ("lag_bytes", opt_term(env, lag)),
        ],
    )
}

fn restore_report<'a>(env: Env<'a>, r: &glider::replica::RestoreReport) -> Term<'a> {
    map_term(
        env,
        vec![
            ("generation", r.generation.encode(env)),
            ("base_lsn", r.base.lsn.encode(env)),
            ("base_ts", r.base.ts.encode(env)),
            ("segments", r.segments.encode(env)),
            ("through", r.through.encode(env)),
        ],
    )
}

/// The handle's replicator for `url`, configured by `rc` as it is now.
fn memory_replicator(
    db: &DbResource,
    url: &str,
    rc: ReplicaConfig,
) -> Result<Arc<Mutex<MemoryReplicator>>, String> {
    let backend = stream_config::open_backend(&rc).map_err(|e| e.to_string())?;
    let key = format!("{url}\n{}", rc.endpoint.as_deref().unwrap_or(""));
    let mut reps = db.replicators.lock().unwrap_or_else(|e| e.into_inner());
    let rep = reps
        .entry(key)
        .or_insert_with(|| Arc::new(Mutex::new(MemoryReplicator::new(backend.clone(), rc.clone()))))
        .clone();
    drop(reps);
    {
        let mut r = rep.lock().unwrap_or_else(|e| e.into_inner());
        r.backend = backend;
        r.cfg = rc;
    }
    Ok(rep)
}

/// The generation (as keys spell it) and last commit of a memory graph with
/// a log.
fn memory_position(db: &DbResource) -> Result<(String, u64), String> {
    let st = db.lock();
    let g = st.graph.as_ref().ok_or("this graph is closed")?;
    let (_, committed) = g.log_span().ok_or_else(|| {
        if g.is_persistent() {
            "a file database replicates from its files: give its path".to_string()
        } else {
            "this graph keeps no log: open it with log: true to replicate it".to_string()
        }
    })?;
    Ok((glider::replica::generation_name(&g.generation()), committed))
}

/// Answer on a thread of our own, not a scheduler: `f` may wait for the
/// graph's lock (behind a running statement) and for a remote store. The
/// NIF returns `{:glider_reply, id}` at once and the thread sends
/// `{:glider_reply, id, result}`, which `Glider.Turn.reply/1` receives.
fn answer_later<F>(env: Env, f: F) -> Term
where
    F: for<'b> FnOnce(Env<'b>) -> Term<'b> + Send + 'static,
{
    let pid = env.pid();
    let id = TICKETS.fetch_add(1, Ordering::Relaxed);
    std::thread::spawn(move || {
        let mut owned = rustler::OwnedEnv::new();
        let _ = owned.send_and_clear(&pid, |e| {
            let r = f(e);
            (atoms::glider_reply(), id, r).encode(e)
        });
    });
    (atoms::glider_reply(), id).encode(env)
}

fn outcome_term<'b, T: Encoder>(env: Env<'b>, r: Result<T, String>) -> Term<'b> {
    match r {
        Ok(v) => (atoms::ok(), v).encode(env),
        Err(e) => (rustler::types::atom::error(), e).encode(env),
    }
}

/// One pass over a memory database: capture under the handle's mutex,
/// upload without it, acknowledge under it again, all on a thread of its
/// own (see `answer_later`): waiting for the mutex behind a running
/// statement holds no scheduler. The mutex is taken directly, not through
/// the line: a capture leaves an open transaction out, so a pass need not
/// wait for one.
#[rustler::nif]
fn memory_replication_sync<'a>(
    env: Env<'a>,
    db: ResourceArc<DbResource>,
    url: String,
    opts: HashMap<String, Term<'a>>,
    force_snapshot: bool,
    enforce_retention: bool,
) -> Term<'a> {
    let rc = replica_config(&url, &opts);
    answer_later(env, move |e| {
        let pass = || -> Result<(paged::SyncReport, Option<u64>), String> {
            memory_position(&db)?;
            let rep = memory_replicator(&db, &url, rc)?;
            let rep = rep.lock().unwrap_or_else(|e| e.into_inner());
            let s = rep
                .sync_with(
                    &mut |f| {
                        let mut st = db.lock();
                        match st.graph.as_mut() {
                            Some(g) => {
                                f(g);
                                Ok(())
                            }
                            None => Err(std::io::Error::other("this graph is closed")),
                        }
                    },
                    force_snapshot,
                    enforce_retention,
                )
                .map_err(|e| e.to_string())?;
            let lag = db.lock().graph.as_ref().and_then(|g| rep.lag(g));
            Ok((s, lag))
        };
        match pass() {
            Ok((s, lag)) => (atoms::ok(), sync_report(e, &s, lag)).encode(e),
            Err(m) => (rustler::types::atom::error(), m).encode(e),
        }
    })
}

/// Committed log of a memory database not yet in the backend, in bytes
/// (on a thread of its own, as `memory_replication_sync`).
#[rustler::nif]
fn memory_replication_lag<'a>(
    env: Env<'a>,
    db: ResourceArc<DbResource>,
    url: String,
    opts: HashMap<String, Term<'a>>,
) -> Term<'a> {
    let rc = replica_config(&url, &opts);
    answer_later(env, move |e| {
        let r = (|| {
            let (gen, committed) = memory_position(&db)?;
            let backend = stream_config::open_backend(&rc).map_err(|e| e.to_string())?;
            let l = paged::listing(backend.as_ref(), &gen).map_err(|e| e.to_string())?;
            Ok(stream_memory::lag(&l, committed))
        })();
        outcome_term(e, r)
    })
}

/// Retention for a memory database's replica, never touching the
/// generation the database is on (on a thread of its own).
#[rustler::nif]
fn memory_replication_enforce_retention<'a>(
    env: Env<'a>,
    db: ResourceArc<DbResource>,
    url: String,
    opts: HashMap<String, Term<'a>>,
) -> Term<'a> {
    let rc = replica_config(&url, &opts);
    answer_later(env, move |e| {
        let r = (|| {
            let (gen, _) = memory_position(&db)?;
            let backend = stream_config::open_backend(&rc).map_err(|e| e.to_string())?;
            paged::expire(backend.as_ref(), &gen, rc.retention).map_err(|e| e.to_string())
        })();
        outcome_term(e, r)
    })
}

/// A memory graph from the newest base at or before `as_of` and the log
/// after it: an open handle, on the replica's lineage, with a log (at most
/// `log_cap` bytes unshipped; 0 for the default) carrying on where the
/// replay ended. A replica that does not fit `max_bytes` is an error and
/// leaves nothing allocated.
#[rustler::nif(schedule = "DirtyIo")]
fn memory_replication_restore<'a>(
    env: Env<'a>,
    url: String,
    generation: Option<String>,
    as_of: Option<u64>,
    max_bytes: u64,
    log_cap: u64,
    opts: HashMap<String, Term<'a>>,
) -> Result<(ResourceArc<DbResource>, Term<'a>), String> {
    let backend = backend_for(&url, &opts)?;
    let (g, r) = stream_memory::restore(
        backend.as_ref(),
        generation.as_deref(),
        as_of,
        memory_limit(max_bytes),
        if log_cap == 0 { DEFAULT_LOG_CAP } else { log_cap },
    )
    .map_err(|e| e.to_string())?;
    Ok((memory_handle(g), restore_report(env, &r)))
}

fn load(_env: Env, _info: Term) -> bool {
    glider::budget::ensure();
    true
}

rustler::init!("Elixir.Glider.Native", load = load);
