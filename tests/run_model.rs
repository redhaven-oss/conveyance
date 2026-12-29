//! A model of a run with two workers: its claims, the reads of its source, its staged batches,
//! its applied batches, and its end. Stateright checks the properties in each order of their
//! steps, with a crash of a worker or an error of a statement at any step, and a resume after it.
//!
//! A step is the code of one task between two `.await`s, so a step runs whole. The doc of each
//! step names the functions that it models. `tests/architecture.rs` checks that they exist, and
//! that `AWAITS` has the `.await`s that they have in src/.
//!
//! A transaction is one step. Its first statement is the update of the run's row, which locks the
//! row. A second transaction of the run waits for the lock, then finds the checkpoint moved, and
//! changes nothing. SQLite runs one transaction at a time.
//!
//! The database can cancel a transaction, as when it deadlocks with a transaction of another run.
//! It then changes nothing, and the worker reads the progress again and goes on. A cancel past the
//! worker's last retry is an error of the statement.
//!
//! A `fault!` scenario breaks its properties: a fault that the code still has. It fails when the
//! model no longer breaks them.
//!
//! A scenario can have a newer run of the feed, which supersedes the run of the model. The newer run
//! claims its row, then supersedes the older runs, then reads and writes. The model has those two
//! steps of it, and starts with the newer run before, between, or after them: the insert of the
//! older run's row can come at each point.
//!
//! A scenario can have the application cancel the run, once, at any step.
//!
//! The source has three records. The second is invalid, so its input rejects it. The feed's
//! `check_batch` rejects the third. A record keeps
//! its ID when the source changes, so a property can follow it.

use std::collections::BTreeSet;

use stateright::{Checker, Expectation, Model, Property};

/// The `async fn`s of src/ that the functions of the model call, and that the model has no step
/// of their own for, each with why. `tests/architecture.rs` fails on a call of any other `async fn`
/// of src/ that no doc of the model names.
#[expect(dead_code, reason = "tests/architecture.rs reads it")]
const OUTSIDE_THE_MODEL: &[(&str, &str)] = &[
    (
        "input::check",
        "Runs the rules of one record's input, in the `Load` step. It reads and writes nothing of \
         the run.",
    ),
    (
        "run::last_done",
        "Reads the cursor of the feed's last done run, in the `Read` step before the source's \
         read, for a source that `continues`. It writes nothing, and only chooses where the first \
         read starts. A done run covers each change up to its cursor, so each done run is a right \
         start, also when two workers of the run find two of them.",
    ),
    (
        "run::unstage",
        "Deletes the staging of a done run, after `run::advance` returns, for a feed whose \
         `KEEPS_STAGING` is false. The model's feed keeps its staging, and a done run reads its \
         staging no more.",
    ),
];

/// The calls that each function of the model awaits, in the order of its code. Another task can
/// run at each `.await`, so the steps of the model follow them. `tests/architecture.rs` reads the
/// same list from src/, and fails when the code changes. Then change the model first, and this
/// list after it.
#[expect(dead_code, reason = "tests/architecture.rs reads it")]
const AWAITS: &[(&str, &[&str])] = &[
    ("run::advance", &["apply", "fetch", "finish", "reread"]),
    ("run::allow_version", &["first"]),
    (
        "run::apply",
        &[
            "get",
            "check",
            "transaction(Ok)",
            "update",
            "check_batch",
            "update",
            "write",
            "insert",
            "notify",
        ],
    ),
    ("run::cancel", &["update", "status"]),
    ("run::claim", &["first", "update", "supersede", "reread"]),
    ("run::fail", &["update"]),
    (
        "run::fetch",
        &["last_done", "read", "transaction(Ok)", "update", "insert"],
    ),
    ("run::finish", &["transaction(Ok)", "update", "finish"]),
    ("run::notify", &["after_batch"]),
    ("run::reread", &["first"]),
    (
        "run::resume",
        &["allow_version", "claim", "advance", "unstage", "fail"],
    ),
    ("run::start", &["insert"]),
    ("run::status", &["first"]),
    ("run::supersede", &["first", "update"]),
];

/// The status of the run's row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Status {
    Pending,
    Running,
    Failed,
    Done,
    Superseded,
    Cancelled,
}

impl Status {
    /// Whether a step of the run can still move its row, as `goes_on` in src/run.rs says it.
    fn goes_on(self) -> bool {
        !matches!(self, Status::Done | Status::Superseded | Status::Cancelled)
    }
}

/// Where the newer run of the feed is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Newer {
    /// No call resumed it, or there is none.
    Pending,
    /// `run::claim` moved its row to `running`.
    Claimed,
    /// `run::supersede` marked each older run that it saw. The newer run now reads and writes.
    Superseded,
}

/// A cursor of the source: the position after the last record that the run staged, and the
/// length of the source at that read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Cursor {
    position: usize,
    length: usize,
}

/// The progress of a run: its row, or what a worker read of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Progress {
    status: Status,
    cursor: Option<Cursor>,
    exhausted: bool,
    fetched: usize,
    applied: usize,
    written: usize,
    rejected: usize,
}

/// Where a worker is in `run::resume`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Step {
    /// Between two attempts. It starts one while it has attempts left.
    Idle,
    /// `run::allow_version`: the read of the version of the feed that started the run. A worker of
    /// another version fails here, before it claims the run, unless the run is done.
    Version,
    /// `run::claim`: the read of the row's status, which says whether the attempt goes on after a
    /// failed one, or after one that never ended the run. Only an event of `tracing` reads it.
    Look,
    /// `run::claim`: the update of the row to `running`, unless it ended.
    Claim,
    /// `run::supersede` in `run::claim`: the read of the newest run that a call claimed.
    Newest,
    /// `run::supersede` in `run::claim`: the update of each older run to `superseded`. `older` says
    /// whether the worker's own run is one of them.
    Supersede { older: bool },
    /// `run::reread` in `run::claim`. An error here returns before `run::fail`.
    ReadClaim,
    /// `run::reread` in `run::advance`: the worker reads the progress again, after it found the
    /// checkpoint moved, or after the database cancelled its transaction.
    Reread,
    /// `run::fetch`: the read of a batch from the source, outside a transaction.
    Read,
    /// `run::fetch`: the transaction that moves `fetched` and stages the batch.
    Stage {
        page: Vec<u8>,
        cursor: Cursor,
        end: bool,
        source: Vec<u8>,
    },
    /// `run::apply`: the read of the staged records after `applied`.
    Load,
    /// `run::apply`: the transaction that moves `applied`, runs the feed's `check_batch`, moves
    /// the counts of the rows that it rejected, writes the valid records, and puts the others in
    /// the quarantine.
    Apply { numbers: Vec<usize> },
    /// `run::notify`: the feed's `after_batch`, after the batch of these numbers committed. An error
    /// of it stops nothing.
    Notify { numbers: Vec<usize> },
    /// `run::finish`: the transaction that moves the row to `done`, and runs the feed's `finish`
    /// when it did.
    Finish,
    /// `run::fail`: the update of the row to `failed`, unless it ended.
    Fail,
    /// `run::resume` returned the report.
    Returned,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Worker {
    step: Step,
    attempts: usize,
    progress: Option<Progress>,
}

/// How the source changes in the middle of a run, once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Change {
    /// A new record before the others.
    Prepend,
    /// The first record leaves.
    RemoveFirst,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct State {
    source: Vec<u8>,
    changed: bool,
    /// The source at the read of the run's first staged batch.
    read_from: Option<Vec<u8>>,
    row: Progress,
    was_done: bool,
    /// The ID of the record of each staged number, from 1.
    staging: Vec<u8>,
    /// How many times a write got each record, by its ID.
    writes: [u8; 4],
    /// How many times the quarantine got each record, by its ID.
    quarantined: [u8; 4],
    /// How many times the feed's `after_batch` ran for the batch of each staged number, from 1.
    heard: Vec<u8>,
    /// How many times the feed's `finish` ran.
    finished: u8,
    workers: Vec<Worker>,
    faults: usize,
    newer: Newer,
    /// What the run had written when the newer run began to read, or when the application
    /// cancelled the run.
    frozen: Option<Written>,
}

/// What a run changes: its counts, its staging, its writes, its quarantine, and the calls of its
/// `finish`.
type Written = (usize, usize, Vec<u8>, [u8; 4], [u8; 4], u8);

impl State {
    fn written(&self) -> Written {
        (
            self.row.fetched,
            self.row.applied,
            self.staging.clone(),
            self.writes,
            self.quarantined,
            self.finished,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Action {
    Step(usize),
    Crash(usize),
    Error(usize),
    /// The database cancels the transaction of a `Stage`, `Apply`, or `Finish` step.
    Cancel(usize),
    Change(Change),
    /// The next step of the newer run.
    Newer,
    /// `run::cancel`: the update of the row to `cancelled`, unless the run ended. Its read in
    /// `run::status` changes nothing.
    CancelRun,
}

/// The record of ID 2 is invalid.
const INVALID: u8 = 2;

/// The feed's `check_batch` rejects the record of ID 3.
const UNCHECKED: u8 = 3;

/// Whether the run writes the record of `id`, or puts it in the quarantine.
fn valid(id: usize) -> bool {
    id != usize::from(INVALID) && id != usize::from(UNCHECKED)
}

/// What stops a run for good before it is done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    /// The feed has `SUPERSEDES`, and there is a newer run.
    Newer,
    /// The application cancels the run.
    Cancel,
}

struct Run {
    workers: usize,
    attempts: usize,
    batch: usize,
    faults: usize,
    changes: &'static [Change],
    /// The source tells a change by its length, as `Csv` does.
    tells: bool,
    /// The first worker's feed has another version than the feed that started the run.
    other_version: bool,
    /// What stops the run for good.
    stops: Option<Stop>,
}

impl Progress {
    /// The worker's next step from its progress, as `run::advance` chooses it.
    fn next(&self) -> Step {
        if self.status == Status::Done {
            Step::Returned
        } else if !self.status.goes_on() {
            Step::Fail
        } else if self.applied < self.fetched {
            Step::Load
        } else if self.exhausted {
            Step::Finish
        } else {
            Step::Read
        }
    }
}

impl Worker {
    fn can_step(&self) -> bool {
        match self.step {
            Step::Returned => false,
            Step::Idle => self.attempts > 0,
            _ => true,
        }
    }

    fn is_finished(&self) -> bool {
        !self.can_step()
    }
}

impl Model for Run {
    type State = State;
    type Action = Action;

    /// `run::start` has made the run's row, which is `pending`.
    fn init_states(&self) -> Vec<State> {
        let worker = Worker {
            step: Step::Idle,
            attempts: self.attempts,
            progress: None,
        };
        let state = State {
            source: vec![1, 2, 3],
            changed: false,
            read_from: None,
            row: Progress {
                status: Status::Pending,
                cursor: None,
                exhausted: false,
                fetched: 0,
                applied: 0,
                written: 0,
                rejected: 0,
            },
            was_done: false,
            staging: Vec::new(),
            writes: [0; 4],
            quarantined: [0; 4],
            heard: Vec::new(),
            finished: 0,
            workers: vec![worker; self.workers],
            faults: 0,
            newer: Newer::Pending,
            frozen: None,
        };
        if self.stops != Some(Stop::Newer) {
            return vec![state];
        }
        let claimed = State {
            newer: Newer::Claimed,
            ..state.clone()
        };
        let superseded = State {
            newer: Newer::Superseded,
            frozen: Some(state.written()),
            ..state.clone()
        };
        vec![state, claimed, superseded]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for (index, worker) in state.workers.iter().enumerate() {
            if !worker.can_step() {
                continue;
            }
            actions.push(Action::Step(index));
            if worker.step != Step::Idle && state.faults < self.faults {
                actions.push(Action::Crash(index));
                actions.push(Action::Error(index));
                if matches!(
                    worker.step,
                    Step::Stage { .. } | Step::Apply { .. } | Step::Finish
                ) {
                    actions.push(Action::Cancel(index));
                }
            }
        }
        if !state.changed && state.workers.iter().any(|worker| !worker.is_finished()) {
            actions.extend(self.changes.iter().copied().map(Action::Change));
        }
        if self.stops == Some(Stop::Newer) && state.newer != Newer::Superseded {
            actions.push(Action::Newer);
        }
        if self.stops == Some(Stop::Cancel) && state.frozen.is_none() {
            actions.push(Action::CancelRun);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Newer if state.newer == Newer::Pending => state.newer = Newer::Claimed,
            Action::Newer => {
                if state.row.status.goes_on() {
                    state.row.status = Status::Superseded;
                }
                state.newer = Newer::Superseded;
                state.frozen = Some(state.written());
            }
            Action::CancelRun => {
                if state.row.status.goes_on() {
                    state.row.status = Status::Cancelled;
                }
                state.frozen = Some(state.written());
            }
            Action::Change(change) => {
                match change {
                    Change::Prepend => state.source.insert(0, 0),
                    Change::RemoveFirst => {
                        state.source.remove(0);
                    }
                }
                state.changed = true;
            }
            Action::Crash(index) => {
                let worker = &mut state.workers[index];
                worker.step = Step::Idle;
                worker.progress = None;
                state.faults += 1;
            }
            Action::Error(index) if matches!(last.workers[index].step, Step::Notify { .. }) => {
                self.step(&mut state, index);
                state.faults += 1;
            }
            Action::Error(index) => {
                let worker = &mut state.workers[index];
                worker.step = match worker.step {
                    Step::Look
                    | Step::Claim
                    | Step::Newest
                    | Step::Supersede { .. }
                    | Step::ReadClaim
                    | Step::Fail => Step::Idle,
                    _ => Step::Fail,
                };
                worker.progress = None;
                state.faults += 1;
            }
            Action::Cancel(index) => {
                state.workers[index].step = Step::Reread;
                state.faults += 1;
            }
            Action::Step(index) => self.step(&mut state, index),
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::<Self>::always("no record is staged twice", |_, state| {
                let unique: BTreeSet<_> = state.staging.iter().collect();
                unique.len() == state.staging.len()
            }),
            Property::<Self>::always("each record is applied at most once", |_, state| {
                (0..4).all(|id| state.writes[id] + state.quarantined[id] <= 1)
            }),
            Property::<Self>::always("only a valid record is written", |_, state| {
                (0..4).all(|id| {
                    if valid(id) {
                        state.quarantined[id] == 0
                    } else {
                        state.writes[id] == 0
                    }
                })
            }),
            Property::<Self>::always("the counts of the run match its rows", |_, state| {
                let written: usize = state.writes.iter().map(|&n| usize::from(n)).sum();
                let rejected: usize = state.quarantined.iter().map(|&n| usize::from(n)).sum();
                state.row.fetched == state.staging.len()
                    && state.row.applied <= state.row.fetched
                    && state.row.written == written
                    && state.row.rejected == rejected
                    && written + rejected == state.row.applied
            }),
            Property::<Self>::always(
                "a run that is done applied each record of its source once",
                |_, state| {
                    if state.row.status != Status::Done {
                        return true;
                    }
                    let read = state.read_from.clone().unwrap_or_default();
                    state.staging == read
                        && read.iter().all(|&id| {
                            let id = usize::from(id);
                            state.writes[id] + state.quarantined[id] == 1
                        })
                },
            ),
            Property::<Self>::always(
                "a feed's after_batch never runs before its batch is committed",
                |_, state| state.heard.len() <= state.row.applied,
            ),
            Property::<Self>::always(
                "a feed's after_batch runs at most once for a batch",
                |_, state| state.heard.iter().all(|&times| times <= 1),
            ),
            Property::<Self>::always(
                "a feed's after_batch runs for each batch when no worker stops",
                |_, state| {
                    state.faults > 0
                        || !state.workers.iter().all(Worker::is_finished)
                        || state.heard == vec![1; state.row.applied]
                },
            ),
            Property::<Self>::always(
                "the feed's finish runs once, when the run is done",
                |_, state| state.finished == u8::from(state.row.status == Status::Done),
            ),
            Property::<Self>::always("a run that is done stays done", |_, state| {
                !state.was_done || state.row.status == Status::Done
            }),
            Property::<Self>::always("a worker that returned found the run done", |_, state| {
                state
                    .workers
                    .iter()
                    .all(|worker| worker.step != Step::Returned || state.row.status == Status::Done)
            }),
            Property::<Self>::always(
                "a worker of another version works on no run that isn't done",
                |run: &Self, state| {
                    !run.other_version
                        || state.workers[0]
                            .progress
                            .is_none_or(|progress| progress.status == Status::Done)
                },
            ),
            Property::<Self>::always("each worker can finish", |_, state| {
                let returned = |worker: &Worker| worker.step == Step::Returned;
                let gave_up = |worker: &Worker| worker.step == Step::Idle && worker.attempts == 0;
                state
                    .workers
                    .iter()
                    .all(|worker| returned(worker) || gave_up(worker))
                    || state.workers.iter().any(Worker::can_step)
            }),
            Property::<Self>::sometimes("a run is done", |_, state| {
                state.row.status == Status::Done
            }),
        ];
        properties.extend(self.stops.map(|_| stopped()).into_iter().flatten());
        if self.faults > 0 {
            properties.push(Property::<Self>::sometimes(
                "a run is done after a fault",
                |_, state| state.faults > 0 && state.row.status == Status::Done,
            ));
        }

        properties
    }
}

impl Run {
    fn step(&self, state: &mut State, index: usize) {
        let mut worker = state.workers[index].clone();
        worker.step = match std::mem::replace(&mut worker.step, Step::Idle) {
            Step::Idle => {
                worker.attempts -= 1;
                Step::Version
            }
            Step::Version => self.version(state, index),
            Step::Look => Step::Claim,
            Step::Claim => {
                let claimed = state.row.status.goes_on();
                if claimed {
                    state.row.status = Status::Running;
                }
                if claimed && self.stops == Some(Stop::Newer) {
                    Step::Newest
                } else {
                    Step::ReadClaim
                }
            }
            Step::Newest => Step::Supersede {
                older: state.newer != Newer::Pending,
            },
            Step::Supersede { older } => {
                if older && state.row.status.goes_on() {
                    state.row.status = Status::Superseded;
                }
                Step::ReadClaim
            }
            Step::ReadClaim | Step::Reread => {
                let progress = state.row;
                worker.progress = Some(progress);
                progress.next()
            }
            Step::Read => self.read(state, &worker),
            Step::Stage {
                page,
                cursor,
                end,
                source,
            } => {
                let progress = worker.progress.as_mut().expect("a read progress");
                if state.row.fetched == progress.fetched && state.row.status.goes_on() {
                    if state.row.fetched == 0 {
                        state.read_from = Some(source);
                    }
                    state.row.cursor = Some(cursor);
                    state.row.exhausted = end;
                    state.row.fetched += page.len();
                    state.staging.extend(&page);
                    progress.cursor = Some(cursor);
                    progress.exhausted = end;
                    progress.fetched += page.len();
                    progress.next()
                } else {
                    Step::Reread
                }
            }
            Step::Load => {
                let progress = worker.progress.expect("a read progress");
                let numbers = (progress.applied + 1..=state.staging.len())
                    .take(self.batch)
                    .collect();
                Step::Apply { numbers }
            }
            Step::Apply { numbers } => {
                let progress = worker.progress.as_mut().expect("a read progress");
                if state.row.applied == progress.applied && state.row.status.goes_on() {
                    let last = numbers.last().copied().unwrap_or(progress.applied);
                    for &number in &numbers {
                        let id = state.staging[number - 1];
                        if valid(usize::from(id)) {
                            state.writes[usize::from(id)] += 1;
                            progress.written += 1;
                        } else {
                            state.quarantined[usize::from(id)] += 1;
                            progress.rejected += 1;
                        }
                    }
                    progress.applied = last;
                    state.row.applied = last;
                    state.row.written = progress.written;
                    state.row.rejected = progress.rejected;
                    Step::Notify { numbers }
                } else {
                    Step::Reread
                }
            }
            Step::Notify { numbers } => notify(state, &worker, numbers),
            Step::Finish => finish(state, &worker),
            Step::Fail => {
                if state.row.status.goes_on() {
                    state.row.status = Status::Failed;
                }
                worker.progress = None;
                Step::Idle
            }
            Step::Returned => Step::Returned,
        };
        state.workers[index] = worker;
    }

    fn version(&self, state: &State, index: usize) -> Step {
        if self.other_version && index == 0 && state.row.status.goes_on() {
            Step::Fail
        } else {
            Step::Look
        }
    }

    /// The read of a batch at the worker's cursor. A source that tells a change fails the read,
    /// as `Csv` does with `Error::SourceChanged`.
    fn read(&self, state: &State, worker: &Worker) -> Step {
        let progress = worker.progress.expect("a read progress");
        let length = state.source.len();
        let position = match progress.cursor {
            None => 0,
            Some(cursor) if self.tells && cursor.length != length => return Step::Fail,
            Some(cursor) => cursor.position,
        };
        let page: Vec<u8> = state
            .source
            .iter()
            .copied()
            .skip(position)
            .take(self.batch)
            .collect();
        let next = (position + page.len()).min(length);
        Step::Stage {
            end: next >= length,
            source: state.source.clone(),
            page,
            cursor: Cursor {
                position: next,
                length,
            },
        }
    }
}

/// The transaction that ends the run. `finish` returns no progress, so `advance` reads the row
/// again, done or not.
fn finish(state: &mut State, worker: &Worker) -> Step {
    let progress = worker.progress.expect("a read progress");
    let row = state.row;
    if row.applied == progress.applied
        && row.fetched == progress.fetched
        && row.exhausted
        && row.status.goes_on()
    {
        state.row.status = Status::Done;
        state.was_done = true;
        state.finished += 1;
    }
    Step::Reread
}

/// The properties of a run that a newer run supersedes, or that the application cancels.
fn stopped() -> [Property<Run>; 2] {
    [
        Property::always(
            "a run writes nothing once a newer run began to read, or a cancel",
            |_, state: &State| {
                state
                    .frozen
                    .as_ref()
                    .is_none_or(|frozen| *frozen == state.written())
            },
        ),
        Property::sometimes(
            "a newer run or a cancel stops a run that wrote",
            |_, state: &State| {
                matches!(state.row.status, Status::Superseded | Status::Cancelled)
                    && state.row.written > 0
            },
        ),
    ]
}

/// The call of the feed's `after_batch` for the batch of the staged `numbers`.
fn notify(state: &mut State, worker: &Worker, numbers: Vec<usize>) -> Step {
    for number in numbers {
        state.heard.resize(state.heard.len().max(number), 0);
        state.heard[number - 1] += 1;
    }
    worker.progress.expect("a read progress").next()
}

fn check(run: Run) {
    run.checker().spawn_bfs().join().assert_properties();
}

/// Checks that the model breaks each property of `faults`, and keeps each other one. A fault of
/// the code that a later change fixes.
fn check_fault(run: Run, faults: &[&str]) {
    let expected: BTreeSet<&str> = run
        .properties()
        .iter()
        .filter(|property| {
            property.expectation != Expectation::Always || faults.contains(&property.name)
        })
        .map(|property| property.name)
        .collect();

    let checker = run.checker().spawn_bfs().join();
    let found: BTreeSet<&str> = checker.discoveries().keys().copied().collect();
    assert_eq!(
        found, expected,
        "\nThe model no longer breaks only {faults:?}. If the code doesn't have the fault now, \
         move this scenario from `fault!` to `scenario!`.\n"
    );
}

/// A test of a run with workers, in batches of one record and of two.
macro_rules! scenario {
    ($name:ident, workers: $workers:expr, attempts: $attempts:expr, faults: $faults:expr, changes: $changes:expr) => {
        mod $name {
            use super::*;

            #[test]
            fn in_batches_of_one() {
                check(Run {
                    workers: $workers,
                    attempts: $attempts,
                    batch: 1,
                    faults: $faults,
                    changes: $changes,
                    tells: true,
                    other_version: false,
                    stops: None,
                });
            }

            #[test]
            fn in_batches_of_two() {
                check(Run {
                    workers: $workers,
                    attempts: $attempts,
                    batch: 2,
                    faults: $faults,
                    changes: $changes,
                    tells: true,
                    other_version: false,
                    stops: None,
                });
            }
        }
    };
}

/// A scenario of a source that doesn't tell a change, which breaks the properties `$faults`: a
/// fault that the code still has.
macro_rules! fault {
    ($name:ident, workers: $workers:expr, changes: $changes:expr, $faults:expr) => {
        mod $name {
            use super::*;

            #[test]
            fn in_batches_of_one() {
                let run = Run {
                    workers: $workers,
                    attempts: 1,
                    batch: 1,
                    faults: 0,
                    changes: $changes,
                    tells: false,
                    other_version: false,
                    stops: None,
                };
                check_fault(run, &$faults);
            }

            #[test]
            fn in_batches_of_two() {
                let run = Run {
                    workers: $workers,
                    attempts: 1,
                    batch: 2,
                    faults: 0,
                    changes: $changes,
                    tells: false,
                    other_version: false,
                    stops: None,
                };
                check_fault(run, &$faults);
            }
        }
    };
}

scenario!(one_worker, workers: 1, attempts: 3, faults: 2, changes: &[]);
scenario!(two_workers, workers: 2, attempts: 2, faults: 2, changes: &[]);
scenario!(three_workers, workers: 3, attempts: 2, faults: 1, changes: &[]);
scenario!(two_workers_without_a_fault, workers: 2, attempts: 1, faults: 0, changes: &[]);
scenario!(
    a_file_that_changes_in_the_middle_of_a_run,
    workers: 2,
    attempts: 2,
    faults: 1,
    changes: &[Change::Prepend, Change::RemoveFirst]
);

#[test]
fn a_worker_of_another_version_leaves_the_run_to_the_others() {
    for batch in [1, 2] {
        check(Run {
            workers: 2,
            attempts: 2,
            batch,
            faults: 2,
            changes: &[],
            tells: true,
            other_version: true,
            stops: None,
        });
    }
}

#[test]
fn a_newer_run_supersedes_a_run_at_any_step() {
    check_stops(Stop::Newer);
}

#[test]
fn the_application_cancels_a_run_at_any_step() {
    check_stops(Stop::Cancel);
}

fn check_stops(stop: Stop) {
    for (workers, attempts) in [(1, 3), (2, 2)] {
        for batch in [1, 2] {
            check(Run {
                workers,
                attempts,
                batch,
                faults: 2,
                changes: &[],
                tells: true,
                other_version: false,
                stops: Some(stop),
            });
        }
    }
}

// A source whose cursor is a position, and that doesn't tell a change, repeats a record when one
// comes before the cursor, and loses one when one leaves. `Csv` tells by the length of the file.
// The README says so in its limits.
fault!(
    a_source_that_changes_and_does_not_tell,
    workers: 1,
    changes: &[Change::Prepend, Change::RemoveFirst],
    [
        "no record is staged twice",
        "each record is applied at most once",
        "a run that is done applied each record of its source once",
    ]
);
