use std::collections::HashMap;
use std::time::Duration;

use laravel::db::{self, DatabaseError, ErrorKind, Values, col, values};
use laravel::str::Uuid;
use laravel::time::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::Span;
use tracing::field::Empty;

use crate::error::{
    Cancelled, Error, MissingColumns, NotDone, OtherVersion, Superseded, TooManyRejected,
};
use crate::feed::{Batch, BatchCounts, Feed, Run};
use crate::input::{self, Checked, InvalidInput};
use crate::record::Record;
use crate::source::Source;
use crate::tenant::{COLUMN, QUARANTINE, RUNS, STAGING, Tenant};

const LONGEST_NAME: usize = 128;
const LONGEST_ERROR: usize = 2_000;
const LARGEST_DELETE: i64 = 500;
const RETRIES: u32 = 9;
const RECORD_CHANGED: u16 = 1020;
const PAGE: usize = 50;
const ENDED: [&str; 3] = ["done", "superseded", "cancelled"];

/// Defines a migration's `migrate` function that creates Conveyance's three tables.
///
/// Put the macro alone in a migration file of the application. The application's migrations then
/// create the tables on the database that they run on:
///
/// ```no_run
/// // database/migrations/2026_12_19_000000_create_conveyance_tables.rs
/// redhaven_conveyance::create_tables!();
/// ```
///
/// `conveyance_runs` holds one row for each run, and only [`forget_runs`](crate::forget_runs) and
/// [`forget_tenant`](crate::forget_tenant) delete one. It is the audit trail of the feed:
///
/// | Column | Holds |
/// | --- | --- |
/// | `id` | The run's ID: a UUID of version 7, which sorts by the time it was made |
/// | `tenant_id` | The ID of the run's tenant, of 63 characters at most. It is empty for a run of no tenant |
/// | `feed` | The feed's stored name, of 128 characters at most |
/// | `status` | `pending`, `running`, `failed`, `done`, `superseded`, or `cancelled` |
/// | `cursor` | The source's cursor after the last staged record, or `NULL` before the first read |
/// | `exhausted` | Whether the source has no records after the cursor |
/// | `fetched` | How many records the run staged |
/// | `applied` | How many staged records the run applied: the checkpoint |
/// | `written` | How many applied records their input accepted, and a write got |
/// | `rejected` | How many applied records their input rejected, into the quarantine |
/// | `attempts` | How many times `start` or `resume` claimed the run |
/// | `error` | The error of the last attempt that failed, or `NULL` |
/// | `started_at`, `updated_at`, `finished_at` | When the run started, last changed, and was done |
///
/// `conveyance_staging` holds each record that a run read, by its number in the source, from 1.
/// `conveyance_quarantine` holds each record that its input rejected, with its errors.
///
/// Conveyance names the three tables and their column `tenant_id` to the tenancy package, through
/// `redhaven-tenant-contract`. So the tenancy package deletes the rows of a tenant that it deletes. The
/// [crate docs](crate#tenants) say where the migration goes with a tenancy package.
///
/// The tables this macro creates never change. A later release that changes them adds a macro of
/// its own, for a new migration file, and leaves this one as it is. A feed with a
/// [`VERSION`](crate::Feed::VERSION) needs the migration of
/// [`add_version!`](crate::add_version) too.
#[macro_export]
macro_rules! create_tables {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            let exact = match tx.driver() {
                ::laravel::db::Driver::MySql => ::core::option::Option::Some("utf8mb4_0900_bin"),
                ::laravel::db::Driver::MariaDb => ::core::option::Option::Some("utf8mb4_nopad_bin"),
                _ => ::core::option::Option::None,
            };
            tx.schema()
                .create("conveyance_runs", |table| {
                    table.charset("utf8mb4");
                    table.uuid("id").primary();
                    for (column, length) in [("tenant_id", 63), ("feed", 128), ("status", 16)] {
                        let column = table.string(column).length(length);
                        if let ::core::option::Option::Some(collation) = exact {
                            column.collation(collation);
                        }
                    }
                    table.text("cursor").nullable();
                    table.boolean("exhausted");
                    for column in ["fetched", "applied", "written", "rejected"] {
                        table.big_integer(column);
                    }
                    table.integer("attempts");
                    table.text("error").nullable();
                    table.timestamp("started_at");
                    table.timestamp("updated_at");
                    table.timestamp("finished_at").nullable();

                    table.index(["tenant_id", "feed"]);
                })
                .await?;
            tx.schema()
                .create("conveyance_staging", |table| {
                    table.charset("utf8mb4");
                    let tenant = table.string("tenant_id").length(63);
                    if let ::core::option::Option::Some(collation) = exact {
                        tenant.collation(collation);
                    }
                    table.uuid("run_id");
                    table.big_integer("number");
                    table.jsonb("record");

                    table.unique(["tenant_id", "run_id", "number"]);
                })
                .await?;
            tx.schema()
                .create("conveyance_quarantine", |table| {
                    table.charset("utf8mb4");
                    table.uuid("id").primary();
                    for (column, length) in [("tenant_id", 63), ("feed", 128)] {
                        let column = table.string(column).length(length);
                        if let ::core::option::Option::Some(collation) = exact {
                            column.collation(collation);
                        }
                    }
                    table.uuid("run_id");
                    table.big_integer("number");
                    table.jsonb("record");
                    table.jsonb("errors");
                    table.timestamp("quarantined_at");

                    table.unique(["tenant_id", "run_id", "number"]);
                })
                .await
        }
    };
}

/// Defines a migration's `migrate` function that adds the column `version` to `conveyance_runs`,
/// for a feed that declares a [`VERSION`](crate::Feed::VERSION).
///
/// Put the macro alone in a migration file of the application, after the one of
/// [`create_tables!`](crate::create_tables), and in the same folder:
///
/// ```no_run
/// // database/migrations/2026_12_22_000000_add_version_to_conveyance_runs.rs
/// redhaven_conveyance::add_version!();
/// ```
///
/// The column holds the version of the feed that started the run. It is `NULL` for a run of a feed
/// without one, and for each run that started before the migration.
///
/// An application whose feeds declare no version needs no such column, and Conveyance never names
/// it there. With a version and without the column, `start` and `resume` fail with the database's
/// error, which names the column.
#[macro_export]
macro_rules! add_version {
    () => {
        pub async fn migrate(tx: &mut ::laravel::db::Transaction<'_>) -> ::laravel::Result<()> {
            tx.schema()
                .alter("conveyance_runs", |table| {
                    table.big_integer("version").nullable();
                })
                .await
        }
    };
}

/// What a run did, from [`run`], [`start`], or [`resume`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Report {
    /// The run's ID.
    pub run: Uuid,
    /// How many records the run read from its source.
    pub read: u64,
    /// How many valid rows the feed's write got.
    pub written: u64,
    /// How many records their input rejected, into the quarantine.
    pub rejected: u64,
    /// How many times a call claimed the run, this one too.
    pub attempts: u64,
}

/// What the row of a run says now, from [`status`].
///
/// Its JSON, which [`show_status`](crate::show_status) answers with, has `status`, the fields of
/// its [`Report`], and the three times in RFC 3339, such as `"2026-12-21T09:30:00Z"`:
///
/// ```json
/// {
///   "status": "failed",
///   "run": "019b4f3e-7a10-7c3e-9d2a-5b6c7d8e9f01",
///   "read": 6,
///   "written": 2,
///   "rejected": 2,
///   "attempts": 1,
///   "started_at": "2026-12-21T09:30:00Z",
///   "updated_at": "2026-12-21T09:30:02Z",
///   "finished_at": null
/// }
/// ```
///
/// It leaves out `error`, which can quote the values of a record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Status {
    /// Where the run is.
    #[serde(rename = "status")]
    pub state: State,
    /// The counts of the run's committed batches. A run that is done has the counts of the
    /// report that [`resume`] returned, until a [`retry_rejected`] changes them.
    #[serde(flatten)]
    pub report: Report,
    /// The error of the last attempt that failed, or `None`. A run that is done has none.
    ///
    /// It can quote the values of a record, which are tenant data, so the JSON leaves it out.
    #[serde(skip)]
    pub error: Option<String>,
    /// When [`start`] made the run.
    pub started_at: Timestamp,
    /// When the run last changed.
    pub updated_at: Timestamp,
    /// When the run was done, or `None`.
    pub finished_at: Option<Timestamp>,
}

/// Where a run is, in the column `status` of `conveyance_runs`. Its JSON is the column's text,
/// such as `"done"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum State {
    /// [`start`] made the run, and no call has claimed it yet.
    Pending,
    /// An attempt claimed the run. It still runs, or it stopped without an error, as when its
    /// worker crashed.
    Running,
    /// The last attempt stopped with an error. A resume goes on from the checkpoint.
    Failed,
    /// The run applied each record of its source, and its feed's `finish` ran.
    Done,
    /// A newer run of a feed that [`SUPERSEDES`](Feed::SUPERSEDES) took over before this one was
    /// done. No resume goes on with it.
    Superseded,
    /// A [`cancel`] ended the run before it was done. No resume goes on with it.
    Cancelled,
}

/// Which runs [`runs`] lists. The default is each run of the feed, from the newest.
///
/// ```
/// use std::time::Duration;
///
/// use redhaven_conveyance::{RunsQuery, State};
///
/// let crashed = RunsQuery::default()
///     .state(State::Running)
///     .unchanged_for(Duration::from_hours(1));
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunsQuery {
    pub(crate) state: Option<State>,
    pub(crate) unchanged_for: Option<Duration>,
    pub(crate) after: Option<String>,
}

impl RunsQuery {
    /// Only the runs whose [`Status`] has this state.
    #[must_use]
    pub fn state(mut self, state: State) -> Self {
        self.state = Some(state);
        self
    }

    /// Only the runs that last changed at least `time` ago. With [`State::Running`], these are the
    /// runs whose worker crashed, when `time` is longer than a batch takes.
    #[must_use]
    pub fn unchanged_for(mut self, time: Duration) -> Self {
        self.unchanged_for = Some(time);
        self
    }

    /// Only the runs after the page whose [`next`](RunsPage::next) this is.
    #[must_use]
    pub fn after(mut self, next: impl Into<String>) -> Self {
        self.after = Some(next.into());
        self
    }
}

/// A page of a feed's runs, from [`runs`].
///
/// Its JSON, which [`show_runs`](crate::show_runs) answers with, has `runs`, with the JSON of each
/// [`Status`], and `next`, which is `null` on the last page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct RunsPage {
    /// The runs, newest first. A page has at most 50.
    pub runs: Vec<Status>,
    /// Where the next page starts, for [`RunsQuery::after`], or `None` on the last page. Its text
    /// needs no escape in a URL, and its form can change.
    pub next: Option<String>,
}

/// A record in the quarantine of a run, from [`rejected`].
///
/// It holds the values of the source, which are tenant data.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Rejected {
    /// The number of the record in its source, from 1.
    pub number: u64,
    /// The record, as the run staged it.
    pub record: Record,
    /// The errors, as a JSON object: the messages of each field in an array, by the field's name,
    /// such as `{"email": ["The email field must be a valid email address."]}`.
    pub errors: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Progress {
    status: String,
    cursor: Option<String>,
    exhausted: bool,
    fetched: u64,
    applied: u64,
    written: u64,
    rejected: u64,
    attempts: u64,
}

#[derive(Debug, PartialEq, Eq)]
enum Next {
    Apply,
    Fetch,
    Finish,
    Done,
    Superseded,
    Cancelled,
}

impl Progress {
    fn next(&self) -> Next {
        if self.status == "done" {
            Next::Done
        } else if self.status == "superseded" {
            Next::Superseded
        } else if self.status == "cancelled" {
            Next::Cancelled
        } else if self.applied < self.fetched {
            Next::Apply
        } else if self.exhausted {
            Next::Finish
        } else {
            Next::Fetch
        }
    }

    fn run(&self, tenant: &Tenant, id: Uuid) -> Run {
        Run::of(tenant.id(), id, self.fetched, self.written, self.rejected)
    }

    fn report(&self, run: Uuid) -> Report {
        Report {
            run,
            read: self.fetched,
            written: self.written,
            rejected: self.rejected,
            attempts: self.attempts,
        }
    }
}

/// Starts a run of `feed`, and runs it to its end: [`start`], then [`resume`].
///
/// # Errors
///
/// As [`start`] and [`resume`].
pub async fn run<F: Feed>(feed: &F) -> laravel::Result<Report> {
    let id = start(feed).await?;
    resume(feed, id).await
}

/// Starts a run of `feed` in the work's tenant, and returns its ID. It reads nothing yet.
///
/// Give the ID to a queued job of the application, whose `handle` calls [`resume`]. The job
/// carries the tenant with the tenancy package's middleware, such as Tenantry's `in_tenant`.
///
/// # Errors
///
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], or the database's
/// error.
pub async fn start<F: Feed>(_: &F) -> laravel::Result<Uuid> {
    let tenant = check::<F>()?;
    let id = laravel::str::uuid7();
    let now = laravel::now().timestamp();
    let mut row = values! {
        id: id,
        tenant_id: tenant.as_str(),
        feed: F::NAME,
        status: "pending",
        cursor: None::<String>,
        exhausted: false,
        fetched: 0_i64,
        applied: 0_i64,
        written: 0_i64,
        rejected: 0_i64,
        attempts: 0_i64,
        error: None::<String>,
        started_at: now,
        updated_at: now,
    };
    if let Some(version) = F::VERSION {
        row = row.set("version", i64::from(version));
    }
    db::table(RUNS).insert(row).await?;
    Ok(id)
}

/// Runs the run `id` of `feed` from its checkpoint to its end, and returns what it did.
///
/// A run reads a batch of records from its source, and stages them. Then it validates each
/// staged record, writes the valid ones with [`Feed::write`], and puts the others in the
/// quarantine. Each step commits on its own, with the run's checkpoint. So a run that stops, at
/// any step, resumes after the last batch that it committed, and applies each record once.
///
/// A run that is done returns its report, and does nothing. Two workers can resume one run at the
/// same time: a step that finds the checkpoint moved commits nothing, and the worker reads the
/// checkpoint again.
///
/// The database can cancel a step's transaction, as when two runs that write the same rows
/// deadlock. The transaction then changed nothing, and the call reads the checkpoint again and
/// does the step again, up to 9 times in a row. It is the same attempt of the run. A step inside a
/// transaction of the caller isn't done again, since the database cancelled that transaction too.
///
/// # Errors
///
/// [`Error::UnknownRun`], [`Error::InvalidName`], an error of the tenant, such as
/// [`Error::Outside`], [`OtherVersion`] when a feed of another [`VERSION`](Feed::VERSION) started
/// the run, [`Superseded`] when a newer run of a feed that [`SUPERSEDES`](Feed::SUPERSEDES) took
/// over, [`Cancelled`] after a [`cancel`] of the run, [`MissingColumns`] when the source lacks a
/// column that the feed [`REQUIRES`](Feed::REQUIRES), [`TooManyRejected`] when the run rejected more
/// records than the feed [`tolerates`](Feed::tolerates), the error of the source or of the feed's
/// write, or the database's error. The run keeps its checkpoint, and its `error` and `status` say
/// what failed.
///
/// # Tracing
///
/// Each call is a `tracing` span, `conveyance.run`, with the fields `feed`, `run`, and `tenant`,
/// the run's tenant, which a run of no tenant leaves out. At its end, the span has the run's
/// `attempt`, its counts `read`, `written`, and `rejected`, and `status`: `done`, or `failed` with
/// `otel.status_code` set to `error`. The span holds no error and no value of a record, since
/// both can quote tenant data.
///
/// Its events, each with a `name` and the fields after it:
///
/// - `conveyance.retry`, `attempt`, `applied`: the call claimed a run whose last attempt failed.
/// - `conveyance.resume`, `attempt`, `applied`: the call claimed a run that an earlier attempt
///   claimed and never ended, as when its worker crashed. A second worker of the same run sees
///   the same.
/// - `conveyance.cancelled`, `applied`, `retry`: the database cancelled a step's transaction, and
///   the call does the step again. `applied` is the run's checkpoint, and `retry` counts from 1. A
///   batch emits its other events once, after its commit.
/// - `conveyance.quarantine`, at the `debug` level, `number`, `fields`: a record went to the
///   quarantine. `number` is its number in the source, and `fields` the names of the fields with
///   errors, after a comma.
/// - `conveyance.batch`, `first`, `records`, `written`, `rejected`: the run committed a batch.
///   `first` is the number of its first record, and the counts are the batch's.
/// - `conveyance.after_batch_failed`, at the `warn` level, `feed`, `run`, `tenant`, `first`: the
///   feed's [`after_batch`](Feed::after_batch) failed for the batch whose first record is `first`,
///   and the run goes on. The event has the fields of the span too, for a subscriber that keeps
///   only warnings.
/// - `conveyance.done`, `read`, `written`, `rejected`: the call ended the run.
/// - `conveyance.count`, at the `trace` level, with counters and `feed`: see below.
///
/// # Metrics
///
/// A `conveyance.count` holds only counters and `feed`. Each counter is a field whose name starts
/// with `monotonic_counter.`, as the `MetricsLayer` of `tracing-opentelemetry` reads it. The layer
/// makes the rest of the name a metric, and `feed` its label. No counter has the run or the tenant,
/// since each would be a series of its own.
///
/// - `conveyance.records.read`: records that a read staged.
/// - `conveyance.records.written`: valid records of the committed batches.
/// - `conveyance.records.rejected`: records that the committed batches put in the quarantine.
/// - `conveyance.runs.done`: runs that ended.
/// - `conveyance.runs.retried`: the `conveyance.retry` events.
/// - `conveyance.runs.resumed`: the `conveyance.resume` events.
/// - `conveyance.attempts.failed`: calls whose span has the status `failed`. A run that fails
///   twice counts twice. A call that [`OtherVersion`], [`Superseded`], or [`Cancelled`]
///   refuses counts too.
///
/// A count follows its commit, so a step that the database cancelled, or that another worker did,
/// counts nothing. A worker that crashes between the two leaves that step out of the metrics. In a
/// transaction of the caller, a count comes before the caller's commit. The run's row has the exact
/// counts.
#[tracing::instrument(
    name = "conveyance.run",
    skip_all,
    fields(
        feed = F::NAME,
        run = %id,
        tenant = Empty,
        attempt = Empty,
        read = Empty,
        written = Empty,
        rejected = Empty,
        status = Empty,
        otel.status_code = Empty,
    )
)]
pub async fn resume<F: Feed>(feed: &F, id: Uuid) -> laravel::Result<Report> {
    let tenant = check::<F>()?;
    let span = Span::current();
    if let Some(tenant) = tenant.id() {
        span.record("tenant", tenant);
    }
    let ended = match allow_version::<F>(&tenant, id).await {
        Ok(()) => {
            let progress = claim::<F>(&tenant, id).await?;
            span.record("attempt", progress.attempts);
            advance(feed, &tenant, id, progress).await
        }
        Err(error) => Err(error),
    };
    match ended {
        Ok(report) => {
            if !F::KEEPS_STAGING {
                unstage(&tenant, id, report.read, feed.batch_size()).await?;
            }
            span.record("read", report.read);
            span.record("written", report.written);
            span.record("rejected", report.rejected);
            span.record("status", "done");
            Ok(report)
        }
        Err(error) => {
            span.record("status", "failed");
            span.record("otel.status_code", "error");
            tracing::trace!(
                name: "conveyance.count",
                feed = F::NAME,
                monotonic_counter.conveyance.attempts.failed = 1,
            );
            fail::<F>(&tenant, id, &error).await?;
            Err(error)
        }
    }
}

/// Cancels the run `id` of the feed `F` in the work's tenant, and returns its status.
///
/// The run is then [`State::Cancelled`] for good. A [`resume`] of it applies nothing, and returns
/// [`Cancelled`]. A worker that has the run in progress commits the step that it is in, which the
/// call waits for, and no later one. The batches that the run committed stay in the application's
/// tables, and its feed's [`finish`](Feed::finish) never runs.
///
/// A run that ended before the call stays as it was, so the status can be [`State::Done`].
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed};
/// # #[laravel::input]
/// # struct CustomerInput { email: String }
/// # struct ImportCustomers;
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::text("") }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// use redhaven_conveyance::{State, cancel};
///
/// # async fn stop(run: laravel::str::Uuid) -> laravel::Result<()> {
/// let status = cancel::<ImportCustomers>(run).await?;
/// if status.state == State::Done {
///     println!("the run was already done");
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// [`Error::UnknownRun`], [`Error::InvalidName`], an error of the tenant, such as
/// [`Error::Outside`], or the database's error.
pub async fn cancel<F: Feed>(id: Uuid) -> laravel::Result<Status> {
    let tenant = check::<F>()?;
    db::table(RUNS)
        .filter(of_the_run::<F>(&tenant, id) & goes_on())
        .update(values! {
            status: "cancelled",
            updated_at: laravel::now().timestamp(),
        })
        .await?;
    let status = status::<F>(id).await?;
    status.ok_or_else(|| Error::UnknownRun { feed: F::NAME }.into())
}

/// Deletes the staged records of each run of `feed` in the work's tenant that ended at least
/// `older_than` ago, and returns how many it deleted.
///
/// A run ended when it is done, superseded, or cancelled. It reads its staging no more, so its
/// staging is only its audit trail. Its row and its quarantine stay: [`prune_quarantine`] and
/// [`forget_runs`] delete them. Each other run keeps its staging.
///
/// Each delete takes at most the feed's `batch_size` of records, so a large run deletes in many
/// short statements.
///
/// # Errors
///
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], or the database's
/// error. A prune that stops keeps what it deleted, and the next prune goes on.
pub async fn prune<F: Feed>(feed: &F, older_than: Duration) -> laravel::Result<u64> {
    let tenant = check::<F>()?;
    let Some(before) = time_before(older_than) else {
        return Ok(0);
    };
    let mut deleted = 0;
    for (id, fetched) in ended_runs::<F>(&tenant, before, Some(STAGING)).await? {
        deleted += unstage(&tenant, id, count_of(fetched), feed.batch_size()).await?;
    }
    Ok(deleted)
}

/// Deletes the quarantine of each run of the feed `F` in the work's tenant that ended at least
/// `older_than` ago, and returns how many records it deleted.
///
/// A record in the quarantine holds the values of its source, such as the email of a customer. So
/// delete it once no one needs to mend it, or to [retry](retry_rejected) it. A run ended when it is done, superseded, or cancelled.
/// Its row stays, with its counts, and so does its staging, which can hold the same record: that
/// is what [`prune`] deletes. A run that failed keeps its quarantine until it ends, so [`cancel`]
/// one that no call will resume.
///
/// Each delete takes at most 500 records.
///
/// # Errors
///
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], or the database's
/// error. A call that stops keeps what it deleted, and the next call goes on.
pub async fn prune_quarantine<F: Feed>(older_than: Duration) -> laravel::Result<u64> {
    let tenant = check::<F>()?;
    let Some(before) = time_before(older_than) else {
        return Ok(0);
    };
    let mut deleted = 0;
    for (id, _) in ended_runs::<F>(&tenant, before, Some(QUARANTINE)).await? {
        deleted += empty(QUARANTINE, || of_the_records(&tenant, id)).await?;
    }
    Ok(deleted)
}

/// Deletes each run of the feed `F` in the work's tenant that ended at least `older_than` ago, with
/// its staging and its quarantine, and returns how many runs it deleted.
///
/// The rows are gone for good, and with them the audit trail of the run: [`status`] of it is
/// `None`, and a [`resume`] of it is [`Error::UnknownRun`]. The rows that the feed's
/// [`write`](Feed::write) wrote stay.
///
/// A run ended when it is done, superseded, or cancelled. A run that failed can go on, so it stays
/// until it ends. [`cancel`] one that no call will resume.
///
/// A source that [`continues`](Source::continues) from the last done run, such as
/// [`Table::changed_since_last_run`](crate::Table::changed_since_last_run), starts from the whole
/// source again once that run is gone.
///
/// The run's row goes last, after deletes of at most 500 records each. So a call that stops leaves
/// the run for the next call. With the row go the records that a [`retry_rejected`] at the same time
/// rejected again.
///
/// # Errors
///
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], or the database's
/// error. A call that stops keeps what it deleted, and the next call goes on.
pub async fn forget_runs<F: Feed>(older_than: Duration) -> laravel::Result<u64> {
    let tenant = check::<F>()?;
    if F::SUPERSEDES {
        supersede::<F>(&tenant).await?;
    }
    let Some(before) = time_before(older_than) else {
        return Ok(0);
    };
    let mut forgotten = 0;
    for (id, _) in ended_runs::<F>(&tenant, before, None).await? {
        for table in [STAGING, QUARANTINE] {
            empty(table, || of_the_records(&tenant, id)).await?;
        }
        forgotten += db::transaction(async |_| {
            let run = db::table(RUNS)
                .filter(of_the_run::<F>(&tenant, id) & col("updated_at").le(before))
                .delete()
                .await?;
            if run > 0 {
                db::table(QUARANTINE)
                    .filter(of_the_records(&tenant, id))
                    .delete()
                    .await?;
            }
            Ok(run)
        })
        .await?;
    }
    Ok(forgotten)
}

fn time_before(age: Duration) -> Option<Timestamp> {
    laravel::now().timestamp().checked_sub(age).ok()
}

async fn ended_runs<F: Feed>(
    tenant: &Tenant,
    before: Timestamp,
    with_records_in: Option<&'static str>,
) -> laravel::Result<Vec<(Uuid, i64)>> {
    let with_records = with_records_in.map(|table| {
        let runs = db::table(table)
            .select(["run_id"])
            .filter(col(COLUMN).eq(tenant.as_str()));
        col("id").is_in(runs)
    });
    db::table(RUNS)
        .select(["id", "fetched"])
        .filter(
            col(COLUMN).eq(tenant.as_str())
                & col("feed").eq(F::NAME)
                & col("status").is_in(ENDED)
                & col("updated_at").le(before),
        )
        .filter(with_records)
        .get()
        .await
}

fn of_the_records(tenant: &Tenant, id: Uuid) -> db::Condition {
    col(COLUMN).eq(tenant.as_str()) & col("run_id").eq(id)
}

async fn empty(table: &'static str, records: impl Fn() -> db::Condition) -> laravel::Result<u64> {
    let mut deleted = 0;
    loop {
        let next: Option<(Uuid, i64)> = db::table(table)
            .select(["run_id", "number"])
            .filter(records())
            .order_by("run_id")
            .order_by("number")
            .lock_for_update()
            .first()
            .await?;
        let Some((run, first)) = next else {
            return Ok(deleted);
        };
        deleted += db::table(table)
            .filter(records() & col("run_id").eq(run) & col("number").lt(first + LARGEST_DELETE))
            .delete()
            .await?;
    }
}

async fn unstage(tenant: &Tenant, id: Uuid, fetched: u64, size: usize) -> laravel::Result<u64> {
    let size = size.max(1);
    let mut deleted = 0;
    for from in (0..fetched).step_by(size) {
        deleted += db::table(STAGING)
            .filter(of_the_records(tenant, id) & col("number").le(signed(from + count(size))))
            .delete()
            .await?;
    }
    Ok(deleted)
}

/// Deletes every row that Conveyance holds of the work's tenant on the work's connection, and
/// returns how many it deleted.
///
/// The rows are gone for good: each run of each feed, with its counts and its checkpoint, each
/// staged record, and each record in the quarantine. The rows of every other tenant stay, and so
/// do the rows of no tenant. The rows that a feed's [`write`](Feed::write) wrote stay too. They
/// are the application's.
///
/// A tenancy package deletes a tenant's rows of the three tables on the application's connection,
/// or with the tenant's database. It knows of no other connection. So an application whose runs
/// are on another one, in `laravel::db::using_connection`, calls this there, in the tenant, before
/// it deletes the tenant:
///
/// ```no_run
/// # mod redhaven_tenantry {
/// #     pub async fn run<T, W>(_: &str, work: impl FnOnce() -> W) -> laravel::Result<T>
/// #     where
/// #         W: Future<Output = laravel::Result<T>>,
/// #     {
/// #         work().await
/// #     }
/// #     pub mod tenants {
/// #         pub async fn delete(_: &str) -> laravel::Result<()> { Ok(()) }
/// #     }
/// # }
/// use laravel::db;
/// use redhaven_conveyance::forget_tenant;
///
/// # async fn delete(tenant: &str) -> laravel::Result<()> {
/// redhaven_tenantry::run(tenant, || {
///     db::using_connection("warehouse", forget_tenant())
/// })
/// .await?;
/// redhaven_tenantry::tenants::delete(tenant).await?;
/// # Ok(())
/// # }
/// ```
///
/// Stop the tenant's imports first. A run in progress ends with [`Error::UnknownRun`] at its next
/// step, and leaves no row of Conveyance's behind. The batches that it committed stay in the
/// application's tables. A run that starts after the call has new rows.
///
/// The runs go first, in one statement. Then each delete takes at most 500 records, so a tenant
/// with many records goes in many short statements. A call that stops keeps what it deleted, and
/// the next call deletes the rest.
///
/// # Errors
///
/// [`NoTenant`](crate::NoTenant) in central, outside a tenant, or in a tenant with an empty ID,
/// before any SQL, with a tenancy package or without one. Else the database's error.
pub async fn forget_tenant() -> laravel::Result<u64> {
    let tenant = Tenant::only()?;
    let of_the_tenant = || col(COLUMN).eq(tenant.as_str());
    let mut deleted = db::table(RUNS).filter(of_the_tenant()).delete().await?;
    for table in [STAGING, QUARANTINE] {
        deleted += empty(table, of_the_tenant).await?;
    }
    Ok(deleted)
}

/// Reads the run `id` of the feed `F` in the work's tenant, and returns its status, or `None`
/// when the tenant has no such run.
///
/// It reads the tenant as [`resume`] does, before any SQL. A run of another tenant or another
/// feed is `None`, as an unknown ID is.
///
/// It writes nothing, and takes no lock. It never claims or resumes the run. So an application
/// can poll a run that a queued job resumes:
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed, State};
/// # #[laravel::input]
/// # struct CustomerInput { email: String }
/// # struct ImportCustomers;
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::text("") }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// # async fn poll(run: laravel::str::Uuid) -> laravel::Result<()> {
/// let status = redhaven_conveyance::status::<ImportCustomers>(run).await?;
/// if let Some(status) = status.filter(|status| status.state == State::Done) {
///     println!("{} records, {} written", status.report.read, status.report.written);
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], or the database's
/// error.
pub async fn status<F: Feed>(id: Uuid) -> laravel::Result<Option<Status>> {
    let tenant = check::<F>()?;
    let row: Option<StatusRow> = db::table(RUNS)
        .select(STATUS_COLUMNS)
        .filter(of_the_run::<F>(&tenant, id))
        .use_write_connection()
        .first()
        .await?;
    Ok(row.map(status_of))
}

/// Lists the runs of the feed `F` in the work's tenant that `query` asks for, newest first, by
/// pages of 50.
///
/// It reads the tenant as [`status`] does, before any SQL. It never lists a run of another tenant
/// or another feed. It lists the runs of each [`VERSION`](Feed::VERSION) of the feed.
///
/// It writes nothing, and takes no lock. A page starts after the last run of the page before, by
/// the time it started and its ID. So a run that starts between two pages moves no other run.
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed, RunsQuery, State};
/// # #[laravel::input]
/// # struct CustomerInput { email: String }
/// # struct ImportCustomers;
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::text("") }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// # async fn list() -> laravel::Result<()> {
/// let failed = RunsQuery::default().state(State::Failed);
/// let page = redhaven_conveyance::runs::<ImportCustomers>(failed.clone()).await?;
/// if let Some(next) = page.next {
///     let second = redhaven_conveyance::runs::<ImportCustomers>(failed.after(next)).await?;
///     println!("{} more failed runs", second.runs.len());
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], a 422 for an
/// [`after`](RunsQuery::after) that is no `next` of a page, or the database's error.
pub async fn runs<F: Feed>(query: RunsQuery) -> laravel::Result<RunsPage> {
    let tenant = check::<F>()?;
    let after = query.after.as_deref().map(after_position).transpose()?;
    let before = match query.unchanged_for {
        None => None,
        Some(time) => match laravel::now().timestamp().checked_sub(time) {
            Ok(before) if before >= Timestamp::UNIX_EPOCH => Some(col("updated_at").le(before)),
            _ => {
                return Ok(RunsPage {
                    runs: Vec::new(),
                    next: None,
                });
            }
        },
    };
    let mut rows: Vec<StatusRow> = db::table(RUNS)
        .select(STATUS_COLUMNS)
        .filter(col(COLUMN).eq(tenant.as_str()) & col("feed").eq(F::NAME))
        .filter(query.state.map(in_state))
        .filter(before)
        .filter(after)
        .order_by(col("started_at").desc())
        .order_by(col("id").desc())
        .limit(count(PAGE) + 1)
        .use_write_connection()
        .get()
        .await?;
    let more = rows.len() > PAGE;
    rows.truncate(PAGE);
    let runs: Vec<Status> = rows.into_iter().map(status_of).collect();
    let next = runs.last().filter(|_| more).map(position);
    Ok(RunsPage { runs, next })
}

/// Lists the records in the quarantine of the run `id` of the feed `F` in the work's tenant, in the
/// order of their numbers: the first 50 whose number is above `after`.
///
/// Start with an `after` of 0, then give it the number of the last record of the page before, until
/// a page is empty. It writes nothing, and takes no lock. The run can be in any state.
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed};
/// # #[laravel::input]
/// # struct CustomerInput { email: String }
/// # struct ImportCustomers;
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::text("") }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// use redhaven_conveyance::rejected;
///
/// # async fn show(run: laravel::str::Uuid) -> laravel::Result<()> {
/// for row in rejected::<ImportCustomers>(run, 0).await? {
///     println!("{}: {:?} {}", row.number, row.record.get("Email"), row.errors);
/// }
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// [`Error::UnknownRun`], [`Error::InvalidName`], an error of the tenant, such as
/// [`Error::Outside`], or the database's error.
pub async fn rejected<F: Feed>(id: Uuid, after: u64) -> laravel::Result<Vec<Rejected>> {
    let tenant = check::<F>()?;
    known::<F>(id).await?;
    let rows: Vec<(i64, Value, Value)> = db::table(QUARANTINE)
        .select(["number", "record", "errors"])
        .filter(of_the_records(&tenant, id) & col("number").gt(signed(after)))
        .order_by("number")
        .limit(count(PAGE))
        .use_write_connection()
        .get()
        .await?;
    let rejected = |(number, stored, errors)| Rejected {
        number: count_of(number),
        record: record_of(&stored),
        errors,
    };
    Ok(rows.into_iter().map(rejected).collect())
}

/// Tries the rejected records of the done run `id` once more, with the code of `feed` as it is now,
/// and returns the run's report with its new counts.
///
/// Call it after you mended what rejected them, such as a rule of the feed's input. It reads the
/// quarantine and not the source, a [`batch_size`](Feed::batch_size) of records at a time, in the
/// order of their numbers. Each record goes through [`Feed::input`], the input's rules, and
/// [`Feed::check_batch`]. A valid one goes to [`Feed::write`] with the ID of its run, and leaves the
/// quarantine. Another one stays there, with its errors of now.
///
/// Each batch commits on its own, with the run's counts. So a call that stops keeps what it did, and
/// the next call goes on. Two calls at the same time write each record once.
///
/// # A retry writes last
///
/// The record of a retry is older than each record that the run, or a later run, wrote. So when a
/// key is in the source twice, or in a later file, the retry writes the older values over the newer
/// ones. When you still have the source, and it can have a key twice, start a new run instead.
///
/// For a feed that [`SUPERSEDES`](Feed::SUPERSEDES), only the newest run retries. An older one
/// returns [`Superseded`], and writes nothing.
///
/// # What it leaves out
///
/// It calls no [`after_batch`](Feed::after_batch), [`tolerates`](Feed::tolerates), or
/// [`finish`](Feed::finish), emits no event, and ignores the feed's [`VERSION`](Feed::VERSION).
///
/// # Errors
///
/// [`NotDone`] when the run isn't done, [`Superseded`], [`Error::UnknownRun`],
/// [`Error::InvalidName`], an error of the tenant, such as [`Error::Outside`], the error of the
/// feed's `check_batch` or `write`, or the database's error. The run stays done in each case.
pub async fn retry_rejected<F: Feed>(feed: &F, id: Uuid) -> laravel::Result<Report> {
    let tenant = check::<F>()?;
    let mut after = 0;
    let mut retries = 0;
    loop {
        let found = known::<F>(id).await?;
        if found.state != State::Done {
            return Err(NotDone { feed: F::NAME }.into());
        }
        refuse_older::<F>(&tenant, id).await?;
        match retry_batch(feed, &tenant, id, after).await {
            Ok(Some(last)) => {
                after = last;
                retries = 0;
            }
            Ok(None) => return Ok(known::<F>(id).await?.report),
            Err(error) if retries < RETRIES && cancelled(&error) && !db::in_transaction()? => {
                retries += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn retry_batch<F: Feed>(
    feed: &F,
    tenant: &Tenant,
    id: Uuid,
    after: i64,
) -> laravel::Result<Option<i64>> {
    let held: Vec<(Uuid, i64, Value)> = db::table(QUARANTINE)
        .select(["id", "number", "record"])
        .filter(of_the_records(tenant, id) & col("number").gt(after))
        .order_by("number")
        .limit(count(feed.batch_size().max(1)))
        .use_write_connection()
        .get()
        .await?;
    let (Some(first), Some(last)) = (held.first(), held.last()) else {
        return Ok(None);
    };
    let batch = Batch::of(tenant.id(), id, count_of(first.1));
    let last = last.1;
    let ids: Vec<Uuid> = held.iter().map(|(id, _, _)| *id).collect();
    let mut valid = Vec::new();
    let mut rows = Vec::new();
    let mut rejected = Vec::new();
    for (_, number, stored) in held {
        match input::check::<F::Input>(feed.input(&record_of(&stored))).await? {
            Checked::Accepted(row) => {
                valid.push((number, stored));
                rows.push(row);
            }
            Checked::Rejected(errors) => rejected.push((number, stored, errors)),
        }
    }
    let retried = db::transaction(async |_| {
        let done = db::table(RUNS)
            .filter(of_the_run::<F>(tenant, id) & col("status").eq("done"))
            .update(values! { updated_at: laravel::now().timestamp() })
            .await?;
        let locked: Vec<(Uuid,)> = db::table(QUARANTINE)
            .select(["id"])
            .filter(of_the_records(tenant, id) & col("id").is_in(ids.clone()))
            .lock_for_update()
            .get()
            .await?;
        if done == 0 || locked.len() < ids.len() {
            return Ok(false);
        }
        db::table(QUARANTINE)
            .filter(of_the_records(tenant, id) & col("id").is_in(ids))
            .delete()
            .await?;
        let results = if rows.is_empty() {
            Vec::new()
        } else {
            Box::pin(feed.check_batch(rows, &batch)).await?
        };
        let (accepted, unchecked) = sorted::<F>(valid, results)?;
        rejected.extend(unchecked);
        if !rejected.is_empty() {
            db::table(QUARANTINE)
                .insert(quarantined::<F>(tenant, id, rejected))
                .await?;
        }
        if !accepted.is_empty() {
            let written = signed(count(accepted.len()));
            db::table(RUNS)
                .filter(of_the_run::<F>(tenant, id))
                .update(values! {
                    written: col("written") + written,
                    rejected: col("rejected") - written,
                })
                .await?;
            feed.write(last_of_each_key(feed, accepted), &batch).await?;
        }
        refuse_older::<F>(tenant, id).await?;
        Ok(true)
    })
    .await?;
    Ok(Some(if retried { last } else { after }))
}

async fn refuse_older<F: Feed>(tenant: &Tenant, id: Uuid) -> laravel::Result<()> {
    if !F::SUPERSEDES {
        return Ok(());
    }
    let newest: Option<(Timestamp, Uuid)> = newest::<F>(tenant).lock_for_update().first().await?;
    match newest {
        Some((_, newest)) if newest != id => Err(Superseded { feed: F::NAME }.into()),
        _ => Ok(()),
    }
}

async fn known<F: Feed>(id: Uuid) -> laravel::Result<Status> {
    let status = status::<F>(id).await?;
    status.ok_or_else(|| Error::UnknownRun { feed: F::NAME }.into())
}

fn record_of(stored: &Value) -> Record {
    Record::from_stored(stored).unwrap_or_else(|| Record::new([("record", stored.to_string())]))
}

fn in_state(state: State) -> db::Condition {
    match state {
        State::Pending => col("status").eq("pending"),
        State::Running => col("status").is_not_in(["pending", "failed"]) & goes_on(),
        State::Failed => col("status").eq("failed"),
        State::Done => col("status").eq("done"),
        State::Superseded => col("status").eq("superseded"),
        State::Cancelled => col("status").eq("cancelled"),
    }
}

fn position(last: &Status) -> String {
    format!("{}-{}", last.started_at.as_microsecond(), last.report.run)
}

fn after_position(text: &str) -> laravel::Result<db::Condition> {
    let read = || {
        let (started, id) = text.split_once('-')?;
        let started = Timestamp::from_microsecond(started.parse().ok()?).ok()?;
        Some((started, Uuid::parse_str(id).ok()?))
    };
    let (started, id) = read().ok_or_else(|| {
        laravel::abort_with(
            422,
            "`after` is no place in the list of runs; give it the `next` of a page, unchanged",
        )
    })?;
    Ok(older_than(started, id))
}

fn older_than(started: Timestamp, id: Uuid) -> db::Condition {
    col("started_at").lt(started) | (col("started_at").eq(started) & col("id").lt(id))
}

type StatusRow = (
    Uuid,
    String,
    i64,
    i64,
    i64,
    i64,
    Option<String>,
    Timestamp,
    Timestamp,
    Option<Timestamp>,
);

const STATUS_COLUMNS: [&str; 10] = [
    "id",
    "status",
    "fetched",
    "written",
    "rejected",
    "attempts",
    "error",
    "started_at",
    "updated_at",
    "finished_at",
];

fn status_of(row: StatusRow) -> Status {
    let (run, state, read, written, rejected, attempts, error, started_at, updated_at, finished_at) =
        row;
    Status {
        state: match state.as_str() {
            "pending" => State::Pending,
            "failed" => State::Failed,
            "done" => State::Done,
            "superseded" => State::Superseded,
            "cancelled" => State::Cancelled,
            _ => State::Running,
        },
        report: Report {
            run,
            read: count_of(read),
            written: count_of(written),
            rejected: count_of(rejected),
            attempts: count_of(attempts),
        },
        error,
        started_at,
        updated_at,
        finished_at,
    }
}

fn check<F: Feed>() -> Result<Tenant, Error> {
    let name = F::NAME.chars().count();
    if !(1..=LONGEST_NAME).contains(&name) {
        return Err(Error::InvalidName { name: F::NAME });
    }
    Tenant::of::<F>()
}

fn of_the_run<F: Feed>(tenant: &Tenant, id: Uuid) -> db::Condition {
    col("id").eq(id) & col(COLUMN).eq(tenant.as_str()) & col("feed").eq(F::NAME)
}

fn goes_on() -> db::Condition {
    col("status").is_not_in(ENDED)
}

async fn allow_version<F: Feed>(tenant: &Tenant, id: Uuid) -> laravel::Result<()> {
    let Some(version) = F::VERSION else {
        return Ok(());
    };
    let row: Option<(String, Option<i64>)> = db::table(RUNS)
        .select(["status", "version"])
        .filter(of_the_run::<F>(tenant, id))
        .use_write_connection()
        .first()
        .await?;
    match row {
        Some((status, started))
            if !ENDED.contains(&status.as_str()) && started != Some(i64::from(version)) =>
        {
            Err(OtherVersion {
                feed: F::NAME,
                started: started.and_then(|started| u32::try_from(started).ok()),
                version,
            }
            .into())
        }
        _ => Ok(()),
    }
}

async fn claim<F: Feed>(tenant: &Tenant, id: Uuid) -> laravel::Result<Progress> {
    let before: Option<(String,)> = db::table(RUNS)
        .select(["status"])
        .filter(of_the_run::<F>(tenant, id))
        .use_write_connection()
        .first()
        .await?;
    let claimed = db::table(RUNS)
        .filter(of_the_run::<F>(tenant, id) & goes_on())
        .update(values! {
            status: "running",
            attempts: col("attempts") + 1,
            updated_at: laravel::now().timestamp(),
        })
        .await?;
    if F::SUPERSEDES && claimed > 0 {
        supersede::<F>(tenant).await?;
    }
    let progress = reread::<F>(tenant, id).await?;
    match before.as_ref().map(|(status,)| status.as_str()) {
        _ if claimed == 0 => {}
        Some("failed") => {
            tracing::info!(
                name: "conveyance.retry",
                attempt = progress.attempts,
                applied = progress.applied,
                "a run goes on after its last attempt failed"
            );
            tracing::trace!(
                name: "conveyance.count",
                feed = F::NAME,
                monotonic_counter.conveyance.runs.retried = 1,
            );
        }
        Some("running") => {
            tracing::info!(
                name: "conveyance.resume",
                attempt = progress.attempts,
                applied = progress.applied,
                "a run goes on after an attempt that never ended it"
            );
            tracing::trace!(
                name: "conveyance.count",
                feed = F::NAME,
                monotonic_counter.conveyance.runs.resumed = 1,
            );
        }
        _ => {}
    }
    Ok(progress)
}

fn of_the_feed<F: Feed>(tenant: &Tenant) -> db::Condition {
    col(COLUMN).eq(tenant.as_str()) & col("feed").eq(F::NAME)
}

fn newest<F: Feed>(tenant: &Tenant) -> db::Builder {
    db::table(RUNS)
        .select(["started_at", "id"])
        .filter(of_the_feed::<F>(tenant) & col("attempts").gt(0))
        .order_by(col("started_at").desc())
        .order_by(col("id").desc())
        .use_write_connection()
}

async fn last_done<F: Feed>(tenant: &Tenant) -> laravel::Result<Option<(String, Timestamp)>> {
    let version = F::VERSION.map(|version| col("version").eq(i64::from(version)));
    db::table(RUNS)
        .select(["cursor", "started_at"])
        .filter(of_the_feed::<F>(tenant) & col("status").eq("done"))
        .filter(version)
        .order_by(col("started_at").desc())
        .order_by(col("id").desc())
        .use_write_connection()
        .first()
        .await
}

async fn supersede<F: Feed>(tenant: &Tenant) -> laravel::Result<()> {
    let newest: Option<(Timestamp, Uuid)> = newest::<F>(tenant).first().await?;
    if let Some((started, id)) = newest {
        db::table(RUNS)
            .filter(of_the_feed::<F>(tenant) & goes_on() & older_than(started, id))
            .update(values! {
                status: "superseded",
                updated_at: laravel::now().timestamp(),
            })
            .await?;
    }
    Ok(())
}

async fn reread<F: Feed>(tenant: &Tenant, id: Uuid) -> laravel::Result<Progress> {
    type Row = (String, Option<String>, bool, i64, i64, i64, i64, i64);
    let row: Option<Row> = db::table(RUNS)
        .select([
            "status",
            "cursor",
            "exhausted",
            "fetched",
            "applied",
            "written",
            "rejected",
            "attempts",
        ])
        .filter(of_the_run::<F>(tenant, id))
        .use_write_connection()
        .first()
        .await?;
    let Some((status, cursor, exhausted, fetched, applied, written, rejected, attempts)) = row
    else {
        return Err(Error::UnknownRun { feed: F::NAME }.into());
    };
    let count = |value: i64| u64::try_from(value).unwrap_or_default();

    Ok(Progress {
        status,
        cursor,
        exhausted,
        fetched: count(fetched),
        applied: count(applied),
        written: count(written),
        rejected: count(rejected),
        attempts: count(attempts),
    })
}

async fn advance<F: Feed>(
    feed: &F,
    tenant: &Tenant,
    id: Uuid,
    mut progress: Progress,
) -> laravel::Result<Report> {
    let source = feed.source();
    let mut retries = 0;
    loop {
        let next = progress.next();
        if matches!(next, Next::Apply | Next::Fetch | Next::Finish) {
            tolerated(feed, &progress.run(tenant, id))?;
        }
        let moved = match next {
            Next::Apply => apply(feed, tenant, id, &progress).await,
            Next::Fetch => fetch(feed, &source, tenant, id, &progress).await,
            Next::Finish => finish(feed, tenant, id, &progress).await,
            Next::Done => return Ok(progress.report(id)),
            Next::Superseded => return Err(Superseded { feed: F::NAME }.into()),
            Next::Cancelled => return Err(Cancelled { feed: F::NAME }.into()),
        };
        let moved = match moved {
            Err(error) if retries < RETRIES && cancelled(&error) && !db::in_transaction()? => {
                retries += 1;
                tracing::info!(
                    name: "conveyance.cancelled",
                    applied = progress.applied,
                    retry = retries,
                    "the database cancelled a transaction of a run, which goes on"
                );
                None
            }
            moved => {
                retries = 0;
                moved?
            }
        };
        progress = match moved {
            Some(moved) => {
                counted(F::NAME, &progress, &moved);
                moved
            }
            None => reread::<F>(tenant, id).await?,
        };
    }
}

fn tolerated<F: Feed>(feed: &F, run: &Run) -> Result<(), TooManyRejected> {
    if run.rejected() == 0 || feed.tolerates(run) {
        return Ok(());
    }
    Err(TooManyRejected {
        feed: F::NAME,
        rejected: run.rejected(),
        read: run.read(),
    })
}

fn has_columns<F: Feed>(records: &[Record]) -> Result<(), MissingColumns> {
    let missing = |column: &&str| records.iter().all(|record| record.get(column).is_none());
    let columns: Vec<_> = F::REQUIRES.iter().copied().filter(missing).collect();
    if records.is_empty() || columns.is_empty() {
        return Ok(());
    }
    Err(MissingColumns {
        feed: F::NAME,
        columns,
    })
}

fn counted(feed: &str, before: &Progress, after: &Progress) {
    tracing::trace!(
        name: "conveyance.count",
        feed,
        monotonic_counter.conveyance.records.read = after.fetched - before.fetched,
        monotonic_counter.conveyance.records.written = after.written - before.written,
        monotonic_counter.conveyance.records.rejected = after.rejected - before.rejected,
    );
}

fn cancelled(error: &laravel::Error) -> bool {
    error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .is_some_and(|error| {
            matches!(
                error.kind,
                ErrorKind::Deadlock | ErrorKind::SerializationFailure
            ) || error.mysql_errno == Some(RECORD_CHANGED)
        })
}

async fn fetch<F: Feed>(
    feed: &F,
    source: &F::Source,
    tenant: &Tenant,
    id: Uuid,
    progress: &Progress,
) -> laravel::Result<Option<Progress>> {
    let limit = feed.batch_size().max(1);
    let mut cursor = progress.cursor.clone();
    if cursor.is_none()
        && source.continues()
        && let Some((last, started)) = last_done::<F>(tenant).await?
    {
        cursor = source.after_run(&last, started)?;
    }
    let read = Box::pin(source.read(cursor.as_deref(), limit)).await?;
    if progress.fetched == 0 {
        has_columns::<F>(&read.records)?;
    }
    let fetched = progress.fetched + count(read.records.len());
    let mut rows = Vec::with_capacity(read.records.len());
    for (number, record) in (progress.fetched + 1..).zip(&read.records) {
        rows.push(values! {
            tenant_id: tenant.as_str(),
            run_id: id,
            number: signed(number),
            record: record.stored(),
        });
    }
    let moved = Progress {
        status: progress.status.clone(),
        cursor: Some(read.cursor.clone()),
        exhausted: read.end,
        fetched,
        applied: progress.applied,
        written: progress.written,
        rejected: progress.rejected,
        attempts: progress.attempts,
    };
    let staged = db::transaction(async |_| {
        let claimed = db::table(RUNS)
            .filter(
                of_the_run::<F>(tenant, id)
                    & col("fetched").eq(signed(progress.fetched))
                    & goes_on(),
            )
            .update(values! {
                cursor: read.cursor.as_str(),
                exhausted: read.end,
                fetched: signed(fetched),
                updated_at: laravel::now().timestamp(),
            })
            .await?;
        if claimed == 0 {
            return Ok(false);
        }
        db::table(STAGING).insert(rows).await?;
        Ok(true)
    })
    .await?;

    Ok(staged.then_some(moved))
}

async fn apply<F: Feed>(
    feed: &F,
    tenant: &Tenant,
    id: Uuid,
    progress: &Progress,
) -> laravel::Result<Option<Progress>> {
    let limit = count(feed.batch_size().max(1));
    let staged: Vec<(i64, Value)> = db::table(STAGING)
        .select(["number", "record"])
        .filter(
            col(COLUMN).eq(tenant.as_str())
                & col("run_id").eq(id)
                & col("number").gt(signed(progress.applied)),
        )
        .order_by("number")
        .limit(limit)
        .use_write_connection()
        .get()
        .await?;
    let mut valid = Vec::new();
    let mut rows = Vec::new();
    let mut rejected = Vec::new();
    let mut last = progress.applied;
    for (number, stored) in staged {
        last = count_of(number);
        match input::check::<F::Input>(feed.input(&record_of(&stored))).await? {
            Checked::Accepted(row) => {
                valid.push((number, stored));
                rows.push(row);
            }
            Checked::Rejected(errors) => rejected.push((number, stored, errors)),
        }
    }
    let batch = Batch::of(tenant.id(), id, progress.applied + 1);
    let applied = db::transaction(async |_| {
        let mut moved = Progress {
            status: progress.status.clone(),
            cursor: progress.cursor.clone(),
            exhausted: progress.exhausted,
            fetched: progress.fetched,
            applied: last,
            written: progress.written + count(rows.len()),
            rejected: progress.rejected + count(rejected.len()),
            attempts: progress.attempts,
        };
        let claimed = db::table(RUNS)
            .filter(
                of_the_run::<F>(tenant, id)
                    & col("applied").eq(signed(progress.applied))
                    & goes_on(),
            )
            .update(values! {
                applied: signed(moved.applied),
                written: signed(moved.written),
                rejected: signed(moved.rejected),
                updated_at: laravel::now().timestamp(),
            })
            .await?;
        if claimed == 0 {
            return Ok(None);
        }
        let results = if rows.is_empty() {
            Vec::new()
        } else {
            Box::pin(feed.check_batch(rows, &batch)).await?
        };
        let (accepted, unchecked) = sorted::<F>(valid, results)?;
        let accepted = last_of_each_key(feed, accepted);
        if !unchecked.is_empty() {
            moved.written -= count(unchecked.len());
            moved.rejected += count(unchecked.len());
            db::table(RUNS)
                .filter(of_the_run::<F>(tenant, id))
                .update(values! {
                    written: signed(moved.written),
                    rejected: signed(moved.rejected),
                })
                .await?;
            rejected.extend(unchecked);
        }
        if !accepted.is_empty() {
            feed.write(accepted, &batch).await?;
        }
        let fields = rejected
            .iter()
            .map(|(number, _, errors)| (*number, fields_of(errors)))
            .collect();
        if !rejected.is_empty() {
            db::table(QUARANTINE)
                .insert(quarantined::<F>(tenant, id, rejected))
                .await?;
        }
        Ok(Some((moved, fields)))
    })
    .await?;

    let Some((moved, fields)) = applied else {
        return Ok(None);
    };
    let moved = committed(progress, moved, fields);
    notify(feed, &batch, progress, &moved).await;
    Ok(Some(moved))
}

async fn notify<F: Feed>(feed: &F, batch: &Batch, before: &Progress, after: &Progress) {
    if !matches!(db::in_transaction(), Ok(false)) {
        return;
    }
    let run = Run::of(
        batch.tenant().map(str::to_owned),
        batch.run(),
        after.fetched,
        after.written,
        after.rejected,
    );
    let counts = BatchCounts::of(
        after.applied - before.applied,
        after.written - before.written,
        after.rejected - before.rejected,
        run,
    );
    if Box::pin(feed.after_batch(batch, &counts)).await.is_err() {
        tracing::warn!(
            name: "conveyance.after_batch_failed",
            feed = F::NAME,
            run = %batch.run(),
            tenant = batch.tenant(),
            first = batch.first(),
            "a feed's `after_batch` failed, and the run goes on"
        );
    }
}

fn committed(before: &Progress, after: Progress, fields: Vec<(i64, String)>) -> Progress {
    for (number, fields) in fields {
        tracing::debug!(
            name: "conveyance.quarantine",
            number,
            fields,
            "a record went to the quarantine"
        );
    }
    tracing::info!(
        name: "conveyance.batch",
        first = before.applied + 1,
        records = after.applied - before.applied,
        written = after.written - before.written,
        rejected = after.rejected - before.rejected,
        "a run committed a batch"
    );
    after
}

fn fields_of(errors: &Value) -> String {
    errors.as_object().map_or_default(|errors| {
        errors
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(",")
    })
}

fn quarantined<F: Feed>(
    tenant: &Tenant,
    id: Uuid,
    rejected: Vec<(i64, Value, Value)>,
) -> Vec<Values> {
    rejected
        .into_iter()
        .map(|(number, stored, errors)| {
            values! {
                id: laravel::str::uuid7(),
                tenant_id: tenant.as_str(),
                feed: F::NAME,
                run_id: id,
                number: number,
                record: stored,
                errors: errors,
                quarantined_at: laravel::now().timestamp(),
            }
        })
        .collect()
}

type Sorted<I> = (Vec<I>, Vec<(i64, Value, Value)>);

fn sorted<F: Feed>(
    valid: Vec<(i64, Value)>,
    results: Vec<Result<F::Input, InvalidInput>>,
) -> laravel::Result<Sorted<F::Input>> {
    if results.len() != valid.len() {
        return Err(Error::UnevenCheck {
            feed: F::NAME,
            rows: valid.len(),
            results: results.len(),
        }
        .into());
    }
    let mut accepted = Vec::new();
    let mut rejected = Vec::new();
    for ((number, stored), result) in valid.into_iter().zip(results) {
        match input::checked(result) {
            Checked::Accepted(row) => accepted.push(row),
            Checked::Rejected(errors) => rejected.push((number, stored, errors)),
        }
    }
    Ok((accepted, rejected))
}

fn last_of_each_key<F: Feed>(feed: &F, rows: Vec<F::Input>) -> Vec<F::Input> {
    let keys: Vec<Option<String>> = rows.iter().map(|row| feed.key(row)).collect();
    let mut last = HashMap::new();
    for (at, key) in keys.iter().enumerate() {
        if let Some(key) = key {
            last.insert(key, at);
        }
    }
    rows.into_iter()
        .zip(&keys)
        .enumerate()
        .filter(|(at, (_, key))| key.as_ref().is_none_or(|key| last.get(key) == Some(at)))
        .map(|(_, (row, _))| row)
        .collect()
}

async fn finish<F: Feed>(
    feed: &F,
    tenant: &Tenant,
    id: Uuid,
    progress: &Progress,
) -> laravel::Result<Option<Progress>> {
    let now = laravel::now().timestamp();
    let run = progress.run(tenant, id);
    let ended = db::transaction(async |_| {
        let done = db::table(RUNS)
            .filter(
                of_the_run::<F>(tenant, id)
                    & col("applied").eq(signed(progress.applied))
                    & col("fetched").eq(signed(progress.fetched))
                    & col("exhausted").eq(true)
                    & goes_on(),
            )
            .update(values! {
                status: "done",
                error: None::<String>,
                updated_at: now,
                finished_at: now,
            })
            .await?;
        let ended = done > 0;
        if ended {
            Box::pin(feed.finish(&run)).await?;
        }
        Ok(ended)
    })
    .await?;
    if ended {
        tracing::info!(
            name: "conveyance.done",
            read = progress.fetched,
            written = progress.written,
            rejected = progress.rejected,
            "a run is done"
        );
        tracing::trace!(
            name: "conveyance.count",
            feed = F::NAME,
            monotonic_counter.conveyance.runs.done = 1,
        );
    }

    Ok(None)
}

async fn fail<F: Feed>(tenant: &Tenant, id: Uuid, error: &laravel::Error) -> laravel::Result<()> {
    let message: String = error.to_string().chars().take(LONGEST_ERROR).collect();
    db::table(RUNS)
        .filter(of_the_run::<F>(tenant, id) & goes_on())
        .update(values! {
            status: "failed",
            error: message,
            updated_at: laravel::now().timestamp(),
        })
        .await?;
    Ok(())
}

fn count(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

fn count_of(number: i64) -> u64 {
    u64::try_from(number).unwrap_or_default()
}

fn signed(number: u64) -> i64 {
    i64::try_from(number).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(fetched: u64, applied: u64, exhausted: bool, status: &str) -> Progress {
        Progress {
            status: status.to_owned(),
            cursor: None,
            exhausted,
            fetched,
            applied,
            written: 0,
            rejected: 0,
            attempts: 1,
        }
    }

    #[test]
    fn a_run_applies_what_it_staged_before_it_reads_more_and_finishes_last() {
        assert_eq!(progress(0, 0, false, "running").next(), Next::Fetch);
        assert_eq!(progress(5, 0, false, "running").next(), Next::Apply);
        assert_eq!(progress(5, 3, true, "running").next(), Next::Apply);
        assert_eq!(progress(5, 5, false, "failed").next(), Next::Fetch);
        assert_eq!(progress(5, 5, true, "running").next(), Next::Finish);
        assert_eq!(progress(5, 5, true, "done").next(), Next::Done);
        assert_eq!(progress(5, 3, false, "done").next(), Next::Done);
        assert_eq!(progress(5, 3, false, "superseded").next(), Next::Superseded);
        assert_eq!(progress(5, 3, false, "cancelled").next(), Next::Cancelled);
    }

    #[test]
    fn a_count_and_a_stored_number_convert_at_their_edges() {
        assert_eq!(count(7), 7);
        assert_eq!(count_of(7), 7);
        assert_eq!(count_of(-1), 0);
        assert_eq!(signed(7), 7);
        assert_eq!(signed(u64::MAX), i64::MAX);
    }
}
