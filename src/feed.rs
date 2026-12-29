use laravel::str::Uuid;
use serde_json::Value;

use crate::input::{Input, InvalidInput};
use crate::record::Record;
use crate::source::Source;

const BATCH: usize = 500;

/// A declared sync: where its records come from, how each becomes an input, and how a batch of
/// valid inputs is written to the application's models.
///
/// A feed is a plain struct that implements this trait. Its fields are what one sync needs, such
/// as the path of a file. A run is one pass of a feed over its source, from [`start`](crate::start)
/// and [`resume`](crate::resume).
///
/// ```
/// use laravel::db::{self, values};
/// use redhaven_conveyance::{Batch, Csv, Feed, Record};
/// use serde_json::{Value, json};
///
/// #[laravel::input]
/// struct CustomerInput {
///     #[validate(required, max_length(64))]
///     external_id: String,
///     #[validate(required, email)]
///     email: String,
///     #[validate(between(1, 10_000))]
///     seats: i64,
/// }
///
/// struct ImportCustomers {
///     path: String,
/// }
///
/// impl Feed for ImportCustomers {
///     const NAME: &'static str = "customers";
///     type Source = Csv;
///     type Input = CustomerInput;
///
///     fn source(&self) -> Csv {
///         Csv::file(&self.path)
///     }
///
///     fn input(&self, record: &Record) -> Value {
///         json!({
///             "external_id": record.text("Customer ID"),
///             "email": record.text("Email"),
///             "seats": record.number("Seats"),
///         })
///     }
///
///     fn key(&self, row: &CustomerInput) -> Option<String> {
///         Some(row.external_id.clone())
///     }
///
///     async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
///         let tenant = batch.tenant().unwrap_or_default();
///         let rows: Vec<_> = rows
///             .into_iter()
///             .map(|row| {
///                 values! {
///                     tenant_id: tenant,
///                     external_id: row.external_id,
///                     email: row.email,
///                     seats: row.seats,
///                 }
///             })
///             .collect();
///         db::table("customers")
///             .upsert(rows, ["tenant_id", "external_id"], ["email", "seats"])
///             .await?;
///         Ok(())
///     }
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` isn't a feed",
    label = "expected a feed",
    note = "implement `redhaven_conveyance::Feed` for `{Self}`"
)]
pub trait Feed: Send + Sync + 'static {
    /// The stored name of the feed, such as `"customers"`. Each run keeps it, so a change of the
    /// name hides the feed's runs.
    const NAME: &'static str;

    /// Whether the feed is central: it belongs to the platform, and to no tenant. It is `false` by
    /// default, so each tenant has its own runs of the feed.
    ///
    /// It counts only in a program with a tenancy package. There, a central feed runs only in
    /// central, and each other feed only in a tenant. The [crate docs](crate#tenants) give the
    /// whole rule.
    const CENTRAL: bool = false;

    /// Whether a run keeps its staged records once it is done, as its audit trail, until a
    /// [`prune`](crate::prune). It is `true` by default. When it is `false`, the [`resume`]
    /// that ends a run deletes the run's staging, a batch at a time. A resume of a done run
    /// deletes what is left, as after a stop. A superseded or cancelled run keeps its staging until
    /// a `prune`.
    ///
    /// [`resume`]: crate::resume
    const KEEPS_STAGING: bool = true;

    /// The version of the feed's code, such as `Some(2)`. It is `None` by default, and a run then
    /// goes on with whatever code resumes it.
    ///
    /// Raise it with a change that must not apply to the rest of a run in progress, such as one of
    /// [`Input`](Feed::Input), [`input`](Feed::input), or [`write`](Feed::write).
    /// [`start`](crate::start) stores it on the run. A [`resume`] of a run that has another version,
    /// or none, applies nothing and returns [`OtherVersion`](crate::OtherVersion). The run is then
    /// `failed`, with that error and the attempts it had. Start a new run. A run that is done
    /// returns its report, whatever its version.
    ///
    /// The refused run keeps the rows that it wrote, and its staging. A worker with the earlier code
    /// can still resume it.
    ///
    /// A run that started before the feed declared its first version has none. So the first
    /// version refuses it too.
    ///
    /// The column `version` of `conveyance_runs` holds it. So a feed with a version needs the
    /// migration of [`add_version!`](crate::add_version).
    ///
    /// [`resume`]: crate::resume
    const VERSION: Option<u32> = None;

    /// Whether a newer run of the feed takes over from the older ones. It is `false` by default, and
    /// each run then goes to its end, whatever other runs do.
    ///
    /// Set it for a feed whose runs each read the whole of one source, above all when its
    /// [`finish`](Feed::finish) deletes the rows that the run didn't write. Without it, an older run
    /// that a late retry resumes overwrites the rows of the newer run, and its `finish` deletes
    /// them.
    ///
    /// The first [`resume`] of a run marks each older run of the feed in the tenant that isn't done
    /// as [`Superseded`](crate::State::Superseded). It waits for a step of an older run that is in
    /// progress. From then on, the older run writes nothing, and a [`resume`] of it returns
    /// [`Superseded`](crate::Superseded). A run that no call resumed yet takes over from none. A
    /// run is older when its [`start`](crate::start) came first.
    ///
    /// The batches that an older run committed stay, until the newer run writes or deletes their
    /// rows. The newer run takes over for good, also when it then fails.
    ///
    /// All runs of the feed's [`NAME`](Feed::NAME) in the tenant count, whatever the feed's fields.
    /// So leave it `false` for a feed that imports many files, each in a run of its own.
    ///
    /// Call [`resume`] outside a transaction for such a feed. Inside one, the other runs don't see
    /// the take-over until it commits.
    ///
    /// [`resume`]: crate::resume
    const SUPERSEDES: bool = false;

    /// The columns that the source must have, by the names of its records, such as
    /// `&["Customer ID", "Email"]`. It is empty by default.
    ///
    /// A run whose first batch has no record with one of them stops with
    /// [`MissingColumns`](crate::MissingColumns), before it stages a record. So a file with a
    /// renamed column, or a CSV with another delimiter, writes nothing and rejects nothing. Without
    /// it, the run rejects each record, and is done.
    ///
    /// A record has a column when it has a value of that name, also an empty one. One record with
    /// the column is enough, since a line of a CSV can be short. A source without records passes.
    /// The names are those after [`Source::map`](crate::Source::map).
    const REQUIRES: &'static [&'static str] = &[];

    /// Where the records come from.
    type Source: Source;

    /// The struct that each record fills, and whose rules validate it: a `#[laravel::input]`
    /// struct.
    type Input: Input;

    /// The source of a run. Each resume calls it once, and reads it for each batch. So a source
    /// can keep what its reads share, such as the signed URL of a file on a disk.
    fn source(&self) -> Self::Source;

    /// The JSON that a record's input decodes from. By default, it is [`Record::to_json`]: each
    /// value as a string, by its name.
    fn input(&self, record: &Record) -> Value {
        record.to_json()
    }

    /// The key of a valid input, such as the ID of its customer. Of the rows of a batch with one
    /// key, only the last goes to [`write`](Feed::write), so one upsert of the batch writes each
    /// key once. By default, a row has no key, and each row goes to `write`.
    ///
    /// A row that a later row of its key replaced counts as written.
    fn key(&self, row: &Self::Input) -> Option<String> {
        let _ = row;
        None
    }

    /// Writes a batch of valid inputs to the application's models, as with a model's `upsert`.
    ///
    /// The rows are in the order of their records. Two rows of a batch can have one key, as when a
    /// file has a customer twice. One upsert of both fails on PostgreSQL, so give the feed a
    /// [`key`](Feed::key), as the example of [`Feed`] does, and the batch has the last row of each
    /// key.
    ///
    /// It runs in the transaction that moves the run's checkpoint past the batch. So a batch that
    /// fails moves nothing, and a resume gives the same rows again. A batch is written once: a
    /// second worker of the same run finds the checkpoint moved, and writes nothing.
    ///
    /// The database can cancel the transaction, as when two runs that write the same rows deadlock.
    /// Then nothing of the batch stays, and the run reads the batch's records again, and calls
    /// [`check_batch`](Feed::check_batch) and this again. So send nothing outside the database here,
    /// such as an email: a batch can send it twice. Work for after the commit goes in
    /// [`after_batch`](Feed::after_batch), whose failure doesn't stop the run, or in
    /// `laravel::db::after_commit`, whose failure does.
    ///
    /// # Errors
    ///
    /// Its own error, or the database's. The run stops, and a resume writes the batch again.
    fn write(
        &self,
        rows: Vec<Self::Input>,
        batch: &Batch,
    ) -> impl Future<Output = laravel::Result<()>> + Send;

    /// Checks a batch of valid inputs before [`write`](Feed::write), with what one query can
    /// see of all of them, such as the IDs of their related models.
    ///
    /// It returns one result for each row, in the order of the rows. An `Ok` row goes to `write`,
    /// as it is or with a field that the check filled in. An `Err` row goes to the quarantine,
    /// with its errors. By default, each row is `Ok` as it is. A batch without a valid input isn't
    /// checked.
    ///
    /// It runs in the transaction of [`write`](Feed::write), after the run moves its checkpoint
    /// past the batch. So a check that fails moves nothing, and a second worker of the same run
    /// finds the checkpoint moved, and checks nothing.
    ///
    /// ```
    /// use laravel::validation::InvalidInput;
    /// # #[laravel::input]
    /// # struct OrderInput { customer: String }
    ///
    /// fn checked(rows: Vec<OrderInput>, known: &[&str]) -> Vec<Result<OrderInput, InvalidInput>> {
    ///     rows.into_iter()
    ///         .map(|row| {
    ///             if known.contains(&row.customer.as_str()) {
    ///                 Ok(row)
    ///             } else {
    ///                 Err(InvalidInput::new().with("customer", "no customer has this ID"))
    ///             }
    ///         })
    ///         .collect()
    /// }
    /// # assert!(checked(vec![OrderInput { customer: "7".into() }], &[]).remove(0).is_err());
    /// ```
    ///
    /// # Errors
    ///
    /// Its own error, or the database's. The run stops, and a resume checks the batch again. The
    /// run also stops when the check returns more or fewer results than rows.
    fn check_batch(
        &self,
        rows: Vec<Self::Input>,
        batch: &Batch,
    ) -> impl Future<Output = laravel::Result<Vec<Result<Self::Input, InvalidInput>>>> + Send {
        let _ = batch;
        std::future::ready(Ok(rows.into_iter().map(Ok).collect()))
    }

    /// Runs after a batch committed, outside its transaction, such as to push the run's progress to
    /// a websocket. By default, it does nothing.
    ///
    /// It gets the batch and the counts, and never a record or an input:
    ///
    /// ```
    /// use redhaven_conveyance::{Batch, BatchCounts};
    ///
    /// async fn after_batch(batch: &Batch, counts: &BatchCounts) -> laravel::Result<()> {
    ///     let run = counts.run();
    ///     push(batch.run(), run.written(), run.rejected()).await
    /// }
    /// # async fn push(_: laravel::str::Uuid, _: u64, _: u64) -> laravel::Result<()> { Ok(()) }
    /// ```
    ///
    /// It runs in the run's tenant, as [`write`](Feed::write) does. It runs for each committed
    /// batch, also for one whose records were all rejected. A batch that rolled back has no call,
    /// and a batch that ran again after a deadlock has one.
    ///
    /// It runs at most once for a batch. A worker that stops between the commit and the call, as
    /// in a crash, skips it, and no resume makes up for it. So a call is a hint: read the run with
    /// [`status`](crate::status), or act on its end in [`finish`](Feed::finish).
    ///
    /// The run waits for it, so a slow one slows the run. Queue slow work.
    ///
    /// The call of the last batch comes before the same worker's [`finish`](Feed::finish). With two
    /// workers of one run, the calls can come in another order than the batches, and one can come
    /// after `finish`.
    ///
    /// A run inside a transaction of the caller never calls it, since its batches commit only with
    /// that transaction.
    ///
    /// # Errors
    ///
    /// Its own error, which stops nothing: the run goes on. The run emits the event
    /// `conveyance.after_batch_failed` without the error, which can quote tenant data. Report the
    /// error here to keep it.
    ///
    /// # Panics
    ///
    /// A panic isn't caught. It ends the call of [`resume`], as a panic of [`write`](Feed::write)
    /// does. The batch stays committed, and the next resume goes on after it.
    ///
    /// [`resume`]: crate::resume
    fn after_batch(
        &self,
        batch: &Batch,
        counts: &BatchCounts,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = (batch, counts);
        std::future::ready(Ok(()))
    }

    /// Whether the run goes on with the records that it rejected so far. It is `true` by default,
    /// and a run then goes to its end, also when it rejects each record.
    ///
    /// ```
    /// use redhaven_conveyance::Run;
    ///
    /// fn tolerates(run: &Run) -> bool {
    ///     run.rejected() <= 10 || run.rejected() * 20 <= run.read()
    /// }
    /// ```
    ///
    /// This one stops a run that rejected more than 10 records and more than 5% of those it read.
    ///
    /// The run asks after each batch that it committed, and before [`finish`](Feed::finish), once it
    /// rejected a record. The counts are those of the run so far, so many bad records at the start
    /// of a source stop a run that would have had few at its end.
    ///
    /// When it is `false`, the run stops with [`TooManyRejected`](crate::TooManyRejected). It is
    /// then `failed`, and its `finish` doesn't run. The batches that it committed stay, with the
    /// valid rows of the last one, and the rejected records are in the quarantine. A [`resume`] asks
    /// again first, so it applies nothing until the feed tolerates the counts.
    ///
    /// Give the same answer for the same counts, since each worker of a run asks for itself.
    ///
    /// [`resume`]: crate::resume
    fn tolerates(&self, run: &Run) -> bool {
        let _ = run;
        true
    }

    /// Ends a run, in the transaction that marks it done, after its last batch. By default, it
    /// does nothing.
    ///
    /// A sync that deletes what its source no longer has deletes here the rows that no batch of
    /// the run wrote. Its [`write`](Feed::write) stamps each row with [`Batch::run`], and this
    /// deletes the feed's rows of the tenant with another stamp.
    ///
    /// A record in the quarantine wrote no row. So such a delete also deletes the row of each
    /// record that the run rejected, and each row, when the source was empty. Skip it when
    /// [`Run::rejected`] isn't 0 or [`Run::read`] is 0. And give the feed
    /// [`SUPERSEDES`](Feed::SUPERSEDES), so that an older run never deletes the rows of a newer one:
    ///
    /// ```
    /// use laravel::db::{self, col};
    /// use redhaven_conveyance::Run;
    ///
    /// async fn finish(run: &Run) -> laravel::Result<()> {
    ///     if run.rejected() > 0 || run.read() == 0 {
    ///         return Ok(());
    ///     }
    ///     db::table("customers")
    ///         .filter(
    ///             col("tenant_id").eq(run.tenant().unwrap_or_default())
    ///                 & col("run_id").ne(run.id()),
    ///         )
    ///         .delete()
    ///         .await?;
    ///     Ok(())
    /// }
    /// ```
    ///
    /// **Never delete so in a run that reads only a part of its source**, such as one of
    /// [`Table::changed_since_last_run`](crate::Table::changed_since_last_run). The rows that it
    /// didn't write are the ones that didn't change. Give the feed a field that says whether the run
    /// reads the whole source, and return before the delete when it doesn't.
    ///
    /// It runs once for a run. A second worker of the same run finds it done, and runs nothing.
    /// When the database cancels the transaction, as in a deadlock, nothing of `finish` stays, and
    /// the run calls it again.
    ///
    /// # Errors
    ///
    /// Its own error, or the database's. The run stays undone, and a resume runs `finish` again.
    fn finish(&self, run: &Run) -> impl Future<Output = laravel::Result<()>> + Send {
        let _ = run;
        std::future::ready(Ok(()))
    }

    /// How many records a read takes, and how many rows a write gets at most. It is 500 by
    /// default, and 1 at least.
    ///
    /// A run applies a batch in one transaction, so that the batch is written whole or not at all.
    /// The run reads the staged records and validates them before the transaction. The transaction
    /// then holds [`check_batch`](Feed::check_batch), [`write`](Feed::write), and the insert into
    /// the quarantine. The rows that `write` wrote stay locked until it commits.
    ///
    /// So a large batch holds its locks longer. Return a smaller number when other work waits for
    /// those rows. Send no request to another service in `check_batch` or `write`, since the
    /// transaction stays open while it waits.
    fn batch_size(&self) -> usize {
        BATCH
    }
}

/// What a [`Feed::write`] needs to know of its batch. [`Feed::after_batch`] gets it too.
#[derive(Debug)]
pub struct Batch {
    tenant: Option<String>,
    run: Uuid,
    first: u64,
}

impl Batch {
    pub(crate) fn of(tenant: Option<String>, run: Uuid, first: u64) -> Self {
        Self { tenant, run, first }
    }

    /// The ID of the run's tenant, or `None` for a run of no tenant.
    ///
    /// A write to a table that tenants share sets its tenant column to this ID, since a model's
    /// `upsert` runs no hooks. A tenant's own database needs no such column.
    #[must_use]
    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }

    /// The ID of the run.
    #[must_use]
    pub fn run(&self) -> Uuid {
        self.run
    }

    /// The number of the first record of the batch in its source, from 1. The rows of the batch
    /// are the valid ones of the records from there, in order.
    #[must_use]
    pub fn first(&self) -> u64 {
        self.first
    }
}

/// The counts of a batch that committed, for [`Feed::after_batch`].
#[derive(Debug)]
pub struct BatchCounts {
    records: u64,
    written: u64,
    rejected: u64,
    run: Run,
}

impl BatchCounts {
    pub(crate) fn of(records: u64, written: u64, rejected: u64, run: Run) -> Self {
        Self {
            records,
            written,
            rejected,
            run,
        }
    }

    /// How many records the batch has: those written and those rejected.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.records
    }

    /// How many valid rows the batch wrote, as [`Run::written`] counts them.
    #[must_use]
    pub fn written(&self) -> u64 {
        self.written
    }

    /// How many records the batch put in the quarantine.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected
    }

    /// The run, with its counts up to this batch. The source can have more records than
    /// [`Run::read`] says, since the run reads them a batch at a time.
    #[must_use]
    pub fn run(&self) -> &Run {
        &self.run
    }
}

/// What a [`Feed::finish`] needs to know of its run. [`Feed::tolerates`] gets it too, with the
/// counts so far.
#[derive(Debug)]
pub struct Run {
    tenant: Option<String>,
    id: Uuid,
    read: u64,
    written: u64,
    rejected: u64,
}

impl Run {
    pub(crate) fn of(
        tenant: Option<String>,
        id: Uuid,
        read: u64,
        written: u64,
        rejected: u64,
    ) -> Self {
        Self {
            tenant,
            id,
            read,
            written,
            rejected,
        }
    }

    /// The ID of the run's tenant, or `None` for a run of no tenant.
    #[must_use]
    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }

    /// The ID of the run, as [`Batch::run`] gave it to each write.
    #[must_use]
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// How many records the run read from its source.
    #[must_use]
    pub fn read(&self) -> u64 {
        self.read
    }

    /// How many valid rows the run wrote: those that the feed's write got, and those that a later
    /// row of their key replaced.
    #[must_use]
    pub fn written(&self) -> u64 {
        self.written
    }

    /// How many records the run put in the quarantine.
    #[must_use]
    pub fn rejected(&self) -> u64 {
        self.rejected
    }
}
