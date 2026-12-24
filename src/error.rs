use laravel::errors::Status;

/// Why [`forget_tenant`](crate::forget_tenant) deleted nothing: the work is in no tenant.
///
/// `downcast_ref::<redhaven_conveyance::NoTenant>()` reads it back from the [`laravel::Error`].
#[derive(Debug, thiserror::Error)]
#[error(
    "the work is in no tenant, so there is no tenant whose runs `forget_tenant` can delete; call \
     it in the tenant with the tenancy package, before the tenancy package deletes the tenant"
)]
#[non_exhaustive]
pub struct NoTenant;

/// A [`resume`](crate::resume) refused a run, since a feed of another
/// [`VERSION`](crate::Feed::VERSION) started it.
///
/// It reaches the caller in a [`laravel::Error`], as each [`Error`] does.
#[derive(Debug, thiserror::Error)]
#[error(
    "a run of the feed `{feed}` started with {}, and the feed now has version {version}; start a \
     new run, or resume the run with the code that started it",
    started.map_or_else(|| "no version".to_owned(), |started| format!("version {started}"))
)]
#[non_exhaustive]
pub struct OtherVersion {
    /// The feed's stored name.
    pub feed: &'static str,
    /// The version of the feed that started the run, or `None` for a feed without one.
    pub started: Option<u32>,
    /// The feed's version now.
    pub version: u32,
}

/// A [`resume`](crate::resume) refused a run, since a newer run of its feed took over. The feed
/// [`SUPERSEDES`](crate::Feed::SUPERSEDES).
///
/// It reaches the caller in a [`laravel::Error`], as each [`Error`] does.
#[derive(Debug, thiserror::Error)]
#[error(
    "a newer run of the feed `{feed}` took over from this run, which writes nothing more; leave \
     the feed to the newer run, or start a new one"
)]
#[non_exhaustive]
pub struct Superseded {
    /// The feed's stored name.
    pub feed: &'static str,
}

/// A [`resume`](crate::resume) refused a run, since a [`cancel`](crate::cancel) ended it.
///
/// It reaches the caller in a [`laravel::Error`], as each [`Error`] does.
#[derive(Debug, thiserror::Error)]
#[error(
    "a `cancel` ended this run of the feed `{feed}`, which writes nothing more; start a new run to \
     read the source again"
)]
#[non_exhaustive]
pub struct Cancelled {
    /// The feed's stored name.
    pub feed: &'static str,
}

/// A run stopped before it staged a record, since no record of its first batch has a column that its
/// feed [`REQUIRES`](crate::Feed::REQUIRES).
///
/// It reaches the caller in a [`laravel::Error`], as each [`Error`] does.
#[derive(Debug, thiserror::Error)]
#[error(
    "the source of a run of the feed `{feed}` lacks the columns `{}`; give the source these \
     columns, or fix how the feed reads it, such as the delimiter of a CSV, then resume the run",
    columns.join("`, `")
)]
#[non_exhaustive]
pub struct MissingColumns {
    /// The feed's stored name.
    pub feed: &'static str,
    /// The columns that the source lacks, in the order of `REQUIRES`.
    pub columns: Vec<&'static str>,
}

/// A run stopped, since it rejected more records than its feed
/// [`tolerates`](crate::Feed::tolerates).
///
/// It reaches the caller in a [`laravel::Error`], as each [`Error`] does.
#[derive(Debug, thiserror::Error)]
#[error(
    "a run of the feed `{feed}` rejected {rejected} of the {read} records that it read, which the \
     feed's `tolerates` refuses; read their errors in the quarantine, then fix the source and \
     start a new run, or tolerate them and resume this one"
)]
#[non_exhaustive]
pub struct TooManyRejected {
    /// The feed's stored name.
    pub feed: &'static str,
    /// How many records the run rejected.
    pub rejected: u64,
    /// How many records the run read.
    pub read: u64,
}

/// A [`retry_rejected`](crate::retry_rejected) refused a run that isn't done.
///
/// It reaches the caller in a [`laravel::Error`], as each [`Error`] does.
#[derive(Debug, thiserror::Error)]
#[error(
    "a run of the feed `{feed}` isn't done, and only a done run retries its rejected records; \
     resume the run to its end first, or start a new run when this one can't go on"
)]
#[non_exhaustive]
pub struct NotDone {
    /// The feed's stored name.
    pub feed: &'static str,
}

/// Why Conveyance stopped some work.
///
/// Each error reaches the caller in a [`laravel::Error`], so `?` returns it from a handler or a
/// job with its status. `downcast_ref::<redhaven_conveyance::Error>()` reads it back.
///
/// A row that its input rejects is no error. It goes to the quarantine, and the run goes on.
#[derive(Debug, thiserror::Error, Status)]
pub enum Error {
    /// No run of the feed has the ID in the work's tenant.
    ///
    /// A run belongs to the tenant that started it. So a run's ID names no run in another
    /// tenant, and a request gets a 404.
    #[error(
        "no run of the feed `{feed}` has this ID in the work's tenant; resume a run in the tenant \
         that started it, with the ID that `start` returned"
    )]
    #[status(404)]
    UnknownRun {
        /// The feed's stored name.
        feed: &'static str,
    },
    /// A feed's stored name, its `NAME`, is empty, or has more than 128 characters.
    #[error(
        "the stored name of the feed `{name}` has {} characters, and a stored name has 1 to 128; \
         give the feed a `NAME` of 1 to 128 characters, such as `\"customers\"`",
        name.chars().count()
    )]
    InvalidName {
        /// The feed's stored name.
        name: &'static str,
    },
    /// The source's cursor in the run's checkpoint isn't one that the source wrote.
    #[error(
        "the checkpoint of a run holds the cursor `{cursor}`, which its source didn't write; \
         resume the run with the source that started it"
    )]
    InvalidCursor {
        /// The cursor.
        cursor: String,
    },
    /// The source changed after the run read from it, so its records after the checkpoint aren't
    /// the ones that the run would have read.
    #[error(
        "the source of a run changed after the run read from it: {change}; start a new run, and \
         keep a source unchanged until its run is done"
    )]
    SourceChanged {
        /// What changed.
        change: String,
    },
    /// The source can't be read, or a record of it can't be parsed.
    #[error(
        "the source of a run can't be read at its record {record}: {message}; fix the source, \
         then resume the run"
    )]
    Unreadable {
        /// The number of the record, from 1, or 0 when the read failed before a record.
        record: u64,
        /// What the source said.
        message: String,
    },
    /// A feed's [`check_batch`](crate::Feed::check_batch) returned more or fewer results than it
    /// got rows.
    #[error(
        "the `check_batch` of the feed `{feed}` returned {results} results for {rows} rows; \
         return one result for each row, in the order of the rows"
    )]
    UnevenCheck {
        /// The feed's stored name.
        feed: &'static str,
        /// How many rows the check got.
        rows: usize,
        /// How many results it returned.
        results: usize,
    },
    /// The work is in no tenant and not in central, and the program has a tenancy package. So
    /// the run has no tenant.
    ///
    /// A task from `tokio::spawn` or `laravel::task::spawn` starts outside, and so does a queued job
    /// on a worker.
    #[error(
        "the work on a run of `{feed}` is in no tenant and not in central; run it in its tenant \
         with the tenancy package: a queued job carries its tenant, and a task keeps it only when \
         the tenancy package spawns it"
    )]
    Outside {
        /// The feed's stored name.
        feed: &'static str,
    },
    /// The program has a tenancy package, the feed is central, and the work is in a tenant.
    #[error(
        "the feed `{feed}` is central, and the work on its run is in a tenant; run the call in \
         central with the tenancy package, or remove `const CENTRAL: bool = true` from the feed so \
         that each tenant has its own runs"
    )]
    CentralInTenant {
        /// The feed's stored name.
        feed: &'static str,
    },
    /// The program has a tenancy package, the feed belongs to a tenant, and the work is in
    /// central.
    ///
    /// A tenancy package can run a request that names no tenant in central.
    #[error(
        "the feed `{feed}` belongs to a tenant, and the work on its run is in central; run the \
         call in the run's tenant with the tenancy package, or give the feed \
         `const CENTRAL: bool = true` if it belongs to the platform"
    )]
    TenantInCentral {
        /// The feed's stored name.
        feed: &'static str,
    },
    /// The work is in a tenant whose ID is empty, or has more than 63 characters. The message
    /// leaves the ID out.
    #[error(
        "the work on a run of `{feed}` is in a tenant whose ID has {length} characters, and a \
         tenant's ID has 1 to 63; give each tenant an ID of 1 to 63 characters"
    )]
    InvalidTenant {
        /// The feed's stored name.
        feed: &'static str,
        /// The number of characters of the tenant's ID.
        length: usize,
    },
    /// The work is in a scope of `redhaven-tenant-contract` that this version of Conveyance doesn't know.
    /// A later 1.x release of `redhaven-tenant-contract` can add one.
    #[error(
        "the work on a run of `{feed}` is in a scope of `redhaven-tenant-contract` that this version of \
         Conveyance doesn't know; update `redhaven-conveyance`"
    )]
    UnknownScope {
        /// The feed's stored name.
        feed: &'static str,
    },
}
