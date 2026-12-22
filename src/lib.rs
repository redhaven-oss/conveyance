//! Declared, checkpointed syncs into the models of Laravel for Rust.
//!
//! A [`Feed`] declares one sync: its [`Source`], the [`Input`] that each record fills, and how a
//! batch of valid inputs is written to the application's models. A run is one pass of a feed
//! over its source. [`start`] makes a run, and [`resume`] runs it to its end:
//!
//! ```no_run
//! # use redhaven_conveyance::{Batch, Csv, Feed};
//! # #[laravel::input]
//! # struct CustomerInput { email: String }
//! # struct ImportCustomers { path: String }
//! # impl Feed for ImportCustomers {
//! #     const NAME: &'static str = "customers";
//! #     type Source = Csv;
//! #     type Input = CustomerInput;
//! #     fn source(&self) -> Csv { Csv::file(&self.path) }
//! #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
//! # }
//! # async fn import(path: String) -> laravel::Result<()> {
//! let feed = ImportCustomers { path };
//! let run = redhaven_conveyance::start(&feed).await?;
//! let report = redhaven_conveyance::resume(&feed, run).await?;
//! assert_eq!(report.read, report.written + report.rejected);
//! # Ok(())
//! # }
//! ```
//!
//! A run reads its source in batches. It stages each batch of records, then validates each
//! staged record with its input. The feed writes the valid rows, and the others go to the
//! quarantine with their errors. Each step commits with the run's checkpoint. So a run that stops
//! at any step resumes after its last committed batch, and applies each record once.
//!
//! The database keeps each run, in three tables that a migration of the application creates with
//! [`create_tables!`]. Conveyance uses the database driver that the application's `laravel-rust`
//! selects.
//!
//! A run that should go on in the background is a queued job of the application. [`resume_job!`]
//! writes it: it holds the feed and the run's ID, and its `handle` calls [`resume`]. The job runs
//! again when the worker fails it.
//!
//! # Tenants
//!
//! A tenancy package runs each piece of work in a tenant, or in central, which is work for the
//! platform and for no tenant. It says so through the crate `redhaven-tenant-contract`, which Conveyance
//! reads. Conveyance needs Tenantry 0.12.1 or later. An earlier Tenantry says nothing there. Adding
//! a crate doesn't update the lock file, so an application that already has Tenantry can keep an
//! earlier one when it adds Conveyance. The provider of an earlier Tenantry sets a section of the
//! application's config, and Conveyance finds the section. Then each [`start`] and each
//! [`resume`] returns [`Error::OldTenantry`], before any SQL.
//!
//! An application can call an earlier Tenantry's `run` and never add its provider. The work still
//! runs in the tenant. Conveyance sees no tenancy package, so the tenants share each run, with no
//! error.
//!
//! Each [`start`] and each [`resume`] finds the run's tenant before it sends any SQL. It reads
//! where the work is, and the feed's [`CENTRAL`](Feed::CENTRAL):
//!
//! - Without a tenancy package, work in a tenant has the tenant's runs. All other work has the
//!   runs of no tenant. `CENTRAL` changes nothing.
//! - With a tenancy package, a feed that isn't central has the tenant's runs in a tenant. In
//!   central, it is [`Error::TenantInCentral`].
//! - A central feed has the runs of no tenant in central. In a tenant, it is
//!   [`Error::CentralInTenant`].
//! - Work in no tenant and not in central is [`Error::Outside`]. A task from `tokio::spawn` or
//!   `laravel::task::spawn` starts there, and so does a queued job on a worker. Give the job its
//!   tenant, with the `middleware` of [`resume_job!`] and Tenantry's `in_tenant`.
//! - A scope that a later 1.x of `redhaven-tenant-contract` adds is [`Error::UnknownScope`], with a tenancy
//!   package or without one.
//! - A tenant's ID has 1 to 63 characters. Any other ID is [`Error::InvalidTenant`].
//!
//! The column `tenant_id` of each table holds the tenant's ID, and is empty for a run of no
//! tenant. Each read filters on it, and each write sets it. Conveyance names its three tables to
//! the tenancy package, so the delete of a tenant deletes the tenant's runs, staged records, and
//! quarantine.
//!
//! The migration of [`create_tables!`] goes where the tenants' tables go:
//!
//! - With one database for all tenants, in the application's migrations.
//! - With a database for each tenant, in the tenant migrations, such as the folder
//!   `database/migrations/tenant` of Tenantry's `tenant_migrations!`. Work in central uses the
//!   application's database. So with a central feed, the application's migrations need the tables
//!   too.
//!
//! The rows that a feed writes are the application's. A model's `upsert` runs no hooks, so with
//! one database for all tenants, the write sets the tenant column itself, from
//! [`Batch::tenant`].
//!
//! Things to know:
//!
//! - The rules above hold in a program with a tenancy package. A test is a program of its own,
//!   and has one only when it uses the tenancy package. A test without it passes work that fails
//!   in production, such as work outside a tenant. So test a feed's work in tenants in a test that
//!   uses the tenancy package.
//! - `laravel::db::using_connection` to another database inside a tenant is your own choice.
//!   Conveyance uses that connection, and writes the tenant's ID there too. The tenancy package
//!   deletes a tenant's rows on the application's connection, or with the tenant's database. So the
//!   rows on the other database stay. Before you delete the tenant, call [`forget_tenant`] in the
//!   tenant, on that connection.

#![warn(
    missing_docs,
    unreachable_pub,
    clippy::allow_attributes,
    clippy::dbg_macro,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::let_underscore_must_use,
    clippy::panic,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::todo,
    clippy::unimplemented,
    clippy::unwrap_used
)]

mod csv;
mod error;
mod feed;
mod input;
mod job;
mod parquet;
mod record;
mod rest;
mod route;
mod run;
mod sftp;
mod source;
mod tenant;
mod xlsx;

pub use self::error::{Error, NoTenant, OtherVersion};
pub use self::feed::{Batch, BatchCounts, Feed, Run};
pub use self::input::Input;
pub use self::record::Record;
pub use self::route::{StatusRoute, show_runs, show_status};
pub use self::run::{
    Report, RunsPage, RunsQuery, State, Status, forget_tenant, prune, resume, run, runs, start,
    status,
};
pub use self::source::{
    Csv, Mapped, Parquet, Records, Rest, Sftp, SftpServer, Source, Table, Xlsx,
};
