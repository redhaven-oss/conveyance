//! The run oracle: random imports in four tenants and in central, each from a CSV text or from a
//! table, with a random batch size, and a random outage of the database that stops the runs at
//! any statement, the reads of a table too. The oracle
//! resumes each run until it is done. Then it checks each row against what the case says:
//!
//! - Each record that its input accepts is written once, and no record is lost.
//! - Each record that its input or its batch check rejects is in the quarantine, and no other.
//! - A scope's customers are those it had, then its accepted records, the last of an ID winning.
//! - No row crosses tenants: each row of a run has the run's tenant, and the other scopes keep
//!   their rows.
//!
//! The binary has a tenancy package of its own, so Conveyance refuses work in the wrong place.
//!
//! Each run has the same seed and the same steps. For another run, set `CONVEYANCE_ORACLE_SEED`,
//! and `CONVEYANCE_ORACLE_STEPS` for the cases:
//!
//! ```sh
//! CONVEYANCE_ORACLE_SEED=7 CONVEYANCE_ORACLE_STEPS=1000 cargo test --test oracle
//! ```
//!
//! A failure prints both, and the smallest case that still fails.

mod case;
mod rng;

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Instant;

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Values, col, values};
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use laravel::validation::InvalidInput;
use redhaven_conveyance::{Batch, Csv, Feed, Record, Records, Source, Table, resume, start};
use redhaven_tenant_contract::{Current, Id, Tenancy};
use serde_json::{Value, json};

use self::case::{Case, Customer, Import, UNKNOWN};
use self::rng::{Choices, Run, simpler};

redhaven_tenant_contract::tenancy!(Tenancy::new("conveyance-oracle"));

laravel::db::migrations!(fn migrations = "tests/oracle/migrations");

fn app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_migrations(migrations())
        .with_config(|config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", database());
        })
        .refresh_database()
        .create()
}

/// The database, as `common::database` gives it to the other tests: the URL of
/// `CONVEYANCE_TEST_DATABASE`, or a new SQLite database in memory.
fn database() -> ConnectionConfig {
    if let Ok(url) = std::env::var("CONVEYANCE_TEST_DATABASE") {
        return ConnectionConfig::new(url);
    }
    let mut connection = ConnectionConfig::new("sqlite::memory:");
    connection.max_connections = 1;
    connection
}

#[laravel::input]
struct CustomerInput {
    #[validate(required)]
    row: i64,
    #[validate(required, max_length(64))]
    external_id: String,
    #[validate(required, email)]
    email: String,
    #[validate(required, max_length(255))]
    name: String,
    #[validate(between(1, 10_000))]
    seats: i64,
}

/// The columns of the table of an import, after its key `row`, as `Line::values` holds them.
const COLUMNS: [&str; 4] = ["customer_id", "email", "name", "seats"];

/// The input of a record of a CSV text, or of a table, whose fields have the names of `COLUMNS`.
fn input(record: &Record) -> Value {
    let named = |csv: &str, table: &str| {
        if record.get("row").is_some() {
            table.to_owned()
        } else {
            csv.to_owned()
        }
    };
    json!({
        "row": record.number(&named("Row", "row")),
        "external_id": record.text(&named("Customer ID", "customer_id")),
        "email": record.text(&named("Email", "email")),
        "name": record.text(&named("Name", "name")),
        "seats": record.number(&named("Seats", "seats")),
    })
}

/// The source of an import: its CSV text, or its table.
#[derive(Clone)]
enum Lines {
    Csv(Csv),
    Table(Table),
}

impl Lines {
    fn of(import: &Import) -> Self {
        if import.table {
            Self::Table(Table::on("app", table_of(import.index)).by("row"))
        } else {
            Self::Csv(Csv::text(import.text()))
        }
    }
}

impl Source for Lines {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        match self {
            Self::Csv(csv) => csv.read(cursor, limit).await,
            Self::Table(table) => table.read(cursor, limit).await,
        }
    }
}

fn table_of(index: usize) -> String {
    format!("oracle_lines_{index}")
}

/// Upserts the last customer of each ID of the batch, and notes each row that it got in
/// `oracle_writes`, in the run's transaction.
async fn write(rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
    let tenant = batch.tenant().unwrap_or_default();
    let writes: Vec<Values> = rows
        .iter()
        .map(|row| values! { tenant_id: tenant, run_id: batch.run(), row: row.row })
        .collect();
    let mut last = BTreeMap::new();
    for row in rows {
        last.insert(row.external_id.clone(), row);
    }
    let customers: Vec<Values> = last
        .into_values()
        .map(|row| {
            values! {
                tenant_id: tenant,
                external_id: row.external_id,
                email: row.email,
                name: row.name,
                seats: row.seats,
            }
        })
        .collect();
    db::table("oracle_customers")
        .upsert(
            customers,
            ["tenant_id", "external_id"],
            ["email", "name", "seats"],
        )
        .await?;
    db::table("oracle_writes").insert(writes).await?;
    Ok(())
}

/// The batch check of each import: it knows no account `C-4`.
///
/// It reads the database once, as a lookup of related models would, so an outage can stop it.
/// It finds no write of a row of its batch: the check runs before the batch's write, and a batch
/// whose transaction failed wrote nothing.
async fn check_batch(
    rows: Vec<CustomerInput>,
    batch: &Batch,
) -> laravel::Result<Vec<Result<CustomerInput, InvalidInput>>> {
    let first = i64::try_from(batch.first()).expect("a small number");
    let written = db::table("oracle_writes")
        .filter(col("run_id").eq(batch.run()) & col("row").ge(first))
        .count()
        .await?;
    assert_eq!(written, 0, "a write got a row of the batch from {first}");
    Ok(rows
        .into_iter()
        .map(|row| {
            if row.external_id == UNKNOWN {
                Err(InvalidInput::new().with("external_id", "no account has this ID"))
            } else {
                Ok(row)
            }
        })
        .collect())
}

/// The import of a tenant.
struct TenantImport<'a>(&'a Import);

/// The import of central.
struct CentralImport<'a>(&'a Import);

impl Feed for TenantImport<'static> {
    const NAME: &'static str = "oracle_customers";
    type Source = Lines;
    type Input = CustomerInput;

    fn source(&self) -> Lines {
        Lines::of(self.0)
    }

    fn input(&self, record: &Record) -> Value {
        input(record)
    }

    async fn check_batch(
        &self,
        rows: Vec<CustomerInput>,
        batch: &Batch,
    ) -> laravel::Result<Vec<Result<CustomerInput, InvalidInput>>> {
        check_batch(rows, batch).await
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        self.0.batch
    }
}

impl Feed for CentralImport<'static> {
    const NAME: &'static str = "oracle_partners";
    const CENTRAL: bool = true;
    type Source = Lines;
    type Input = CustomerInput;

    fn source(&self) -> Lines {
        Lines::of(self.0)
    }

    fn input(&self, record: &Record) -> Value {
        input(record)
    }

    async fn check_batch(
        &self,
        rows: Vec<CustomerInput>,
        batch: &Batch,
    ) -> laravel::Result<Vec<Result<CustomerInput, InvalidInput>>> {
        check_batch(rows, batch).await
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        self.0.batch
    }
}

/// The error of a statement that the outage stopped.
#[derive(Debug, thiserror::Error)]
#[error("the oracle's outage stopped this statement")]
struct Stopped;

/// How many statements a case may send, so that a loop that never ends fails and doesn't hang.
/// The most of 2,000 random cases is 137.
const STATEMENTS: usize = 1000;

/// The outage of the case that runs: the statements that it stops, and how many it saw.
#[derive(Default)]
struct Window {
    stops: Option<case::Outage>,
    seen: usize,
    stopped: usize,
}

static OUTAGE: Mutex<Window> = Mutex::new(Window {
    stops: None,
    seen: 0,
    stopped: 0,
});

fn listen_for_the_outage() {
    db::manager().before_executing(|query| {
        let mut window = OUTAGE.lock().unwrap();
        let this = window.seen;
        window.seen += 1;
        assert!(
            this < STATEMENTS,
            "a loop of the library doesn't end: a case sent {STATEMENTS} statements, and then `{}`",
            query.sql
        );
        let Some(stops) = window.stops else {
            return Ok(());
        };
        if (stops.at..stops.at + stops.length).contains(&this) {
            window.stopped += 1;
            return Err(Stopped.into());
        }
        Ok(())
    });
}

fn outage(stops: Option<case::Outage>) -> usize {
    let mut window = OUTAGE.lock().unwrap();
    let stopped = window.stopped;
    *window = Window {
        stops,
        seen: 0,
        stopped: 0,
    };
    stopped
}

fn scope(of: &str) -> Current {
    if of.is_empty() {
        Current::Central
    } else {
        Current::Tenant(Id::from(of))
    }
}

async fn within<T>(of: &str, work: impl Future<Output = T>) -> T {
    #[expect(
        clippy::disallowed_methods,
        reason = "the oracle enters each scope, as a tenancy package does"
    )]
    redhaven_tenant_contract::enter(scope(of), work).await
}

/// An import as the feed of its scope.
async fn start_import(import: &'static Import) -> laravel::Result<Uuid> {
    if import.scope.is_empty() {
        within(import.scope, start(&CentralImport(import))).await
    } else {
        within(import.scope, start(&TenantImport(import))).await
    }
}

async fn resume_import(import: &'static Import, run: Uuid) -> laravel::Result<()> {
    if import.scope.is_empty() {
        within(import.scope, resume(&CentralImport(import), run)).await?;
    } else {
        within(import.scope, resume(&TenantImport(import), run)).await?;
    }
    Ok(())
}

const TABLES: [&str; 8] = [
    "conveyance_runs",
    "conveyance_staging",
    "conveyance_quarantine",
    "oracle_customers",
    "oracle_writes",
    "oracle_lines_0",
    "oracle_lines_1",
    "oracle_lines_2",
];

/// What one case did, for the tally.
#[derive(Default)]
struct Did {
    records: usize,
    rejected: usize,
    resumes: usize,
    stopped: usize,
}

/// Runs `case` on empty tables, then checks the rows.
async fn execute(case: &'static Case) -> Result<Did, String> {
    let failed = |what: &str, error: laravel::Error| format!("{what} failed: {error}");
    for table in TABLES {
        db::table(table)
            .delete()
            .await
            .map_err(|error| failed("a reset", error))?;
    }
    for (of, customer) in &case.before {
        db::table("oracle_customers")
            .insert(values! {
                tenant_id: *of,
                external_id: customer.external_id.as_str(),
                email: customer.email.as_str(),
                name: customer.name.as_str(),
                seats: customer.seats,
            })
            .await
            .map_err(|error| failed("an insert of the customers before", error))?;
    }
    for import in case.imports.iter().filter(|import| import.table) {
        for line in import.lines.iter().rev() {
            let mut row = values! { row: line.row };
            for (column, value) in COLUMNS.iter().zip(&line.values) {
                row = row.set(*column, value.as_str());
            }
            db::table(table_of(import.index))
                .insert(row)
                .await
                .map_err(|error| failed("an insert of the lines of a table", error))?;
        }
    }
    let mut runs = Vec::new();
    for import in &case.imports {
        let run = start_import(import)
            .await
            .map_err(|error| failed("a start", error))?;
        runs.push(run);
    }

    outage(case.outage);
    let mut done = vec![false; runs.len()];
    let mut did = Did::default();
    for _round in 0..12 {
        let mut busy: Vec<&str> = Vec::new();
        for (index, import) in case.imports.iter().enumerate() {
            if done[index] || busy.contains(&import.scope) {
                continue;
            }
            busy.push(import.scope);
            did.resumes += 1;
            match resume_import(import, runs[index]).await {
                Ok(()) => done[index] = true,
                Err(error) if error.is::<Stopped>() => {}
                Err(error) => {
                    outage(None);
                    return Err(failed("a resume", error));
                }
            }
        }
        if done.iter().all(|done| *done) {
            break;
        }
    }
    did.stopped = outage(None);
    if let Some(index) = done.iter().position(|done| !done) {
        return Err(format!("the run of import {index} never ended"));
    }

    check(case, &runs)
        .await
        .map_err(|error| failed("a read of the rows", error))??;
    for import in &case.imports {
        did.records += import.lines.len();
        did.rejected += import.rejected().len();
    }
    Ok(did)
}

/// The rows of `table` for the run `run`, with their tenant, by `number`.
async fn numbers(table: &str, run: Uuid) -> laravel::Result<Vec<(String, i64)>> {
    db::table(table)
        .select(["tenant_id", "number"])
        .filter(col("run_id").eq(run))
        .order_by("number")
        .get()
        .await
}

/// What breaks in the rows of `run`, the run of the import `index`.
async fn check_import(index: usize, import: &Import, run: Uuid) -> laravel::Result<Vec<String>> {
    type Row = (String, String, String, i64, i64, i64, i64);
    let mut broken = Vec::new();
    let of = |rows: &[i64]| -> Vec<(String, i64)> {
        rows.iter()
            .map(|row| (import.scope.to_owned(), *row))
            .collect()
    };
    let all: Vec<i64> = import.lines.iter().map(|line| line.row).collect();

    let staged = numbers("conveyance_staging", run).await?;
    if staged != of(&all) {
        broken.push(format!(
            "import {index} staged {staged:?}, not each record once"
        ));
    }
    let quarantined = numbers("conveyance_quarantine", run).await?;
    if quarantined != of(&import.rejected()) {
        broken.push(format!(
            "import {index} quarantined {quarantined:?}, not {:?}",
            of(&import.rejected())
        ));
    }
    let writes: Vec<(String, i64)> = db::table("oracle_writes")
        .select(["tenant_id", "row"])
        .filter(col("run_id").eq(run))
        .order_by("row")
        .get()
        .await?;
    if writes != of(&import.accepted()) {
        broken.push(format!(
            "import {index} wrote {writes:?}, not each accepted record once: {:?}",
            of(&import.accepted())
        ));
    }
    let row: Option<Row> = db::table("conveyance_runs")
        .select([
            "tenant_id",
            "feed",
            "status",
            "fetched",
            "applied",
            "written",
            "rejected",
        ])
        .filter(col("id").eq(run))
        .first()
        .await?;
    let length = |rows: usize| i64::try_from(rows).expect("a small count");
    let feed = if import.scope.is_empty() {
        "oracle_partners"
    } else {
        "oracle_customers"
    };
    let expected = (
        import.scope.to_owned(),
        feed.to_owned(),
        "done".to_owned(),
        length(all.len()),
        length(all.len()),
        length(import.accepted().len()),
        length(import.rejected().len()),
    );
    if row.as_ref() != Some(&expected) {
        broken.push(format!(
            "the run of import {index} is {row:?}, not {expected:?}"
        ));
    }
    Ok(broken)
}

async fn check(case: &Case, runs: &[Uuid]) -> laravel::Result<Result<(), String>> {
    let mut broken = Vec::new();
    for (index, (import, run)) in case.imports.iter().zip(runs).enumerate() {
        broken.extend(check_import(index, import, *run).await?);
    }
    let customers: Vec<(String, String, String, String, i64)> = db::table("oracle_customers")
        .select(["tenant_id", "external_id", "email", "name", "seats"])
        .order_by("tenant_id")
        .order_by("external_id")
        .get()
        .await?;
    let customers: Vec<(String, Customer)> = customers
        .into_iter()
        .map(|(of, external_id, email, name, seats)| {
            let customer = Customer {
                external_id,
                email,
                name,
                seats,
            };
            (of, customer)
        })
        .collect();
    if customers != case.expected() {
        broken.push(format!(
            "the customers are\n    {customers:?}\nnot\n    {:?}",
            case.expected()
        ));
    }
    let runs_of_no_case: Vec<(String,)> = db::table("conveyance_runs")
        .select(["tenant_id"])
        .filter(col("status").ne("done"))
        .get()
        .await?;
    if !runs_of_no_case.is_empty() {
        broken.push(format!("runs that aren't done: {runs_of_no_case:?}"));
    }

    Ok(if broken.is_empty() {
        Ok(())
    } else {
        Err(broken.join("\n"))
    })
}

/// A case that failed, as small as the shrink made it.
struct Found {
    step: usize,
    case: &'static Case,
    failure: String,
}

/// Replays smaller choices while the case still fails, and returns the smallest.
async fn shrink(found: Found, made: Vec<usize>) -> Found {
    let mut best = (made, found);
    let mut tries = 0;
    'smaller: while tries < 200 {
        for candidate in simpler(&best.0) {
            tries += 1;
            let mut choices = Choices::replay(candidate);
            let case: &'static Case = Box::leak(Box::new(Case::generate(&mut choices)));
            if let Err(failure) = execute(case).await {
                let found = Found {
                    step: best.1.step,
                    case,
                    failure,
                };
                best = (choices.made().to_vec(), found);
                continue 'smaller;
            }
        }
        break;
    }
    best.1
}

#[laravel::test(app = app)]
async fn each_record_of_random_imports_is_applied_once_in_its_own_tenant() {
    let run = Run::from_env();
    listen_for_the_outage();
    let driver = db::default_connection().unwrap().driver();
    let started = Instant::now();
    let mut tally = Did::default();
    let mut found = None;
    for step in 0..run.steps {
        let mut choices = run.step("random_imports", step);
        let case: &'static Case = Box::leak(Box::new(Case::generate(&mut choices)));
        match execute(case).await {
            Ok(did) => {
                tally.records += did.records;
                tally.rejected += did.rejected;
                tally.resumes += did.resumes;
                tally.stopped += did.stopped;
            }
            Err(failure) => {
                let first = Found {
                    step,
                    case,
                    failure,
                };
                found = Some(shrink(first, choices.made().to_vec()).await);
                break;
            }
        }
    }
    println!(
        "random imports on {driver:?}, {run}: {} records, {} rejected, {} resumes, {} statements \
         stopped, in {:.1?}",
        tally.records,
        tally.rejected,
        tally.resumes,
        tally.stopped,
        started.elapsed()
    );

    if let Some(found) = found {
        panic!(
            "{run}: the case of step {} failed on {driver:?}:\n{}\n\nThe smallest case that \
             fails:\n{}",
            found.step, found.failure, found.case
        );
    }
}
