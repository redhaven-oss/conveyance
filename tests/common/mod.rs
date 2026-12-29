#![allow(
    dead_code,
    unused_imports,
    reason = "each test file uses a part of this module"
)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, DatabaseError, ErrorKind, ServerError, Values, col, values};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Batch, BatchCounts, Csv, Feed, Record, Report, status};
use redhaven_tenant_contract::{Current, Id};
use serde_json::{Value, json};

pub mod deployment;

laravel::db::migrations!(pub fn migrations = "tests/migrations");

/// An application with one database, which has Conveyance's tables and `customers`.
pub fn create() -> Application {
    configure().refresh_database().create()
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_migrations(migrations())
        .with_config(|config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", database());
        })
        .booted(async |_| stop_an_endless_loop())
}

/// How many statements a test may send. The most of a healthy one is about 3,050.
const STATEMENTS: usize = 5000;

/// Fails a test whose loop never ends, instead of hanging it: each round of a loop of the library
/// sends a statement. A count doesn't depend on the speed of the machine, as a timeout would.
fn stop_an_endless_loop() {
    let sent = AtomicUsize::new(0);
    db::manager().before_executing(move |query| {
        assert!(
            sent.fetch_add(1, Ordering::Relaxed) < STATEMENTS,
            "a loop never ends: the test sent {STATEMENTS} statements, and then `{}`",
            query.sql
        );
        Ok(())
    });
}

/// The database of the application. `CONVEYANCE_TEST_DATABASE` holds the URL of a PostgreSQL,
/// MySQL, or MariaDB database. Without it, the connection gets a new, empty SQLite database.
pub fn database() -> ConnectionConfig {
    match std::env::var("CONVEYANCE_TEST_DATABASE") {
        Ok(url) => ConnectionConfig::new(url),
        Err(_) => memory(),
    }
}

/// A new, empty SQLite database in memory. Each connection of a pool would have its own, so the
/// pool has one.
pub fn memory() -> ConnectionConfig {
    let mut connection = ConnectionConfig::new("sqlite::memory:");
    connection.max_connections = 1;
    connection
}

/// Runs `work` in `scope`, as a tenancy package does. Conveyance itself never enters a scope.
pub async fn within<T>(scope: Current, work: impl Future<Output = T>) -> T {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test enters each scope, as a tenancy package does"
    )]
    redhaven_tenant_contract::enter(scope, work).await
}

pub fn tenant(id: &str) -> Current {
    Current::Tenant(Id::from(id))
}

/// The input of a customer: what a record of the customers' CSV fills.
#[laravel::input]
pub struct CustomerInput {
    #[validate(required, max_length(64))]
    pub external_id: String,
    #[validate(required, email)]
    pub email: String,
    #[validate(required, max_length(255))]
    pub name: String,
    #[validate(between(1, 10_000))]
    pub seats: i64,
}

/// The CSV of the customers of a CRM's export, as a feed reads it.
pub const CUSTOMERS: &str = "\
Customer ID,Email,Name,Seats
C-1,ada@example.com,Ada Lovelace,12
C-2,grace@example.com,Grace Hopper,3
C-3,not an email,Edsger Dijkstra,4
C-4,barbara@example.com,Barbara Liskov,many
C-5,ken@example.com,Ken Thompson,0
C-1,ada@analytical.example,Ada Lovelace,14
";

/// The customers of a CSV text, upserted by their external ID.
pub struct ImportCustomers {
    pub text: &'static str,
    pub batch: usize,
}

impl ImportCustomers {
    pub fn of(text: &'static str) -> Self {
        Self { text, batch: 2 }
    }
}

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text)
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("Customer ID"),
            "email": record.text("Email"),
            "name": record.text("Name"),
            "seats": record.number("Seats"),
        })
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        self.batch
    }
}

/// The customers of the platform, of no tenant: a central feed.
pub struct ImportPlans {
    pub text: &'static str,
}

impl Feed for ImportPlans {
    const NAME: &'static str = "plans";
    const CENTRAL: bool = true;
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text)
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(self.text).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }
}

/// Upserts the last customer of each external ID of the batch, with the batch's tenant.
pub async fn write_customers(rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
    let tenant = batch.tenant().unwrap_or_default();
    let mut last = BTreeMap::new();
    for row in rows {
        last.insert(row.external_id.clone(), row);
    }
    let rows: Vec<Values> = last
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
    db::table("customers")
        .upsert(
            rows,
            ["tenant_id", "external_id"],
            ["email", "name", "seats"],
        )
        .await?;
    Ok(())
}

/// The tenant, the external ID, the email, and the seats of each customer, in the order of the
/// tenants and the IDs.
pub async fn customers() -> laravel::Result<Vec<(String, String, String, i64)>> {
    db::table("customers")
        .select(["tenant_id", "external_id", "email", "seats"])
        .order_by("tenant_id")
        .order_by("external_id")
        .get()
        .await
}

/// A row of `customers`.
pub fn customer(tenant: &str, id: &str, email: &str, seats: i64) -> (String, String, String, i64) {
    (tenant.to_owned(), id.to_owned(), email.to_owned(), seats)
}

/// The tenant, the status, and the counts of each run: fetched, applied, written, and rejected.
pub async fn runs() -> laravel::Result<Vec<(String, String, i64, i64, i64, i64)>> {
    db::table("conveyance_runs")
        .select([
            "tenant_id",
            "status",
            "fetched",
            "applied",
            "written",
            "rejected",
        ])
        .order_by("tenant_id")
        .order_by("id")
        .get()
        .await
}

/// The tenant and the number of each record in the quarantine, with the fields of its errors.
pub async fn quarantine() -> laravel::Result<Vec<(String, i64, Vec<String>)>> {
    let rows: Vec<(String, i64, Value)> = db::table("conveyance_quarantine")
        .select(["tenant_id", "number", "errors"])
        .order_by("tenant_id")
        .order_by("number")
        .get()
        .await?;
    Ok(rows
        .into_iter()
        .map(|(tenant, number, errors)| {
            let fields = errors.as_object().unwrap().keys().cloned().collect();
            (tenant, number, fields)
        })
        .collect())
}

/// The tenant and the number of each staged record.
pub async fn staged() -> laravel::Result<Vec<(String, i64)>> {
    db::table("conveyance_staging")
        .select(["tenant_id", "number"])
        .order_by("tenant_id")
        .order_by("number")
        .get()
        .await
}

/// The SQL of each statement that tries to reach the database from now on, and each transaction
/// or savepoint that tries to start. The hooks run before the database, so a statement that fails
/// is here too.
pub fn attempts() -> Arc<Mutex<Vec<String>>> {
    let attempts = Arc::new(Mutex::new(Vec::new()));
    db::manager().before_executing({
        let attempts = Arc::clone(&attempts);
        move |query| {
            attempts.lock().unwrap().push(query.sql.clone());
            Ok(())
        }
    });
    db::manager().before_starting_transaction({
        let attempts = Arc::clone(&attempts);
        move |connection, level| {
            let transaction = format!("a transaction of `{connection}` at level {level}");
            attempts.lock().unwrap().push(transaction);
            Ok(())
        }
    });
    attempts
}

/// The error of a statement that an outage stopped.
#[derive(Debug, thiserror::Error)]
#[error("the test stopped this statement")]
pub struct Outage;

/// Stops the statement `at` from now on, counted from 0, and each later one while `rest` is true,
/// before they reach the database, as an outage does. The outage lasts until its `end`.
pub fn outage(at: usize, rest: bool) -> Outages {
    let outages = Outages {
        seen: Arc::new(Mutex::new(0)),
        over: Arc::new(AtomicBool::new(false)),
    };
    db::manager().before_executing({
        let seen = Arc::clone(&outages.seen);
        let over = Arc::clone(&outages.over);
        move |_| {
            if over.load(Ordering::Relaxed) {
                return Ok(());
            }
            let mut seen = seen.lock().unwrap();
            let this = *seen;
            *seen += 1;
            if this == at || (rest && this > at) {
                return Err(Outage.into());
            }
            Ok(())
        }
    });
    outages
}

/// An outage of [`outage`].
pub struct Outages {
    seen: Arc<Mutex<usize>>,
    over: Arc<AtomicBool>,
}

impl Outages {
    /// How many statements the outage saw.
    pub fn seen(&self) -> usize {
        *self.seen.lock().unwrap()
    }

    /// Ends the outage: each later statement reaches the database.
    pub fn end(&self) {
        self.over.store(true, Ordering::Relaxed);
    }
}

/// The error of a statement whose transaction the database cancelled for `kind`, with the error
/// number `errno` of MySQL and MariaDB. The error is a real one of the database, changed.
pub async fn cancelled(kind: ErrorKind, errno: Option<u16>) -> laravel::Error {
    let error = db::table("no_such_table")
        .count()
        .await
        .expect_err("the database has no such table");
    let error: &DatabaseError = error.downcast_ref().expect("an error of the database");
    let mut error: ServerError = error.as_server_error().expect("of its server").clone();
    error.kind = kind;
    error.mysql_errno = errno;
    DatabaseError::Database(error).into()
}

/// The customers of `CUSTOMERS`, whose write of each batch and whose `finish` the database cancels
/// `times` times, after they did their work.
pub struct Cancels {
    pub times: usize,
    pub kind: ErrorKind,
    pub errno: Option<u16>,
    /// The number of the first record, and the external IDs, of each write, and 0 for `finish`.
    pub calls: Mutex<Vec<(u64, Vec<String>)>>,
    /// The number of the first record of each batch that `after_batch` got.
    pub after: Mutex<Vec<u64>>,
}

impl Cancels {
    pub fn of(times: usize, kind: ErrorKind, errno: Option<u16>) -> Self {
        Self {
            times,
            kind,
            errno,
            calls: Mutex::default(),
            after: Mutex::default(),
        }
    }

    async fn call(&self, first: u64, ids: Vec<String>) -> laravel::Result<()> {
        let before = {
            let mut calls = self.calls.lock().unwrap();
            calls.push((first, ids));
            calls.iter().filter(|call| call.0 == first).count() - 1
        };
        if before < self.times {
            return Err(cancelled(self.kind, self.errno).await);
        }
        Ok(())
    }
}

impl Feed for Cancels {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let ids = rows.iter().map(|row| row.external_id.clone()).collect();
        write_customers(rows, batch).await?;
        self.call(batch.first(), ids).await
    }

    fn after_batch(
        &self,
        batch: &Batch,
        _: &BatchCounts,
    ) -> impl Future<Output = laravel::Result<()>> {
        self.after.lock().unwrap().push(batch.first());
        std::future::ready(Ok(()))
    }

    async fn finish(&self, _: &redhaven_conveyance::Run) -> laravel::Result<()> {
        self.call(0, Vec::new()).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

/// What a [`Watched`] heard of its run. Counts are read, written, and rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
    /// A call of `after_batch`: the number of the batch's first record, the batch's counts, and
    /// the run's.
    Batch(u64, (u64, u64, u64), (u64, u64, u64)),
    /// A call of `finish`.
    Finish,
}

/// The customers of a CSV text, whose feed keeps each call of `after_batch` and `finish`.
pub struct Watched {
    pub text: &'static str,
    pub batch: usize,
    pub heard: Arc<Mutex<Vec<Heard>>>,
    /// The number of the first record of the batch whose write fails, and 0 for `finish`.
    pub stops_at: Option<u64>,
    /// Whether `after_batch` fails, with an error that quotes the tenant's data.
    pub fails: bool,
}

/// The error of a [`Watched`] whose `after_batch` fails.
pub const QUOTES: &str = "no websocket for ada@example.com";

impl Watched {
    pub fn of(text: &'static str) -> Self {
        Self {
            text,
            batch: 2,
            heard: Arc::default(),
            stops_at: None,
            fails: false,
        }
    }

    pub fn heard(&self) -> Vec<Heard> {
        self.heard.lock().unwrap().clone()
    }
}

impl Feed for Watched {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text)
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(self.text).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await?;
        if self.stops_at == Some(batch.first()) {
            return Err(Outage.into());
        }
        Ok(())
    }

    async fn after_batch(&self, batch: &Batch, counts: &BatchCounts) -> laravel::Result<()> {
        let run = counts.run();
        let tenant = match redhaven_tenant_contract::current() {
            Current::Tenant(id) => Some(id.as_str().to_owned()),
            _ => None,
        };
        assert_eq!(batch.tenant(), tenant.as_deref(), "it runs in the tenant");
        assert_eq!((run.tenant(), run.id()), (batch.tenant(), batch.run()));
        assert!(!db::in_transaction()?, "the batch's transaction is over");
        let status = status::<Self>(batch.run()).await?.expect("the run");
        assert!(status.report.written >= run.written(), "it is committed");
        assert!(status.report.rejected >= run.rejected(), "it is committed");
        self.heard.lock().unwrap().push(Heard::Batch(
            batch.first(),
            (counts.records(), counts.written(), counts.rejected()),
            (run.read(), run.written(), run.rejected()),
        ));
        if self.fails {
            return Err(laravel::Error::msg(QUOTES));
        }
        Ok(())
    }

    fn finish(&self, _: &redhaven_conveyance::Run) -> impl Future<Output = laravel::Result<()>> {
        self.heard.lock().unwrap().push(Heard::Finish);
        std::future::ready(if self.stops_at == Some(0) {
            Err(Outage.into())
        } else {
            Ok(())
        })
    }

    fn batch_size(&self) -> usize {
        self.batch
    }
}

/// What a [`Watched`] of [`CUSTOMERS`] hears of a run that nothing stops. The records of the second
/// batch are all rejected.
pub fn heard_of_customers() -> Vec<Heard> {
    vec![
        Heard::Batch(1, (2, 2, 0), (2, 2, 0)),
        Heard::Batch(3, (2, 0, 2), (4, 2, 2)),
        Heard::Batch(5, (2, 1, 1), (6, 3, 3)),
        Heard::Finish,
    ]
}

/// The Conveyance error in `error`.
pub fn conveyance(error: &laravel::Error) -> &redhaven_conveyance::Error {
    error
        .downcast_ref::<redhaven_conveyance::Error>()
        .unwrap_or_else(|| panic!("a Conveyance error, not: {error}"))
}

/// The customers that an import of `CUSTOMERS` writes in the tenant.
pub fn expected_customers(tenant: &str) -> Vec<(String, String, String, i64)> {
    vec![
        customer(tenant, "C-1", "ada@analytical.example", 14),
        customer(tenant, "C-2", "grace@example.com", 3),
    ]
}

/// The records of `CUSTOMERS` that an import quarantines in the tenant, with their fields.
pub fn expected_quarantine(tenant: &str) -> Vec<(String, i64, Vec<String>)> {
    let fields = |field: &str| vec![field.to_owned()];
    vec![
        (tenant.to_owned(), 3, fields("email")),
        (tenant.to_owned(), 4, fields("record")),
        (tenant.to_owned(), 5, fields("seats")),
    ]
}

/// The records that a run read, wrote, and rejected.
pub fn counts(report: &Report) -> (u64, u64, u64) {
    (report.read, report.written, report.rejected)
}

/// A workbook with a sheet of notes, then a sheet of the customers of a CSV text. A value that is
/// a number is a number of the sheet.
pub fn workbook(text: &str) -> Vec<u8> {
    let mut workbook = rust_xlsxwriter::Workbook::new();
    let notes = workbook.add_worksheet().set_name("Notes").unwrap();
    notes.write(0, 0, "Exported from the CRM").unwrap();
    let sheet = workbook.add_worksheet().set_name("Customers").unwrap();
    for (row, line) in (0..).zip(text.lines()) {
        for (column, value) in (0..).zip(line.split(',')) {
            match value.parse::<i64>() {
                Ok(number) => sheet.write(row, column, number).unwrap(),
                Err(_) => sheet.write(row, column, value).unwrap(),
            };
        }
    }
    workbook.save_to_buffer().unwrap()
}

/// A Parquet file of the customers of a CSV text, a column of text for each column of the CSV,
/// in row groups of two rows.
pub fn parquet(text: &str) -> Vec<u8> {
    parquet_in_groups(text, 2)
}

/// A Parquet file of the CSV text's rows, as strings, in row groups of `rows` rows.
pub fn parquet_in_groups(text: &str, rows: usize) -> Vec<u8> {
    let group = rows;
    let mut lines = text.lines().map(|line| line.split(',').collect::<Vec<_>>());
    let headers = lines.next().unwrap();
    let rows: Vec<_> = lines.collect();
    let columns = headers.iter().enumerate().map(|(column, name)| {
        let values: Vec<&str> = rows.iter().map(|row| row[column]).collect();
        let values: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::StringArray::from(values));
        (*name, values)
    });
    let batch = arrow_array::RecordBatch::try_from_iter(columns).unwrap();
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(group))
        .build();
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    bytes
}

/// The customers and the quarantine of the tenant.
pub async fn rows_of(
    tenant_id: &str,
) -> laravel::Result<(
    Vec<(String, String, String, i64)>,
    Vec<(String, i64, Vec<String>)>,
)> {
    let rows = customers()
        .await?
        .into_iter()
        .filter(|row| row.0 == tenant_id)
        .collect();
    let rejected = quarantine()
        .await?
        .into_iter()
        .filter(|row| row.0 == tenant_id)
        .collect();
    Ok((rows, rejected))
}
