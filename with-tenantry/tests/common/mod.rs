#![allow(dead_code, reason = "each test file uses a part of this module")]

use std::collections::{BTreeMap, BTreeSet};

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Connection, Driver, Values, values};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Batch, Csv, Feed, Record};
use redhaven_tenant_contract::TenantTable;
use redhaven_tenantry::TenantId;
use serde_json::{Value, json};

laravel::db::migrations!(pub fn app_migrations = "tests/migrations/app");
redhaven_tenantry::tenant_migrations!(pub fn tenant_migrations = "tests/migrations/tenant");

redhaven_tenant_contract::tenant_table!(TenantTable::new("customers", "tenant_id"));

/// The input of a customer: what a record of the customers' CSV fills.
#[laravel::input]
pub struct CustomerInput {
    #[validate(required, max_length(64))]
    pub external_id: String,
    #[validate(required, email)]
    pub email: String,
    #[validate(between(1, 10_000))]
    pub seats: i64,
}

/// A CRM's export of customers. The second record has no valid email.
pub const CUSTOMERS: &str = "\
Customer ID,Email,Seats
C-1,ada@example.com,12
C-2,not an email,3
C-3,grace@example.com,4
";

/// The customers of a CSV text, upserted by their external ID, in the work's tenant. A job holds
/// it, so it derives `Serialize` and `Deserialize`.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct ImportCustomers;

/// The customers of the platform: a central feed.
pub struct ImportPartners;

fn input(record: &Record) -> Value {
    json!({
        "external_id": record.text("Customer ID"),
        "email": record.text("Email"),
        "seats": record.number("Seats"),
    })
}

/// Upserts the last customer of each external ID of the batch, with the batch's tenant.
async fn write(rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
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
                seats: row.seats,
            }
        })
        .collect();
    db::table("customers")
        .upsert(rows, ["tenant_id", "external_id"], ["email", "seats"])
        .await?;
    Ok(())
}

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> Value {
        input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write(rows, batch).await
    }
}

impl Feed for ImportPartners {
    const NAME: &'static str = "partners";
    const CENTRAL: bool = true;
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> Value {
        input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write(rows, batch).await
    }
}

/// The tenant and the external ID of each customer on the default connection.
pub async fn customers() -> laravel::Result<Vec<(String, String)>> {
    db::table("customers")
        .select(["tenant_id", "external_id"])
        .order_by("tenant_id")
        .order_by("external_id")
        .get()
        .await
}

/// The tenant of each row of `table` on the default connection, in order.
pub async fn tenants_of(table: &str) -> laravel::Result<Vec<String>> {
    let rows: Vec<(String,)> = db::table(table)
        .select(["tenant_id"])
        .order_by("tenant_id")
        .get()
        .await?;
    Ok(rows.into_iter().map(|(tenant,)| tenant).collect())
}

/// The Conveyance error in `error`.
pub fn conveyance(error: &laravel::Error) -> &redhaven_conveyance::Error {
    error
        .downcast_ref::<redhaven_conveyance::Error>()
        .unwrap_or_else(|| panic!("a Conveyance error, not: {error}"))
}

pub fn tenant_id(text: &str) -> TenantId {
    text.parse().unwrap()
}

/// The two ways that Tenantry keeps a tenant's data.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Mode {
    /// The tenants share the application's database.
    OneDatabase,
    /// Each tenant has a database of its own.
    DatabaseForEachTenant,
}

pub const MODES: [Mode; 2] = [Mode::OneDatabase, Mode::DatabaseForEachTenant];

/// The databases of one test in one mode: on the server of `CONVEYANCE_TEST_DATABASE`, or SQLite
/// files. Each test has its own, so the tests run at the same time. The application is in the
/// `production` environment: it commits, and a delete drops the tenant's database.
pub struct Deployment {
    name: String,
    pub mode: Mode,
    pub server: Option<String>,
}

impl Deployment {
    pub fn new(name: &str, mode: Mode) -> Self {
        let suffix = match mode {
            Mode::OneDatabase => "one",
            Mode::DatabaseForEachTenant => "each",
        };
        let server = std::env::var("CONVEYANCE_TEST_DATABASE").ok();

        Self {
            name: format!("{name}_{suffix}"),
            mode,
            server,
        }
    }

    /// The application's database.
    pub fn central(&self) -> String {
        format!("conveyance_wt_{}", self.name)
    }

    /// A tenant's database is this prefix, then the tenant's ID.
    pub fn prefix(&self) -> String {
        format!("{}_", self.central())
    }

    pub fn directory(&self) -> String {
        format!(
            "{}/with_tenantry/{}",
            env!("CARGO_TARGET_TMPDIR"),
            self.name
        )
    }

    /// The URL of the database `database`.
    pub fn url(&self, database: &str) -> String {
        let Some(url) = &self.server else {
            let directory = self.directory();
            return format!("sqlite://{directory}/{database}.sqlite?mode=rwc&busy_timeout=60000");
        };

        format!("{}{database}", &url[..=url.rfind('/').unwrap()])
    }

    /// The application, with Tenantry in the deployment's mode, as `configure` gives it.
    pub fn app(
        &self,
        configure: impl FnOnce(ApplicationBuilder) -> ApplicationBuilder,
    ) -> Application {
        let provider = redhaven_tenantry::TenantryServiceProvider::new()
            .identify(redhaven_tenantry::by::domain());
        let provider = match self.mode {
            Mode::OneDatabase => provider,
            Mode::DatabaseForEachTenant => provider.tenant_database(tenant_migrations()),
        };
        let central = self.url(&self.central());
        let builder = Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_env("APP_ENV", "production")
            .with_env("CENTRAL_DOMAINS", "app.test")
            .with_env("TENANT_DATABASE_PREFIX", self.prefix())
            .with_migrations(app_migrations())
            .with_config(move |config, _| {
                config.database.default = "app".into();
                config
                    .database
                    .add_connection("app", ConnectionConfig::new(central.clone()));
            })
            .with_providers(|providers| {
                providers.add(provider);
            });

        let unopened =
            "Tenantry's boot in `production` refuses writes when it can't open the database";
        std::fs::create_dir_all(self.directory()).expect(unopened);
        configure(builder).create()
    }

    /// Runs `test` in `app`, on new databases, after the application's migrations. Tenantry's boot
    /// in `production` reads the database before the reset, so the reset closes the pools that the
    /// boot opened, and the work after it opens new ones on the new databases.
    pub async fn run(&self, app: Application, test: impl AsyncFnOnce() -> laravel::Result<()>) {
        app.clone()
            .scope(async || {
                self.reset().await.unwrap();
                db::manager().disconnect("app");
                app.command("migrate --force").await.assert_successful();
                test().await.unwrap();
            })
            .await;
    }

    /// Removes the databases that an earlier run of the test left.
    async fn reset(&self) -> laravel::Result<()> {
        let Some(server) = self.server() else {
            let _ = std::fs::remove_dir_all(self.directory());
            std::fs::create_dir_all(self.directory())?;
            return Ok(());
        };
        let left = self.databases(&server).await?;
        for database in left.iter().chain([&self.central()]) {
            let force = match server.driver() {
                Driver::Postgres => " WITH (FORCE)",
                _ => "",
            };
            let drop = format!("DROP DATABASE IF EXISTS {database}{force}");
            server.query(trusted(drop)).statement().await?;
        }
        let create = format!("CREATE DATABASE {}", self.central());
        server.query(trusted(create)).statement().await?;
        server.close().await;

        Ok(())
    }

    /// A connection to the server, on the database that always exists.
    fn server(&self) -> Option<Connection> {
        let mut server = ConnectionConfig::new(self.server.clone()?);
        server.max_connections = 1;

        Some(db::manager().connect(server).unwrap())
    }

    /// The tenants' databases that the server has.
    async fn databases(&self, server: &Connection) -> laravel::Result<BTreeSet<String>> {
        let names = match server.driver() {
            Driver::Postgres => "SELECT datname::text FROM pg_database",
            _ => "SELECT CAST(schema_name AS CHAR) FROM information_schema.schemata",
        };
        let names = server.query(names).select_as::<String>().await?;
        let prefix = self.prefix();

        Ok(names
            .into_iter()
            .filter(|name| name.starts_with(&prefix))
            .collect())
    }

    /// Whether the database of the tenant `id` has `conveyance_runs`. On a server, the database
    /// goes with the tenant's delete. A SQLite file stays, without its tables.
    pub async fn tenant_has_runs(&self, id: &str) -> laravel::Result<bool> {
        let database = format!("{}{id}", self.prefix());
        if let Some(server) = self.server() {
            let databases = self.databases(&server).await?;
            server.close().await;
            if !databases.contains(&database) {
                return Ok(false);
            }
        }
        let mut tenant = ConnectionConfig::new(self.url(&database));
        tenant.max_connections = 1;
        let tenant = db::manager().connect(tenant)?;
        let has = tenant.schema().has_table("conveyance_runs").await?;
        tenant.close().await;

        Ok(has)
    }
}

/// SQL that names a database, which no value can bind.
#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "a database's name is no value that SQL can bind"
)]
fn trusted(sql: String) -> db::AssertSqlSafe<String> {
    db::AssertSqlSafe(sql)
}
