//! An application that syncs the customers of a legacy database into its own.

use std::time::Duration;

use laravel::Application;
use laravel::config::database::{ConnectionConfig, Database};
use laravel::console::{Console, clap};
use laravel::db::{self, Values, col, values};
use laravel::foundation::ApplicationBuilder;
use redhaven_conveyance::{Batch, Feed, Record, Table, run};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "database/migrations");

/// A customer of the legacy database. One that breaks a rule goes to the quarantine.
#[laravel::input]
pub struct CustomerInput {
    pub legacy_id: i64,
    #[validate(required, max_length(255))]
    pub name: String,
    #[validate(required, email)]
    pub email: String,
}

/// The active customers of the table `kunden` of the connection `legacy`.
pub struct SyncCustomers {
    /// Read the whole table, and not only what changed since the last run.
    pub whole: bool,
}

impl Feed for SyncCustomers {
    const NAME: &'static str = "customers";
    // An older run must not write its older rows over those of a newer one. No later run would
    // write the newer ones again.
    const SUPERSEDES: bool = true;
    type Source = Table;
    type Input = CustomerInput;

    // The first run reads the whole table, and a later one what changed since the last run. The
    // five minutes are for a transaction that commits late.
    fn source(&self) -> Table {
        let customers = Table::on("legacy", "kunden")
            .by("nr")
            .filter(col("aktiv").eq(true));
        if self.whole {
            customers.changed_at("geaendert_am")
        } else {
            customers.changed_since_last_run("geaendert_am", Duration::from_mins(5))
        }
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "legacy_id": record.number("nr"),
            "name": record.text("name"),
            "email": record.text("email"),
        })
    }

    // A row that changed during the run comes twice, and its later values win.
    fn key(&self, row: &CustomerInput) -> Option<String> {
        Some(row.legacy_id.to_string())
    }

    async fn write(&self, rows: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> {
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| values! { legacy_id: row.legacy_id, name: row.name, email: row.email })
            .collect();
        db::table("customers")
            .upsert(rows, ["legacy_id"], ["name", "email"])
            .await?;
        Ok(())
    }
}

/// Sync the customers of the legacy database.
#[derive(clap::Parser)]
#[command(name = "customers:sync")]
struct Sync {
    /// Read the whole table, and not only what changed since the last run
    #[arg(long)]
    whole: bool,
}

#[laravel::console::command]
impl Sync {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let report = run(&SyncCustomers { whole: self.whole }).await?;
        console.info(format!(
            "{} customers, {} written, {} rejected.",
            report.read, report.written, report.rejected
        ));
        Ok(())
    }
}

/// Fill the demo's legacy database. It replaces its table `kunden`.
#[derive(clap::Parser)]
#[command(name = "legacy:seed")]
struct Seed;

#[laravel::console::command]
impl Seed {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let legacy = db::connection("legacy")?;
        legacy.schema().drop_if_exists("kunden").await?;
        legacy
            .schema()
            .create("kunden", |table| {
                table.big_integer("nr").primary();
                table.string("name");
                table.string("email");
                table.boolean("aktiv");
                table.timestamp("geaendert_am");
            })
            .await?;
        let now = laravel::now().timestamp();
        let customer = |nr: i64, name: &str, email: &str, active: bool| {
            values! {
                nr: nr,
                name: name.to_owned(),
                email: email.to_owned(),
                aktiv: active,
                geaendert_am: now,
            }
        };
        legacy
            .table("kunden")
            .insert(vec![
                customer(1, "Ada Lovelace", "ada@example.com", true),
                customer(2, "Grace Hopper", "grace@example.com", true),
                customer(3, "Alan Turing", "alan@example.com", false),
                customer(4, "Ken Thompson", "no email", true),
            ])
            .await?;
        console.info("The legacy database has 4 customers.");
        Ok(())
    }
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_config(|config, env| {
            let url: String = env
                .get("LEGACY_DATABASE_URL")
                .unwrap_or_else(|| "sqlite://database/legacy.sqlite?mode=rwc".to_owned());
            config
                .section_mut::<Database>()
                .add_connection("legacy", ConnectionConfig::new(url));
        })
        .with_migrations(migrations())
        .with_commands(|commands, _| {
            commands.add::<Sync>();
            commands.add::<Seed>();
        })
}

/// The application of the tests, with an empty database after the migrations: SQLite, or the
/// database of `CONVEYANCE_TEST_DATABASE`.
pub fn testing() -> Application {
    let database = std::env::var("CONVEYANCE_TEST_DATABASE")
        .unwrap_or_else(|_| "sqlite://storage/app/test.sqlite?mode=rwc".to_owned());
    configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", database)
        .with_env(
            "LEGACY_DATABASE_URL",
            "sqlite://storage/app/legacy-test.sqlite?mode=rwc",
        )
        .refresh_database()
        .create()
}
