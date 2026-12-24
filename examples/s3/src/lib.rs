//! An application that imports orders from a CSV file in an S3 bucket. The file is as a German
//! Excel writes it.

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::db::{self, Values, values};
use laravel::foundation::ApplicationBuilder;
use laravel::numeric::Decimal;
use redhaven_conveyance::{Batch, Csv, Feed, Record, run};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "database/migrations");

/// An order of the file. One that breaks a rule goes to the quarantine.
#[laravel::input]
pub struct OrderInput {
    #[validate(required, max_length(64))]
    pub number: String,
    #[validate(required, max_length(255))]
    pub customer: String,
    pub total: Decimal,
}

/// The orders of a file on a disk of the application.
pub struct ImportOrders {
    /// The disk, such as `s3` or `local`. Its config holds the credentials.
    pub disk: String,
    /// The path of the file on the disk.
    pub path: String,
}

impl Feed for ImportOrders {
    const NAME: &'static str = "orders";
    // With the wrong delimiter, each line is one value, and the run stops here.
    const REQUIRES: &'static [&'static str] = &["Bestellnummer", "Kunde", "Betrag"];
    // Each file holds all orders. So a newer run ends an older one that isn't done.
    const SUPERSEDES: bool = true;
    type Source = Csv;
    type Input = OrderInput;

    // On S3, each read asks the bucket for the bytes from the checkpoint, not for the whole file.
    fn source(&self) -> Csv {
        Csv::disk(self.disk.as_str(), self.path.as_str())
            .delimiter(b';')
            .encoding("windows-1252")
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "number": record.text("Bestellnummer"),
            "customer": record.text("Kunde"),
            // `1.234,50 €`. A total in another format is refused, and not guessed.
            "total": record.number_in("Betrag", '.', ',', "€"),
        })
    }

    fn key(&self, row: &OrderInput) -> Option<String> {
        Some(row.number.clone())
    }

    async fn write(&self, rows: Vec<OrderInput>, _: &Batch) -> laravel::Result<()> {
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| values! { number: row.number, customer: row.customer, total: row.total })
            .collect();
        db::table("orders")
            .upsert(rows, ["number"], ["customer", "total"])
            .await?;
        Ok(())
    }
}

/// Import the orders of a file on a disk.
#[derive(clap::Parser)]
#[command(name = "orders:import")]
struct Import {
    /// The path of the file on the disk.
    path: String,
    /// The disk.
    #[arg(long, default_value = "s3")]
    disk: String,
}

#[laravel::console::command]
impl Import {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let report = run(&ImportOrders {
            disk: self.disk,
            path: self.path,
        })
        .await?;
        console.info(format!(
            "{} orders, {} written, {} rejected.",
            report.read, report.written, report.rejected
        ));
        Ok(())
    }
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_commands(|commands, _| {
            commands.add::<Import>();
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
        .refresh_database()
        .create()
}
