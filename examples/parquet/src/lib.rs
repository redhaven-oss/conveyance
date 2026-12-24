//! An application that imports payments from a Parquet file, such as the export of a data
//! warehouse.

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::db::{self, Values, values};
use laravel::foundation::ApplicationBuilder;
use laravel::numeric::Decimal;
use laravel::time::Timestamp;
use redhaven_conveyance::{Batch, Feed, Parquet, Record, run};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "database/migrations");

/// A payment of the export. One that breaks a rule goes to the quarantine.
#[laravel::input]
pub struct PaymentInput {
    pub payment_id: i64,
    pub amount: Decimal,
    #[validate(required, max_length(3))]
    pub currency: String,
    pub paid_at: Timestamp,
    pub tags: Vec<String>,
}

/// The payments of a Parquet file.
pub struct ImportPayments {
    /// The path of the file.
    pub path: String,
}

impl Feed for ImportPayments {
    const NAME: &'static str = "payments";
    // The export stays in the warehouse, so a done run needs no copy of its records.
    const KEEPS_STAGING: bool = false;
    type Source = Parquet;
    type Input = PaymentInput;

    fn source(&self) -> Parquet {
        Parquet::file(&self.path)
    }

    // Each value of a record is a text: a decimal has its scale, such as `120.00`, a timestamp in
    // UTC ends in `Z`, and a list is its JSON.
    fn input(&self, record: &Record) -> Value {
        let tags = record.get("tags").unwrap_or_default();
        json!({
            "payment_id": record.number("payment_id"),
            "amount": record.text("amount"),
            "currency": record.text("currency"),
            "paid_at": record.text("paid_at"),
            // A null list is an empty text.
            "tags": serde_json::from_str(tags).unwrap_or_else(|_| json!([])),
        })
    }

    async fn write(&self, rows: Vec<PaymentInput>, _: &Batch) -> laravel::Result<()> {
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| {
                values! {
                    payment_id: row.payment_id,
                    amount: row.amount,
                    currency: row.currency,
                    paid_at: row.paid_at,
                    tags: json!(row.tags),
                }
            })
            .collect();
        db::table("payments")
            .upsert(
                rows,
                ["payment_id"],
                ["amount", "currency", "paid_at", "tags"],
            )
            .await?;
        Ok(())
    }
}

/// Import the payments of a Parquet file.
#[derive(clap::Parser)]
#[command(name = "payments:import")]
struct Import {
    /// The path of the file.
    path: String,
}

#[laravel::console::command]
impl Import {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let report = run(&ImportPayments { path: self.path }).await?;
        console.info(format!(
            "{} payments, {} written, {} rejected.",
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
