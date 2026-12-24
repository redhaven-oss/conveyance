//! An application that imports a price list from an Excel workbook.

use laravel::Application;
use laravel::console::{Console, clap};
use laravel::db::{self, Values, values};
use laravel::foundation::ApplicationBuilder;
use laravel::numeric::Decimal;
use laravel::time::civil::Date;
use redhaven_conveyance::{Batch, Feed, Record, Xlsx, rejected, run};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "database/migrations");

/// A row of the price list. A row that breaks a rule goes to the quarantine.
#[laravel::input]
pub struct PriceInput {
    #[validate(required, max_length(64))]
    pub sku: String,
    #[validate(required, max_length(255))]
    pub product: String,
    pub price: Decimal,
    pub valid_from: Date,
}

/// The prices of the sheet `Prices` of a workbook.
pub struct ImportPrices {
    /// The path of the workbook.
    pub path: String,
}

impl Feed for ImportPrices {
    const NAME: &'static str = "prices";
    // A sheet without one of these columns stops the run, and rejects no row.
    const REQUIRES: &'static [&'static str] = &["SKU", "Product", "Price", "Valid from"];
    type Source = Xlsx;
    type Input = PriceInput;

    // Without `.sheet`, a run reads the first sheet.
    fn source(&self) -> Xlsx {
        Xlsx::file(&self.path).sheet("Prices")
    }

    // Each value of a record is a text: a price is `49.9`, and a date cell is `2027-01-01`.
    fn input(&self, record: &Record) -> Value {
        json!({
            "sku": record.text("SKU"),
            "product": record.text("Product"),
            "price": record.text("Price"),
            "valid_from": record.text("Valid from"),
        })
    }

    fn key(&self, row: &PriceInput) -> Option<String> {
        Some(row.sku.clone())
    }

    async fn write(&self, rows: Vec<PriceInput>, _: &Batch) -> laravel::Result<()> {
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| {
                values! {
                    sku: row.sku,
                    product: row.product,
                    price: row.price,
                    valid_from: row.valid_from,
                }
            })
            .collect();
        db::table("prices")
            .upsert(rows, ["sku"], ["product", "price", "valid_from"])
            .await?;
        Ok(())
    }
}

/// Import the prices of a workbook, and print the rows that it rejected.
#[derive(clap::Parser)]
#[command(name = "prices:import")]
struct Import {
    /// The path of the workbook.
    path: String,
}

#[laravel::console::command]
impl Import {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let report = run(&ImportPrices { path: self.path }).await?;
        console.info(format!(
            "{} rows, {} written, {} rejected.",
            report.read, report.written, report.rejected
        ));
        // The first 50. Give the number of the last one for the next 50.
        for row in rejected::<ImportPrices>(report.run, 0).await? {
            let sku = row.record.get("SKU").unwrap_or_default();
            console.info(format!("Row {}, {sku}: {}", row.number, row.errors));
        }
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
