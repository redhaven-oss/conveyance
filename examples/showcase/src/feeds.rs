//! The feed of the customers' CSV, and the input that validates each record.

use laravel::db::{self, Values, values};
use redhaven_conveyance::{Batch, Csv, Feed, Record};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// A customer of the CRM's export. Its rules decide which records go to the quarantine.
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

/// The customers of a CSV file, upserted by their external ID.
///
/// The struct holds what a run needs, so the job that resumes a run holds it too.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImportCustomers {
    /// The path of the CSV file. A run reads it from its checkpoint, and fails if it changed.
    pub path: String,
}

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    // Raise it with a change that must not apply to the rest of a run in progress.
    const VERSION: Option<u32> = Some(1);
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::file(&self.path)
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("Customer ID"),
            "email": record.text("Email"),
            "name": record.text("Name"),
            "seats": record.number("Seats"),
        })
    }

    // A file can have a customer twice in a batch. One upsert can't write a key twice on
    // PostgreSQL, so the key makes the last record of each key win.
    fn key(&self, row: &CustomerInput) -> Option<String> {
        Some(row.external_id.clone())
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let tenant = batch.tenant().unwrap_or_default();
        let now = laravel::now().timestamp();
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| {
                values! {
                    tenant_id: tenant,
                    external_id: row.external_id,
                    email: row.email,
                    name: row.name,
                    seats: row.seats,
                    created_at: now,
                    updated_at: now,
                }
            })
            .collect();
        db::table("customers")
            .upsert(
                rows,
                ["tenant_id", "external_id"],
                ["email", "name", "seats", "updated_at"],
            )
            .await?;
        Ok(())
    }

    fn batch_size(&self) -> usize {
        100
    }
}
