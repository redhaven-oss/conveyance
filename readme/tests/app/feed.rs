use laravel::db::{self, values};
use redhaven_conveyance::{Batch, Csv, Feed, Record};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[laravel::input]
pub struct CustomerInput {
    #[validate(required, max_length(64))]
    pub external_id: String,
    #[validate(required, email)]
    pub email: String,
    #[validate(between(1, 10_000))]
    pub seats: i64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ImportCustomers {
    pub path: String,
}

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::file(&self.path)
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("Customer ID"),
            "email": record.text("Email"),
            "seats": record.number("Seats"),
        })
    }

    fn key(&self, row: &CustomerInput) -> Option<String> {
        Some(row.external_id.clone())
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let tenant = batch.tenant().unwrap_or_default();
        let rows: Vec<_> = rows
            .into_iter()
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
}
