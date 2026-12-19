//! The import as a struct and the trait `Feed`: what Conveyance ships.

use std::collections::BTreeMap;

use laravel::db::{self, Values, values};
use redhaven_conveyance::{Batch, Csv, Feed, Record};
use serde_json::{Value, json};

use crate::customers::CustomerInput;

/// The customers of a CRM's export, upserted by their external ID in the work's tenant.
///
/// A job holds the struct's fields, and calls `resume` with them. So the struct is what a queued
/// run serializes: here, the CSV's text.
pub struct ImportCustomers {
    /// The CSV's text.
    pub text: String,
}

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text.as_str())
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

    fn batch_size(&self) -> usize {
        2
    }
}
