//! Both prototypes on the same CSV: each leaves the same customers and the same quarantine.

use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Csv, Record, run};
use redhaven_conveyance_prototypes::customers::{CUSTOMERS, CustomerInput};
use redhaven_conveyance_prototypes::declared::ImportCustomers;
use redhaven_conveyance_prototypes::pipeline::{Name, Sync};
use serde_json::json;

laravel::db::migrations!(fn migrations = "tests/migrations");

fn app() -> Application {
    let mut memory = ConnectionConfig::new("sqlite::memory:");
    memory.max_connections = 1;
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_migrations(migrations())
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", memory.clone());
        })
        .refresh_database()
        .create()
}

struct Customers;

impl Name for Customers {
    const NAME: &'static str = "customers";
}

type Rows = (
    Vec<(String, String, String, i64)>,
    Vec<(i64, serde_json::Value)>,
);

async fn rows() -> laravel::Result<Rows> {
    let customers = db::table("customers")
        .select(["external_id", "email", "name", "seats"])
        .order_by("external_id")
        .get()
        .await?;
    let quarantine = db::table("conveyance_quarantine")
        .select(["number", "errors"])
        .order_by("number")
        .get()
        .await?;
    Ok((customers, quarantine))
}

async fn clear() -> laravel::Result<()> {
    for table in [
        "customers",
        "conveyance_runs",
        "conveyance_staging",
        "conveyance_quarantine",
    ] {
        db::table(table).delete().await?;
    }
    Ok(())
}

#[laravel::test(app = app)]
async fn the_trait_and_the_builder_leave_the_same_rows() -> laravel::Result<()> {
    let declared = ImportCustomers {
        text: CUSTOMERS.to_owned(),
    };
    let report = run(&declared).await?;
    let by_the_trait = rows().await?;
    clear().await?;

    let pipeline = Sync::from(Csv::text(CUSTOMERS))
        .map(|record: &Record| {
            json!({
                "external_id": record.text("Customer ID"),
                "email": record.text("Email"),
                "name": record.text("Name"),
                "seats": record.number("Seats"),
            })
        })
        .validate::<CustomerInput>()
        .upsert_by::<Customers>(
            "customers",
            &["tenant_id", "external_id"],
            &["email", "name", "seats"],
        );
    let piped = run(&pipeline).await?;
    let by_the_builder = rows().await?;

    assert_eq!((report.read, report.written, report.rejected), (6, 3, 3));
    assert_eq!(
        (piped.read, piped.written, piped.rejected),
        (report.read, report.written, report.rejected)
    );
    assert_eq!(by_the_builder, by_the_trait);
    let (customers, quarantine) = by_the_trait;
    assert_eq!(customers.len(), 2);
    assert_eq!(customers[0].1, "ada@analytical.example");
    let numbers: Vec<i64> = quarantine.iter().map(|(number, _)| *number).collect();
    assert_eq!(numbers, [3, 4, 5]);
    Ok(())
}
