//! An application with Tenantry 0.12.0, from crates.io. That Tenantry says nothing through
//! `redhaven-tenant-contract`, so Conveyance sees no tenancy package. Its provider sets the config section
//! `redhaven_tenantry::Tenancy`, and Conveyance tells it by that.

use std::sync::{Arc, Mutex};

use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Values, values};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Batch, Csv, Feed, resume, run, start};
use redhaven_tenantry::{TenantId, TenantryServiceProvider};

laravel::db::migrations!(fn migrations = "tests/migrations");

#[laravel::input]
struct CustomerInput {
    #[validate(required, max_length(64))]
    external_id: String,
}

struct ImportCustomers;

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text("external_id\nC-1\nC-2\n")
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let tenant = batch.tenant().unwrap_or_default();
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| values! { tenant_id: tenant, external_id: row.external_id })
            .collect();
        db::table("customers")
            .upsert(rows, ["tenant_id", "external_id"], ["external_id"])
            .await?;
        Ok(())
    }
}

/// An application with one database, which has Conveyance's tables. `CONVEYANCE_TEST_DATABASE`
/// holds the URL of a PostgreSQL, MySQL, or MariaDB database. Without it, the connection gets a
/// new, empty SQLite database in memory.
fn configure() -> ApplicationBuilder {
    let database = if let Ok(url) = std::env::var("CONVEYANCE_TEST_DATABASE") {
        ConnectionConfig::new(url)
    } else {
        let mut memory = ConnectionConfig::new("sqlite::memory:");
        memory.max_connections = 1;
        memory
    };
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_migrations(migrations())
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", database.clone());
        })
        .refresh_database()
}

fn with_the_provider() -> Application {
    configure()
        .with_providers(|providers| {
            providers.add(TenantryServiceProvider::new());
        })
        .create()
}

fn without_the_provider() -> Application {
    configure().create()
}

/// The SQL of each statement that tries to reach the database from now on, and each transaction
/// or savepoint that tries to start.
fn attempts() -> Arc<Mutex<Vec<String>>> {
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

fn tenant(id: &str) -> TenantId {
    id.parse().unwrap()
}

#[test]
fn the_program_has_no_tenancy_package_that_conveyance_reads() {
    assert!(redhaven_tenant_contract::tenancy().is_none());
}

#[laravel::test(app = with_the_provider)]
async fn with_the_provider_of_tenantry_0_12_0_each_run_stops_before_any_sql() {
    let attempts = attempts();

    let done = [
        start(&ImportCustomers).await.map(|_| ()),
        resume(&ImportCustomers, laravel::str::uuid7())
            .await
            .map(|_| ()),
        redhaven_tenantry::run(tenant("acme"), || async {
            run(&ImportCustomers).await.map(|_| ())
        })
        .await,
    ];

    for done in done {
        let error = done.expect_err("Conveyance stops the work");
        assert!(
            matches!(
                error.downcast_ref::<redhaven_conveyance::Error>(),
                Some(redhaven_conveyance::Error::OldTenantry {
                    feed: "customers",
                    tenantry: "redhaven-tenantry",
                })
            ),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("run `cargo update -p redhaven-tenantry`"),
            "{error}"
        );
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
}

#[laravel::test(app = without_the_provider)]
async fn without_its_provider_tenantry_0_12_0_runs_work_in_tenants_that_share_each_run()
-> laravel::Result<()> {
    for id in ["acme", "globex"] {
        redhaven_tenantry::run(tenant(id), || async move {
            assert_eq!(redhaven_tenantry::id::<String>()?, id);
            run(&ImportCustomers).await.map(|_| ())
        })
        .await?;
    }

    let tenants: Vec<(String,)> = db::table("conveyance_runs")
        .select(["tenant_id"])
        .get()
        .await?;
    assert_eq!(tenants, [(String::new(),), (String::new(),)]);
    Ok(())
}
