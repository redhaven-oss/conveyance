//! The application of the examples: its database, and the feed of the README's first example.

pub mod feed;

use laravel::config::database::ConnectionConfig;
use laravel::foundation::ApplicationBuilder;

use feed::ImportCustomers;

laravel::db::migrations!(fn migrations = "database/migrations");

/// A feed of a file with three customers. The email of the second is wrong.
pub fn feed() -> ImportCustomers {
    ImportCustomers {
        path: "storage/app/imports/customers.csv".to_owned(),
    }
}

/// The settings of a test, on `builder`: an application with an empty SQLite database, and another
/// one on the connection `other`.
pub fn testing(builder: ApplicationBuilder, other: &'static str) -> ApplicationBuilder {
    builder
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("QUEUE_CONNECTION", "sync")
        .with_migrations(migrations())
        .with_config(move |config, _| {
            let mut memory = ConnectionConfig::new("sqlite::memory:");
            memory.max_connections = 1;
            config.database.default = "app".into();
            config.database.add_connection("app", memory.clone());
            config.database.add_connection(other, memory);
        })
        .refresh_database()
}
