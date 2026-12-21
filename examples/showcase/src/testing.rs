//! The application of the tests.

use laravel::Application;

/// A fresh application for tests, with an empty database after the migrations. The tests run on
/// SQLite, or on the database of `CONVEYANCE_TEST_DATABASE` in the shell, as Conveyance's own
/// tests do. The queue is `sync`, and a test that wants the job queued fakes the queue.
pub fn create() -> Application {
    let database = std::env::var("CONVEYANCE_TEST_DATABASE")
        .unwrap_or_else(|_| "sqlite://storage/app/test.sqlite?mode=rwc".to_owned());

    crate::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("DATABASE_URL", database)
        .with_envs([
            ("APP_ENV", "testing"),
            ("APP_DEBUG", "true"),
            ("APP_URL", "http://localhost"),
            ("CACHE_STORE", "memory"),
            ("QUEUE_CONNECTION", "sync"),
            ("IMPORTS_TOKEN", "test-token"),
        ])
        .refresh_database()
        .create()
}
