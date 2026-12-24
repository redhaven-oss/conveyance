//! An application that imports a supplier's stock from a CSV file on an SFTP server.

use laravel::Application;
use laravel::config::Section;
use laravel::console::{Console, clap};
use laravel::db::{self, Values, values};
use laravel::foundation::ApplicationBuilder;
use redhaven_conveyance::{Batch, Csv, Feed, Record, Sftp, run};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "database/migrations");

/// The supplier's server, from the environment.
#[derive(Clone, Section)]
pub struct Supplier {
    #[env("SFTP_HOST")]
    pub host: String,
    #[env("SFTP_PORT", default = 22)]
    pub port: u16,
    /// The server's public key, such as `ssh-ed25519 AAAA...`. Ask the supplier for it. A server
    /// with another key stops the run before the login.
    #[env("SFTP_HOST_KEY")]
    pub host_key: String,
    #[env("SFTP_USER")]
    pub user: String,
    #[env("SFTP_PASSWORD")]
    pub password: String,
}

impl Supplier {
    pub fn server(&self) -> Sftp {
        Sftp::server(&self.host, &self.host_key)
            .port(self.port)
            .password(&self.user, &self.password)
    }
}

/// The stock of a product. One that breaks a rule goes to the quarantine.
#[laravel::input]
pub struct StockInput {
    #[validate(required, max_length(64))]
    pub sku: String,
    #[validate(between(0, 1_000_000))]
    pub quantity: i64,
}

/// The stock in a file on the supplier's server.
pub struct ImportStock {
    pub server: Sftp,
    /// The path of the file on the server.
    pub path: String,
}

impl Feed for ImportStock {
    const NAME: &'static str = "stock";
    // Each file holds the whole stock. So a newer run ends an older one that isn't done.
    const SUPERSEDES: bool = true;
    type Source = Csv;
    type Input = StockInput;

    // `Xlsx::sftp` and `Parquet::sftp` read the other files. Nothing is copied to this machine.
    fn source(&self) -> Csv {
        Csv::sftp(&self.server, self.path.as_str())
    }

    fn input(&self, record: &Record) -> Value {
        json!({ "sku": record.text("sku"), "quantity": record.number("quantity") })
    }

    fn key(&self, row: &StockInput) -> Option<String> {
        Some(row.sku.clone())
    }

    async fn write(&self, rows: Vec<StockInput>, _: &Batch) -> laravel::Result<()> {
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| values! { sku: row.sku, quantity: row.quantity })
            .collect();
        db::table("stock")
            .upsert(rows, ["sku"], ["quantity"])
            .await?;
        Ok(())
    }
}

/// Import the stock of a file on the supplier's server.
#[derive(clap::Parser)]
#[command(name = "stock:import")]
struct Import {
    /// The path of the file on the server.
    path: String,
}

#[laravel::console::command]
impl Import {
    async fn handle(
        self,
        console: &mut Console,
        supplier: Section<Supplier>,
    ) -> laravel::Result<()> {
        let report = run(&ImportStock {
            server: supplier.server(),
            path: self.path,
        })
        .await?;
        console.info(format!(
            "{} products, {} written, {} rejected.",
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
