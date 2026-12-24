//! An application that syncs the contacts of a CRM's REST API, and deletes those that the CRM no
//! longer has. It also serves a small demo CRM of its own to sync from.

use laravel::Application;
use laravel::config::Section;
use laravel::console::{Console, clap};
use laravel::db::{self, Values, col, values};
use laravel::foundation::ApplicationBuilder;
use laravel::http::client;
use laravel::prelude::*;
use redhaven_conveyance::{Batch, Feed, Record, Rest, Run, run};
use serde_json::{Value, json};

laravel::db::migrations!(fn migrations = "database/migrations");

/// The CRM, from the environment.
#[derive(Clone, Section)]
pub struct Crm {
    #[env("CRM_URL", default = "http://localhost:8000/demo")]
    pub url: String,
    #[env("CRM_TOKEN", default = "change-me")]
    pub token: String,
}

/// A contact of the CRM. One that breaks a rule goes to the quarantine.
#[laravel::input]
pub struct ContactInput {
    #[validate(required, max_length(64))]
    pub external_id: String,
    #[validate(required, email)]
    pub email: String,
    pub city: Option<String>,
}

/// The contacts of the CRM.
pub struct SyncContacts {
    pub crm: Crm,
}

impl Feed for SyncContacts {
    const NAME: &'static str = "contacts";
    // An older run must not delete the contacts of a newer one.
    const SUPERSEDES: bool = true;
    type Source = Rest;
    type Input = ContactInput;

    // The body is `{"data": [...], "meta": {"next_cursor": ..., "total": ...}}`. For other APIs,
    // `.page_number("page")` counts pages, and without either, the `Link` header names the next.
    fn source(&self) -> Rest {
        Rest::new(client::get(format!("{}/contacts", self.crm.url)).token(&self.crm.token))
            .records("/data")
            .page_cursor("cursor", "/meta/next_cursor")
            .total("/meta/total")
    }

    // The field of a nested object has its path as its name.
    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("id"),
            "email": record.text("email"),
            "city": record.text("address.city"),
        })
    }

    async fn write(&self, rows: Vec<ContactInput>, batch: &Batch) -> laravel::Result<()> {
        let rows: Vec<Values> = rows
            .into_iter()
            .map(|row| {
                values! {
                    external_id: row.external_id,
                    email: row.email,
                    city: row.city,
                    run_id: batch.run(),
                }
            })
            .collect();
        db::table("contacts")
            .upsert(rows, ["external_id"], ["email", "city", "run_id"])
            .await?;
        Ok(())
    }

    // Deletes the contacts that this run didn't see. A rejected record wrote no row, and an empty
    // answer can be a fault of the CRM, so such a run deletes nothing.
    async fn finish(&self, run: &Run) -> laravel::Result<()> {
        if run.rejected() == 0 && run.read() > 0 {
            db::table("contacts")
                .filter(col("run_id").ne(run.id()))
                .delete()
                .await?;
        }
        Ok(())
    }
}

/// Sync the contacts of the CRM.
#[derive(clap::Parser)]
#[command(name = "contacts:sync")]
struct Sync;

#[laravel::console::command]
impl Sync {
    async fn handle(self, console: &mut Console, crm: Section<Crm>) -> laravel::Result<()> {
        let report = run(&SyncContacts {
            crm: Crm::clone(&crm),
        })
        .await?;
        console.info(format!(
            "{} contacts, {} written, {} rejected.",
            report.read, report.written, report.rejected
        ));
        Ok(())
    }
}

/// The query of a page of the demo CRM.
#[laravel::query]
pub struct Page {
    cursor: Option<String>,
}

/// Answers with a page of two contacts, after the contact that `cursor` names.
pub fn contacts(cursor: Option<&str>) -> Value {
    let all = [
        json!({ "id": "P-1", "email": "ada@example.com", "address": { "city": "London" } }),
        json!({ "id": "P-2", "email": "grace@example.com", "address": { "city": "New York" } }),
        json!({ "id": "P-3", "email": "edsger@example.com", "address": null }),
    ];
    let start = all
        .iter()
        .position(|contact| contact["id"].as_str() == cursor)
        .map_or(0, |at| at + 1);
    let end = all.len().min(start + 2);
    let next = (end < all.len()).then(|| &all[end - 1]["id"]);
    json!({ "data": all[start..end], "meta": { "next_cursor": next, "total": all.len() } })
}

async fn demo(Query(page): Query<Page>) -> Json<Value> {
    Json(contacts(page.cursor.as_deref()))
}

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_commands(|commands, _| {
            commands.add::<Sync>();
        })
        .with_routing(|routing, _| {
            routing.routes(|route: &mut Router| {
                route.get("/demo/contacts", demo);
            });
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
