//! The command syncs the contacts of the demo CRM, whose answers the test fakes.

use app::contacts;
use laravel::db::{self, values};
use laravel::http::client::{self, Request};
use laravel::testing::prelude::*;

#[laravel::test(app = app::testing)]
async fn the_command_syncs_each_page_and_deletes_a_contact_that_left(
    app: Application,
) -> laravel::Result<()> {
    let _crm =
        client::fake()
            .prevent_stray_requests()
            .with("*/demo/contacts*", |request: &Request| {
                let cursor = request
                    .url()
                    .split_once("cursor=")
                    .map(|(_, cursor)| cursor);
                client::response().json(contacts(cursor))
            });
    db::table("contacts")
        .insert(values! {
            external_id: "P-0",
            email: "left@example.com",
            run_id: laravel::str::uuid7(),
        })
        .await?;

    app.command("contacts:sync")
        .await
        .assert_successful()
        .assert_error_output_contains("3 contacts, 3 written, 0 rejected.");

    let contacts: Vec<(String, Option<String>)> = db::table("contacts")
        .select(["external_id", "city"])
        .order_by("external_id")
        .get()
        .await?;
    let contact = |id: &str, city: Option<&str>| (id.to_owned(), city.map(str::to_owned));
    assert_eq!(
        contacts,
        [
            contact("P-1", Some("London")),
            contact("P-2", Some("New York")),
            contact("P-3", None),
        ]
    );
    Ok(())
}
