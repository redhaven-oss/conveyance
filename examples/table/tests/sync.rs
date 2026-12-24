//! The command syncs the customers of a legacy database of its own, and then a change of one.

use laravel::db::{self, col, values};
use laravel::testing::prelude::*;

async fn customers() -> laravel::Result<Vec<(i64, String)>> {
    db::table("customers")
        .select(["legacy_id", "name"])
        .order_by("legacy_id")
        .get()
        .await
}

#[laravel::test(app = app::testing)]
async fn the_command_syncs_the_active_customers_and_their_changes(
    app: Application,
) -> laravel::Result<()> {
    app.command("legacy:seed").await.assert_successful();

    app.command("customers:sync")
        .await
        .assert_successful()
        .assert_error_output_contains("3 customers, 2 written, 1 rejected.");
    let customer = |id, name: &str| (id, name.to_owned());
    assert_eq!(
        customers().await?,
        [customer(1, "Ada Lovelace"), customer(2, "Grace Hopper")]
    );

    db::table("kunden")
        .connection("legacy")
        .filter(col("nr").eq(1))
        .update(values! { name: "Ada King" })
        .await?;
    app.command("customers:sync").await.assert_successful();
    assert_eq!(
        customers().await?,
        [customer(1, "Ada King"), customer(2, "Grace Hopper")]
    );
    Ok(())
}
