//! The command syncs the customers of a legacy database of its own, and then a change of one.

use std::time::Duration;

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

    let now = laravel::now().timestamp();
    let an_hour_ago = now.checked_sub(Duration::from_hours(1))?;
    for (nr, name, time) in [(1, "Ada King", now), (2, "Grace Murray", an_hour_ago)] {
        db::table("kunden")
            .connection("legacy")
            .filter(col("nr").eq(nr))
            .update(values! { name: name, geaendert_am: time })
            .await?;
    }
    app.command("customers:sync")
        .await
        .assert_successful()
        .assert_error_output_contains("2 customers, 1 written, 1 rejected.");
    assert_eq!(
        customers().await?,
        [customer(1, "Ada King"), customer(2, "Grace Hopper")],
        "the time of the second change is before the last run"
    );

    app.command("customers:sync --whole")
        .await
        .assert_successful()
        .assert_error_output_contains("3 customers, 2 written, 1 rejected.");
    assert_eq!(
        customers().await?,
        [customer(1, "Ada King"), customer(2, "Grace Murray")]
    );
    Ok(())
}
