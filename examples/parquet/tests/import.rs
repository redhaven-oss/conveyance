//! The command imports the sample file.

use laravel::db;
use laravel::numeric::Decimal;
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use serde_json::{Value, json};

#[laravel::test(app = app::testing)]
async fn the_command_imports_the_payments_with_their_types(
    app: Application,
) -> laravel::Result<()> {
    app.command("payments:import sample/payments.parquet")
        .await
        .assert_successful()
        .assert_error_output_contains("4 payments, 3 written, 1 rejected.");

    let payments: Vec<(i64, Decimal, Timestamp, Value)> = db::table("payments")
        .select(["payment_id", "amount", "paid_at", "tags"])
        .order_by("payment_id")
        .get()
        .await?;
    let payment =
        |id, amount: &str, at: &str, tags| (id, amount.parse().unwrap(), at.parse().unwrap(), tags);
    assert_eq!(
        payments,
        [
            payment(1001, "120.00", "2026-12-01T09:30:00Z", json!(["card"])),
            payment(
                1002,
                "15.50",
                "2026-12-01T10:05:00Z",
                json!(["card", "web"])
            ),
            payment(1003, "-15.50", "2026-12-02T08:00:00Z", json!(["refund"])),
        ]
    );
    assert_eq!(db::table("conveyance_staging").count().await?, 0);
    Ok(())
}
