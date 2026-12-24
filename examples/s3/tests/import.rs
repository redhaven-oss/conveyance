//! The command imports the sample file from the disk `s3`, which the test fakes.

use laravel::db;
use laravel::numeric::Decimal;
use laravel::testing::prelude::*;

#[laravel::test(app = app::testing)]
async fn the_command_imports_the_orders_of_the_bucket(app: Application) -> laravel::Result<()> {
    let bucket = laravel::storage::fake("s3")?;
    let file = include_bytes!("../storage/app/private/orders.csv");
    bucket.put("exports/orders.csv", file.as_slice()).await?;

    app.command("orders:import exports/orders.csv")
        .await
        .assert_successful()
        .assert_error_output_contains("4 orders, 3 written, 1 rejected.");

    let orders: Vec<(String, String, Decimal)> = db::table("orders")
        .select(["number", "customer", "total"])
        .order_by("number")
        .get()
        .await?;
    let order = |number: &str, customer: &str, total: &str| {
        (
            number.to_owned(),
            customer.to_owned(),
            total.parse().unwrap(),
        )
    };
    assert_eq!(
        orders,
        [
            order("B-1", "Müller GmbH", "1234.50"),
            order("B-2", "Café Zürich", "89.90"),
            order("B-4", "Østergaard", "7000"),
        ]
    );
    Ok(())
}
