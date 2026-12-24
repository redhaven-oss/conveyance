//! The command imports the sample workbook.

use laravel::db;
use laravel::numeric::Decimal;
use laravel::testing::prelude::*;
use laravel::time::civil::{Date, date};

#[laravel::test(app = app::testing)]
async fn the_command_imports_the_prices_of_the_sheet(app: Application) -> laravel::Result<()> {
    app.command("prices:import sample/prices.xlsx")
        .await
        .assert_successful()
        .assert_error_output_contains("4 rows, 3 written, 1 rejected.")
        .assert_error_output_contains("Row 3, MN-300:");

    let prices: Vec<(String, Decimal, Date)> = db::table("prices")
        .select(["sku", "price", "valid_from"])
        .order_by("sku")
        .get()
        .await?;
    let price = |sku: &str, price: &str, from| (sku.to_owned(), price.parse().unwrap(), from);
    assert_eq!(
        prices,
        [
            price("CB-400", "7", date(2027, 2, 15)),
            price("KB-100", "49.9", date(2027, 1, 1)),
            price("MS-200", "19.5", date(2027, 1, 1)),
        ]
    );
    Ok(())
}
