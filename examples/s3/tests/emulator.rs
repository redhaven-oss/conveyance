//! The disk `s3` against AWS Emulator, which checks the signature of each request as S3 does.
//! `scripts/s3-emulator` starts it, makes the bucket, and runs these tests.

use app::testing;
use laravel::storage::disk;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Csv, Error, Parquet, Record, Source, Xlsx};

/// Reads each record in a batch of its own, with a new source each time, as after a crash.
async fn resumed<S: Source>(source: impl Fn() -> S) -> laravel::Result<Vec<Record>> {
    let mut read = source().read(None, 1).await?;
    let mut records = read.records;
    while !read.end {
        read = source().read(Some(&read.cursor), 1).await?;
        records.append(&mut read.records);
    }
    Ok(records)
}

async fn put(path: &str, file: &[u8]) -> laravel::Result<()> {
    disk("s3")?.put(path, file.to_vec()).await?;
    Ok(())
}

#[laravel::test(app = testing)]
#[ignore = "needs a bucket: run scripts/s3-emulator"]
async fn the_command_imports_the_orders_of_a_bucket(app: Application) -> laravel::Result<()> {
    let orders = include_bytes!("../storage/app/private/orders.csv");
    put("exports/orders.csv", orders).await?;

    app.command("orders:import exports/orders.csv")
        .await
        .assert_successful()
        .assert_error_output_contains("4 orders, 3 written, 1 rejected.");
    Ok(())
}

#[laravel::test(app = testing)]
#[ignore = "needs a bucket: run scripts/s3-emulator"]
async fn each_kind_of_file_has_the_records_of_the_local_file() -> laravel::Result<()> {
    let csv = "id,name\n1,\"Müller,\nZoë\"\n2,Ada\n";
    let xlsx = include_bytes!("../../xlsx/sample/prices.xlsx");
    let parquet = include_bytes!("../../parquet/sample/payments.parquet");
    put("kinds/März +1 & 50%.csv", csv.as_bytes()).await?;
    put("kinds/prices.xlsx", xlsx).await?;
    put("kinds/payments.parquet", parquet).await?;

    let of_the_csv = resumed(|| Csv::disk("s3", "kinds/März +1 & 50%.csv")).await?;
    let of_the_xlsx = resumed(|| Xlsx::disk("s3", "kinds/prices.xlsx").sheet("Prices")).await?;
    let of_the_parquet = resumed(|| Parquet::disk("s3", "kinds/payments.parquet")).await?;

    let local = Csv::text(csv).read(None, 100).await?;
    assert_eq!(of_the_csv, local.records);
    assert_eq!(of_the_csv.len(), 2);
    let local = Xlsx::bytes(*xlsx).sheet("Prices").read(None, 100).await?;
    assert_eq!(of_the_xlsx, local.records);
    assert!(of_the_xlsx.len() > 1);
    let local = Parquet::bytes(*parquet).read(None, 100).await?;
    assert_eq!(of_the_parquet, local.records);
    assert!(of_the_parquet.len() > 1);
    Ok(())
}

#[laravel::test(app = testing)]
#[ignore = "needs a bucket: run scripts/s3-emulator"]
async fn an_empty_file_has_no_records() -> laravel::Result<()> {
    put("empty.csv", b"").await?;

    assert_eq!(resumed(|| Csv::disk("s3", "empty.csv")).await?, []);
    Ok(())
}

#[laravel::test(app = testing)]
#[ignore = "needs a bucket: run scripts/s3-emulator"]
async fn a_file_that_changed_stops_the_resume() -> laravel::Result<()> {
    put("changed.csv", b"id\n1\n2\n").await?;
    let first = Csv::disk("s3", "changed.csv").read(None, 1).await?;
    put("changed.csv", b"id\n1\n3\n").await?;

    let error = Csv::disk("s3", "changed.csv")
        .read(Some(&first.cursor), 1)
        .await
        .expect_err("the file has another `ETag`");

    assert!(
        matches!(error.downcast_ref(), Some(Error::SourceChanged { .. })),
        "{error}"
    );
    Ok(())
}
