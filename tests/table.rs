//! A run of a feed whose source is a table of a database connection. The program has no tenancy
//! package.

mod common;

use common::*;
use laravel::db::{self, Values, col, values};
use redhaven_conveyance::{Batch, Error, Feed, Record, Source, Table, resume, run, start};
use serde_json::{Value, json};

/// The rows of `CUSTOMERS`, with the keys 10, 20, and on, and the codes `a`, `b`, and on. The
/// rows go in from the last, so the order of the key isn't the order of the inserts.
async fn insert_customers() -> laravel::Result<()> {
    let mut lines = CUSTOMERS.lines().skip(1).enumerate().collect::<Vec<_>>();
    lines.reverse();
    let rows: Vec<Values> = lines
        .into_iter()
        .map(|(at, line)| {
            let fields: Vec<&str> = line.split(',').collect();
            let id = i64::try_from(at + 1).unwrap() * 10;
            let code = char::from(b'a' + u8::try_from(at).unwrap()).to_string();
            values! {
                id: id,
                code: code,
                customer_id: fields[0],
                email: fields[1],
                name: fields[2],
                seats: fields[3],
            }
        })
        .collect();
    db::table("legacy_customers").insert(rows).await?;
    Ok(())
}

/// The customers of a table, in batches of two.
struct ImportFrom(Table);

impl Feed for ImportFrom {
    const NAME: &'static str = "customers";
    type Source = Table;
    type Input = CustomerInput;

    fn source(&self) -> Table {
        self.0.clone()
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("customer_id"),
            "email": record.text("email"),
            "name": record.text("name"),
            "seats": record.number("seats"),
        })
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_run_reads_the_rows_of_a_table_in_the_order_of_its_key() -> laravel::Result<()> {
    insert_customers().await?;

    let by_id = within(
        tenant("by-id"),
        run(&ImportFrom(Table::on("app", "legacy_customers"))),
    )
    .await?;
    let by_code = within(
        tenant("by-code"),
        run(&ImportFrom(Table::on("app", "legacy_customers").by("code"))),
    )
    .await?;

    for (tenant_id, report) in [("by-id", by_id), ("by-code", by_code)] {
        assert_eq!(counts(&report), (6, 3, 3), "{tenant_id}");
        assert_eq!(
            rows_of(tenant_id).await?,
            (
                expected_customers(tenant_id),
                expected_quarantine(tenant_id)
            ),
            "{tenant_id}"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_crash_resumes_after_the_last_key_and_reads_the_rows_added_after_it()
-> laravel::Result<()> {
    insert_customers().await?;
    let feed = ImportFrom(Table::on("app", "legacy_customers"));
    let id = start(&feed).await?;
    let outages = outage(6, true);

    let crashed = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    outages.end();
    let (cursor,): (Option<String>,) = db::table("conveyance_runs")
        .select(["cursor"])
        .filter(col("id").eq(id))
        .first()
        .await?
        .unwrap();
    db::table("legacy_customers")
        .insert(vec![
            values! { id: 5, code: "early", customer_id: "C-8", email: "early@example.com", name: "Early", seats: "1" },
            values! { id: 70, code: "late", customer_id: "C-9", email: "late@example.com", name: "Late", seats: "2" },
        ])
        .await?;
    let report = resume(&feed, id).await?;

    assert!(crashed.is::<Outage>(), "{crashed}");
    assert_eq!(cursor.as_deref(), Some("n20"));
    assert_eq!(counts(&report), (7, 4, 3));
    let mut expected = expected_customers("");
    expected.push(customer("", "C-9", "late@example.com", 2));
    assert_eq!(rows_of("").await?, (expected, expected_quarantine("")));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn each_value_is_the_text_of_its_column() -> laravel::Result<()> {
    db::table("legacy_values")
        .insert(vec![
            values! { id: 1, whole: 7, ratio: 1.5, flag: true, label: "text" },
            values! { id: 2, whole: None::<i64>, ratio: None::<f64>, flag: None::<bool>, label: None::<String> },
        ])
        .await?;
    let source = Table::on("app", "legacy_values");

    let read = source.read(None, 10).await?;

    let flag = match db::default_connection()?.driver() {
        db::Driver::Postgres => "true",
        _ => "1",
    };
    let fields = |record: &Record| {
        ["whole", "ratio", "flag", "label", "bytes"].map(|name| record.get(name).map(str::to_owned))
    };
    assert_eq!(
        read.records.iter().map(fields).collect::<Vec<_>>(),
        [
            ["7", "1.5", flag, "text", ""].map(|value| Some(value.to_owned())),
            ["", "", "", "", ""].map(|value| Some(value.to_owned())),
        ]
    );
    assert_eq!((read.cursor.as_str(), read.end), ("n2", true));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_read_after_the_last_row_keeps_its_cursor_and_ends() -> laravel::Result<()> {
    insert_customers().await?;
    let source = Table::on("app", "legacy_customers").by("code");

    let full = source.read(Some("td"), 3).await?;
    let past = source.read(Some("tf"), 3).await?;
    let empty = Table::on("app", "legacy_values").read(None, 3).await?;

    assert_eq!(
        (full.records.len(), full.cursor.as_str(), full.end),
        (2, "tf", true)
    );
    assert_eq!(
        (past.records.len(), past.cursor.as_str(), past.end),
        (0, "tf", true)
    );
    assert_eq!(
        (empty.records.len(), empty.cursor.as_str(), empty.end),
        (0, "", true)
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cursor_that_the_source_did_not_write_stops_the_read() -> laravel::Result<()> {
    insert_customers().await?;
    let source = Table::on("app", "legacy_customers");

    for cursor in ["20", "nC-1", "x20"] {
        let error = source
            .read(Some(cursor), 2)
            .await
            .expect_err("the cursor is invalid");

        assert!(
            matches!(conveyance(&error), Error::InvalidCursor { cursor: invalid } if invalid == cursor),
            "{cursor}: {error}"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_key_of_neither_integers_nor_texts_stops_the_read() -> laravel::Result<()> {
    db::table("legacy_values")
        .insert(values! { ratio: 1.5 })
        .await?;

    for key in ["ratio", "whole"] {
        let error = Table::on("app", "legacy_values")
            .by(key)
            .read(None, 2)
            .await
            .expect_err("the key is a double or a null");

        let expected = format!(
            r#"the key "{key}" of the table "legacy_values" of the connection "app" is a column of neither integers nor texts, or a row's key is null; give the source a key of unique, non-null integers or texts with `by`"#
        );
        assert!(
            matches!(conveyance(&error), Error::Unreadable { record: 0, message } if *message == expected),
            "{error}"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_column_of_bytes_stops_the_read() -> laravel::Result<()> {
    db::table("legacy_values")
        .insert(values! { bytes: vec![0_u8, 159, 146, 150] })
        .await?;

    let error = Table::on("app", "legacy_values")
        .read(None, 2)
        .await
        .expect_err("bytes have no text");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message.starts_with(r#"the column "bytes" has a type that Conveyance doesn't read as text"#)),
        "{error}"
    );
    Ok(())
}
