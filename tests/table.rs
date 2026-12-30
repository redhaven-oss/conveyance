//! A run of a feed whose source is a table of a database connection. The program has no tenancy
//! package.

mod common;

use std::collections::BTreeMap;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::time::Duration;

use common::*;
use laravel::db::{self, Values, col, values};
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use redhaven_conveyance::{
    Batch, Csv, Error, Feed, Record, Source, Table, cancel, forget_runs, resume, run, start,
};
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

/// An application with a second database, the connection `other`: a SQLite database in memory,
/// with one connection in its pool.
fn with_another_database() -> Application {
    configure()
        .with_config(|config, _| {
            config.database.add_connection("other", memory());
        })
        .refresh_database()
        .create()
}

#[laravel::test(app = with_another_database)]
async fn a_table_of_no_connection_reads_the_default_connection_of_the_work() -> laravel::Result<()>
{
    insert_customers().await?;
    let of_the_work = ImportFrom(Table::new("legacy_customers"));
    let named = ImportFrom(Table::on("app", "legacy_customers"));

    let in_the_other = db::using_connection("other", async {
        db::migrate().await?;
        let row = values! { id: 1, code: "a", customer_id: "C-7", email: "other@example.com", name: "Other", seats: "7" };
        db::table("legacy_customers").insert(row).await?;
        let moved = within(tenant("other"), run(&of_the_work)).await?;
        let stayed = within(tenant("app"), run(&named)).await?;
        Ok::<_, laravel::Error>((moved, stayed, customers().await?))
    });
    let (moved, stayed, copied) = Box::pin(in_the_other).await?;
    let report = run(&of_the_work).await?;

    assert_eq!(counts(&moved), (1, 1, 0));
    assert_eq!(counts(&stayed), (6, 3, 3));
    let mut expected = expected_customers("app");
    expected.push(customer("other", "C-7", "other@example.com", 7));
    assert_eq!(copied, expected);
    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(customers().await?, expected_customers(""));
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

    let live = Table::on("app", "legacy_changes").changed_at("version");
    let of_a_table = ["20", "nC-1", "x20", r#"["n1","n20"]"#].map(|cursor| (&source, cursor));
    let of_a_live_table = [
        "20",
        "x20",
        "[",
        "[]",
        "[null]",
        r#"["n1","20"]"#,
        r#"[null,"n1","n20"]"#,
        r#"["n1","n1",null,null]"#,
    ]
    .map(|cursor| (&live, cursor));

    for (source, cursor) in of_a_table.into_iter().chain(of_a_live_table) {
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
    let error = Table::new("legacy_values")
        .by("ratio")
        .read(None, 2)
        .await
        .expect_err("the key is a double");
    let of_the_work = r#"the key "ratio" of the table "legacy_values" of the default connection"#;
    assert!(error.to_string().contains(of_the_work), "{error}");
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

#[laravel::test(app = common::create)]
async fn a_run_of_a_table_with_a_filter_reads_only_its_rows() -> laravel::Result<()> {
    insert_customers().await?;
    let feed = ImportFrom(Table::on("app", "legacy_customers").filter(col("code").le("c")));

    let report = run(&feed).await?;

    assert_eq!(report.read, 3);
    Ok(())
}

/// The framework's `Condition` has neither trait, so `Table` implements them itself. An
/// application that holds a `Table` across a `catch_unwind` needs both.
#[test]
fn a_table_with_a_filter_stays_unwind_safe() {
    fn assert_unwind_safe<T: UnwindSafe + RefUnwindSafe>(_: &T) {}

    assert_unwind_safe(&Table::new("legacy_customers").filter(col("code").eq("a")));
}

/// Without a group around each filter, its `or` would take the rows before the cursor again.
#[laravel::test(app = common::create)]
async fn an_or_of_a_filter_stays_inside_it_in_each_read() -> laravel::Result<()> {
    insert_customers().await?;
    let table = Table::on("app", "legacy_customers");
    let codes = || col("code").eq("a") | col("code").eq("c") | col("code").eq("f");
    let raw = || db::raw!("code = 'a' or code = 'c' or code = 'f'");
    let sources = [
        (
            "built",
            table.clone().filter(codes()),
            vec!["10", "30", "60"],
        ),
        ("raw", table.clone().filter(raw()), vec!["10", "30", "60"]),
        (
            "two filters",
            table.clone().filter(raw()).filter(col("id").gt(10)),
            vec!["30", "60"],
        ),
        (
            "no condition",
            table.filter(raw()).filter(None::<db::Condition>),
            vec!["10", "30", "60"],
        ),
    ];

    for (name, source, expected) in sources {
        let mut read = Vec::new();
        let mut cursor = None;
        loop {
            assert!(read.len() < 10, "{name}: the source never ends");
            let page = source.read(cursor.as_deref(), 1).await?;
            read.extend(
                page.records
                    .iter()
                    .map(|row| row.get("id").unwrap().to_owned()),
            );
            if page.end {
                break;
            }
            cursor = Some(page.cursor);
        }
        assert_eq!(read, expected, "{name}");
    }
    Ok(())
}

/// The columns of `legacy_changes` that hold the time of a row's last change.
const TIMES: [&str; 5] = ["seconds", "micros", "zoned", "version", "label"];

/// The values of `TIMES` at the tick `tick`. Two ticks are as near as the column tells apart.
fn at(tick: i64) -> Values {
    let start = 1_700_000_000;
    let seconds = Timestamp::from_second(start + tick).unwrap();
    let micros = Timestamp::from_microsecond(start * 1_000_000 + tick).unwrap();
    values! {
        seconds: seconds,
        micros: micros,
        zoned: micros,
        version: tick,
        label: format!("v {tick:06}"),
    }
}

/// Inserts a row of `legacy_changes` for each key, at the tick, or with no time.
async fn insert_changes(
    keys: impl IntoIterator<Item = i64>,
    tick: Option<i64>,
) -> laravel::Result<()> {
    let rows: Vec<Values> = keys
        .into_iter()
        .map(|id| {
            tick.map_or_else(Values::new, at)
                .set("id", id)
                .set("customer_id", format!("C-{id}"))
                .set("email", format!("c{id}@example.com"))
                .set("name", "Ada")
                .set("seats", "1")
        })
        .collect();
    db::table("legacy_changes").insert(rows).await?;
    Ok(())
}

/// Changes the row of each key at the tick: its seats are the tick's number.
async fn change(keys: &[i64], tick: i64) -> laravel::Result<()> {
    db::table("legacy_changes")
        .filter(col("id").is_in(keys))
        .update(at(tick).set("seats", tick.to_string()))
        .await?;
    Ok(())
}

/// The key and the seats of each record.
fn read_of(records: &[Record]) -> Vec<(i64, i64)> {
    let number = |record: &Record, name: &str| record.get(name).unwrap().parse().unwrap();
    records
        .iter()
        .map(|record| (number(record, "id"), number(record, "seats")))
        .collect()
}

/// The records of the reads after `cursor`, of `limit` records each, up to the source's end.
async fn rest(source: &Table, cursor: &str, limit: usize) -> laravel::Result<Vec<Vec<(i64, i64)>>> {
    let mut cursor = cursor.to_owned();
    let mut pages = Vec::new();
    loop {
        assert!(pages.len() < 100, "the source never ends: {cursor}");
        let read = source.read(Some(&cursor), limit).await?;
        pages.push(read_of(&read.records));
        if read.end {
            return Ok(pages);
        }
        cursor = read.cursor;
    }
}

#[laravel::test(app = common::create)]
async fn a_row_that_changes_behind_the_cursor_is_read_again_in_the_same_run() -> laravel::Result<()>
{
    insert_changes([10, 20, 30], Some(1)).await?;
    let feed = ImportFrom(Table::on("app", "legacy_changes").changed_at("micros"));
    let id = start(&feed).await?;
    let outages = outage(10, true);

    let crashed = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    outages.end();
    let before = customers().await?;
    change(&[10], 2).await?;
    insert_changes([5], Some(3)).await?;
    let report = resume(&feed, id).await?;

    assert!(crashed.is::<Outage>(), "{crashed}");
    let of = |id: i64, seats| {
        let email = format!("c{id}@example.com");
        customer("", &format!("C-{id}"), &email, seats)
    };
    assert_eq!(before, [of(10, 1), of(20, 1)]);
    assert_eq!(counts(&report), (5, 5, 0));
    assert_eq!(
        customers().await?,
        [of(10, 2), of(20, 1), of(30, 1), of(5, 1)]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn rows_that_change_in_one_tick_are_each_read_once_more_across_the_reads()
-> laravel::Result<()> {
    insert_changes(1..=7, Some(1)).await?;
    for (round, time) in (0..).zip(TIMES) {
        let tick = 10 * round;
        let source = Table::on("app", "legacy_changes").changed_at(time);
        change(&[1, 2, 3, 4, 5, 6, 7], tick).await?;

        let first = source.read(None, 4).await?;
        change(&[1, 2, 3, 4, 6], tick + 2).await?;
        change(&[7], tick + 1).await?;
        let pages = rest(&source, &first.cursor, 2).await?;

        assert_eq!(
            read_of(&first.records),
            [1, 2, 3, 4].map(|id| (id, tick)),
            "{time}"
        );
        assert_eq!(
            pages,
            [
                vec![(5, tick), (6, tick + 2)],
                vec![(7, tick + 1)],
                vec![(7, tick + 1), (1, tick + 2)],
                vec![(2, tick + 2), (3, tick + 2)],
                vec![(4, tick + 2), (6, tick + 2)],
                vec![],
            ],
            "{time}"
        );
    }
    Ok(())
}

/// A read inside the rows of one time takes them by the key alone, so it sends one statement.
#[laravel::test(app = common::create)]
async fn a_read_of_rows_that_changed_in_one_tick_sends_one_statement() -> laravel::Result<()> {
    insert_changes(1..=5, Some(2)).await?;
    let source = Table::on("app", "legacy_changes").changed_at("version");
    let sent = attempts();

    let read = source.read(Some(r#"["n2","n2","n1"]"#), 2).await?;

    assert_eq!(read_of(&read.records), [(2, 1), (3, 1)]);
    assert_eq!(
        (read.cursor.as_str(), read.end),
        (r#"["n2","n2","n3"]"#, false)
    );
    assert_eq!(sent.lock().unwrap().len(), 1);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_table_that_does_not_change_is_read_once() -> laravel::Result<()> {
    let empty = Table::on("app", "legacy_changes").changed_at("micros");
    let none = empty.read(None, 2).await?;
    assert_eq!((none.records.len(), none.end), (0, true));

    insert_changes(1..=4, Some(1)).await?;
    for time in TIMES {
        let source = Table::on("app", "legacy_changes").changed_at(time);
        let first = source.read(None, 3).await?;

        assert_eq!(read_of(&first.records), [(1, 1), (2, 1), (3, 1)], "{time}");
        assert!(!first.end, "{time}");
        assert_eq!(rest(&source, &first.cursor, 3).await?, [[(4, 1)]], "{time}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_row_without_a_time_is_read_once_and_again_when_it_gets_one() -> laravel::Result<()> {
    for time in TIMES {
        insert_changes(1..=4, None).await?;
        let source = Table::on("app", "legacy_changes").changed_at(time);

        let first = source.read(None, 2).await?;
        change(&[2], 7).await?;
        let pages = rest(&source, &first.cursor, 3).await?;

        assert_eq!(read_of(&first.records), [(1, 1), (2, 1)], "{time}");
        assert_eq!(pages, [vec![(3, 1), (4, 1)], vec![(2, 7)]], "{time}");
        db::table("legacy_changes").delete().await?;
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_reads_of_a_table_that_always_changes_end() -> laravel::Result<()> {
    insert_changes(1..=5, Some(1)).await?;
    let all = [1, 2, 3, 4, 5];
    let source = Table::on("app", "legacy_changes").changed_at("micros");
    let mut cursor = None;
    let mut read = Vec::new();
    for tick in 2..20 {
        let page = source.read(cursor.as_deref(), 2).await?;
        read.extend(read_of(&page.records));
        if page.end {
            break;
        }
        cursor = Some(page.cursor);
        change(&all, tick).await?;
    }

    assert_eq!(read, [(1, 1), (2, 1), (3, 2), (4, 2), (5, 3)]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_second_pass_reads_the_changed_rows_of_the_filter_alone() -> laravel::Result<()> {
    insert_changes(1..=5, Some(1)).await?;
    let rename = async |id: i64, name: &str| {
        db::table("legacy_changes")
            .filter(col("id").eq(id))
            .update(values! { name: name })
            .await
    };
    rename(2, "Grace").await?;
    change(&[2], 2).await?;
    for time in TIMES {
        let source = Table::on("app", "legacy_changes")
            .changed_at(time)
            .filter(col("name").eq("Ada"));

        let first = source.read(None, 2).await?;
        change(&[2], 3).await?;
        let of_others = rest(&source, &first.cursor, 3).await?;
        rename(2, "Ada").await?;
        rename(3, "Grace").await?;
        change(&[1, 2, 3], 4).await?;
        let of_the_filter = rest(&source, &first.cursor, 3).await?;

        assert_eq!(read_of(&first.records), [(1, 1), (3, 1)], "{time}");
        assert_eq!(of_others, [[(4, 1), (5, 1)]], "{time}");
        assert_eq!(
            of_the_filter,
            [vec![(4, 1), (5, 1)], vec![(1, 4), (2, 4)]],
            "{time}"
        );
        rename(2, "Grace").await?;
        rename(3, "Ada").await?;
        change(&[1, 3], 1).await?;
        change(&[2], 2).await?;
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cursor_of_a_table_without_changed_at_resumes_with_it() -> laravel::Result<()> {
    insert_changes(1..=4, Some(1)).await?;
    for (key, cursor) in [("id", "n2"), ("customer_id", "tC-2")] {
        let source = Table::on("app", "legacy_changes")
            .by(key)
            .changed_at("micros");

        let read = source.read(Some(cursor), 2).await?;
        change(&[1], 2).await?;
        let pages = rest(&source, &read.cursor, 2).await?;

        assert_eq!(read_of(&read.records), [(3, 1), (4, 1)], "{key}");
        assert_eq!(pages, [vec![], vec![(1, 2)]], "{key}");
        change(&[1], 1).await?;
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_time_that_has_no_order_stops_the_read() -> laravel::Result<()> {
    insert_changes([1], Some(1)).await?;
    db::table("legacy_changes")
        .update(values! { ratio: 1.5 })
        .await?;

    let error = Table::on("app", "legacy_changes")
        .changed_at("ratio")
        .read(None, 2)
        .await
        .expect_err("the time is a double");

    let expected = r#"the column "ratio" of the table "legacy_changes" of the connection "app" holds a value that is no timestamp, integer, or text; name a column that holds the time of each row's last change with `changed_at`"#;
    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message == expected),
        "{error}"
    );
    Ok(())
}

/// The changes between the reads come from a fixed sequence of numbers. Each row that the table
/// had when the second pass began is read as it was then, unless it changed in the second pass.
#[laravel::test(app = common::create)]
async fn random_changes_between_the_reads_lose_no_row_and_no_change() -> laravel::Result<()> {
    let mut seed = 7_u64;
    let mut below = |bound: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        i64::try_from((seed >> 33) % bound).unwrap()
    };
    let mut again = 0;
    for case in 0..60 {
        let source = Table::new("legacy_changes").changed_at(TIMES[case % 5]);
        let limit = usize::try_from(1 + below(4)).unwrap();
        let mut table: BTreeMap<i64, i64> = (1..=below(9)).map(|key| (key * 1000, 1)).collect();
        let old: Vec<i64> = table.keys().copied().collect();
        insert_changes(old.clone(), Some(1)).await?;
        let mut expected = None;
        let mut read = Vec::new();
        let mut cursor: Option<String> = None;
        for tick in 2.. {
            assert!(tick < 100, "the reads of case {case} never end");
            let page = source.read(cursor.as_deref(), limit).await?;
            assert!(page.records.len() <= limit, "case {case}");
            read.extend(read_of(&page.records));
            let parts: Vec<Value> = serde_json::from_str(&page.cursor)?;
            if page.end || parts.len() == 3 {
                expected.get_or_insert_with(|| table.clone());
            }
            if page.end {
                break;
            }
            cursor = Some(page.cursor);
            let keys: Vec<i64> = (0..below(4)).map(|_| 1000 * (1 + below(8))).collect();
            change(&keys, tick).await?;
            for key in keys.iter().filter(|key| old.contains(key)) {
                table.insert(*key, tick);
                if let Some(expected) = &mut expected {
                    expected.remove(key);
                }
            }
            if below(3) == 0 {
                let key = 1000 * below(9) + tick;
                insert_changes([key], Some(tick)).await?;
                table.insert(key, 1);
            }
        }

        again += read.len();
        let last: BTreeMap<i64, i64> = read.into_iter().collect();
        again -= last.len();
        for (key, seats) in expected.unwrap() {
            assert_eq!(last.get(&key), Some(&seats), "the row {key} of case {case}");
        }
        assert!(old.iter().all(|key| last.contains_key(key)), "case {case}");
        db::table("legacy_changes").delete().await?;
    }
    assert!(again > 50, "only {again} rows were read again");
    Ok(())
}

/// `ImportFrom`, whose feed has the version `V`.
struct Versioned<const V: u32>(Table);

impl<const V: u32> Feed for Versioned<V> {
    const NAME: &'static str = "customers";
    const VERSION: Option<u32> = Some(V);
    type Source = Table;
    type Input = CustomerInput;

    fn source(&self) -> Table {
        self.0.clone()
    }

    fn input(&self, record: &Record) -> Value {
        ImportFrom(self.0.clone()).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }
}

/// A tick that each column of `TIMES` tells apart in whole seconds, and whose labels sort.
const LONG: i64 = 1_000_000;

fn since(time: &str, overlap: Duration) -> Table {
    Table::on("app", "legacy_changes").changed_since_last_run(time, overlap)
}

/// The keys of the customers that the newest run read.
async fn read_last() -> laravel::Result<Vec<String>> {
    let (id,): (laravel::str::Uuid,) = db::table("conveyance_runs")
        .select(["id"])
        .order_by(col("started_at").desc())
        .order_by(col("id").desc())
        .first()
        .await?
        .expect("a run");
    let rows: Vec<(Value,)> = db::table("conveyance_staging")
        .select(["record"])
        .filter(col("run_id").eq(id))
        .order_by("number")
        .get()
        .await?;
    let key = |(record,): (Value,)| {
        let fields: Vec<(String, String)> = serde_json::from_value(record).unwrap();
        fields.into_iter().find(|(name, _)| name == "id").unwrap().1
    };
    Ok(rows.into_iter().map(key).collect())
}

/// A row of the last run's latest time is read again: another row can get that time after the run.
#[laravel::test(app = common::create)]
async fn a_run_reads_only_the_rows_that_changed_since_the_last_done_run() -> laravel::Result<()> {
    for time in TIMES {
        let feed = ImportFrom(since(time, Duration::ZERO));
        insert_changes(1..=4, Some(LONG)).await?;
        insert_changes([5], Some(2 * LONG)).await?;

        run(&feed).await?;
        assert_eq!(read_last().await?, ["1", "2", "3", "4", "5"], "{time}");
        change(&[4], 2 * LONG).await?;
        change(&[2], 3 * LONG).await?;
        insert_changes([0], Some(3 * LONG)).await?;
        run(&feed).await?;
        assert_eq!(read_last().await?, ["4", "5", "0", "2"], "{time}");
        run(&feed).await?;
        assert_eq!(read_last().await?, ["0", "2"], "{time}");

        db::table("legacy_changes").delete().await?;
        run(&feed).await?;
        assert_eq!(read_last().await?, [""; 0], "{time}: the table is empty");
        insert_changes([7], Some(LONG)).await?;
        insert_changes([8], Some(4 * LONG)).await?;
        run(&feed).await?;
        assert_eq!(read_last().await?, ["8"], "{time}");
        db::table("legacy_changes").delete().await?;
        db::table("conveyance_runs").delete().await?;
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_row_that_commits_late_is_read_within_the_overlap() -> laravel::Result<()> {
    for (time, second) in [("seconds", 1), ("micros", LONG), ("zoned", LONG)] {
        let feed = ImportFrom(since(time, Duration::from_mins(5)));
        insert_changes([1], Some(1_000 * second + second / 2)).await?;
        run(&feed).await?;

        insert_changes([2], Some(700 * second)).await?;
        insert_changes([3], Some(700 * second - 1)).await?;
        run(&feed).await?;

        assert_eq!(read_last().await?, ["2", "1"], "{time}");
        db::table("legacy_changes").delete().await?;
        db::table("conveyance_runs").delete().await?;
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_time_in_the_future_does_not_hold_the_next_runs() -> laravel::Result<()> {
    let feed = ImportFrom(since("seconds", Duration::from_mins(5)));
    insert_changes([1, 2], Some(1)).await?;
    insert_changes([3], Some(2_000_000_000)).await?;
    for _ in 0..2 {
        run(&feed).await?;
        db::table("legacy_changes")
            .filter(col("id").eq(1))
            .update(values! { seconds: laravel::now().timestamp() })
            .await?;
        run(&feed).await?;

        assert_eq!(read_last().await?, ["1", "3"]);
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_that_did_not_end_moves_nothing_for_the_next_one() -> laravel::Result<()> {
    let feed = ImportFrom(since("version", Duration::ZERO));
    insert_changes(1..=6, Some(1)).await?;
    run(&feed).await?;
    change(&[2, 3, 4], 2).await?;
    let stopped = start(&feed).await?;
    // The claim's three statements, the last done run, the latest time, the read, and the four of
    // the first batch's staging and its rows.
    let outages = outage(10, true);
    let error = resume(&feed, stopped).await.expect_err("the outage");
    outages.end();
    assert!(error.is::<Outage>(), "{error}");
    let (fetched,): (i64,) = db::table("conveyance_runs")
        .select(["fetched"])
        .filter(col("id").eq(stopped))
        .first()
        .await?
        .expect("the run");
    assert_eq!(fetched, 2, "the run stopped after its first read");
    change(&[5], 3).await?;

    let next = run(&feed).await?;
    let resumed = resume(&feed, stopped).await?;

    assert_eq!(
        next.read, 6,
        "each row of the last done run's time, or later"
    );
    assert_eq!(resumed.attempts, 2);
    let cancelled = start(&feed).await?;
    cancel::<ImportFrom>(cancelled).await?;
    change(&[6], 4).await?;
    run(&feed).await?;
    assert_eq!(read_last().await?, ["5", "6"]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_without_a_done_run_to_go_on_from_reads_the_whole_table() -> laravel::Result<()> {
    let table = || Table::on("app", "legacy_changes");
    let changes = || since("version", Duration::ZERO);
    let all = ["1", "2", "3", "4"];
    let last = ["4"];
    insert_changes(1..=3, Some(1)).await?;
    insert_changes([4], Some(2)).await?;

    run(&ImportFrom(table())).await?;
    run(&ImportFrom(changes())).await?;
    assert_eq!(read_last().await?, all, "the last run had no times");
    run(&ImportFrom(changes())).await?;
    assert_eq!(read_last().await?, last);
    run(&ImportFrom(changes().changed_at("version"))).await?;
    assert_eq!(read_last().await?, all, "a run of the whole table");
    run(&ImportFrom(changes())).await?;
    assert_eq!(read_last().await?, last, "after a run of the whole table");

    run(&Versioned::<1>(changes())).await?;
    assert_eq!(read_last().await?, all, "the first version");
    run(&Versioned::<1>(changes())).await?;
    assert_eq!(read_last().await?, last);
    run(&Versioned::<2>(changes())).await?;
    assert_eq!(read_last().await?, all, "the next version");

    forget_runs::<ImportFrom>(Duration::ZERO).await?;
    run(&ImportFrom(changes())).await?;
    assert_eq!(read_last().await?, all, "the runs are gone");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_changed_source_goes_on_from_the_last_run_too() -> laravel::Result<()> {
    insert_changes(1..=3, Some(1)).await?;
    insert_changes([4], Some(2)).await?;
    let source = since("version", Duration::ZERO).map(|record| record);

    assert!(source.continues());
    let next = source.after_run(r#"["n2","n4"]"#, laravel::now().timestamp())?;

    assert_eq!(next.as_deref(), Some(r#"["n2"]"#));
    let whole = Table::on("app", "legacy_changes").map(|record| record);
    assert!(!whole.continues());
    let text = Csv::text(CUSTOMERS);
    assert!(!text.continues());
    let next = text.after_run("9/9", laravel::now().timestamp())?;
    assert_eq!(next.as_deref(), Some("9/9"), "the default goes on");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_time_that_is_no_timestamp_takes_no_overlap() -> laravel::Result<()> {
    insert_changes([1], Some(1)).await?;
    for (time, shown) in [("version", "1"), ("label", "v 000001")] {
        let error = run(&ImportFrom(since(time, Duration::from_secs(1))))
            .await
            .expect_err("a second of no timestamp");

        let expected = format!(
            "the time \"{shown}\" of the table \"legacy_changes\" of the connection \"app\" is no \
             timestamp such as 2026-12-24T10:00:00, so it has no overlap; give \
             `changed_since_last_run` an overlap of `Duration::ZERO`"
        );
        assert!(
            matches!(conveyance(&error), Error::Unreadable { record: 0, message } if *message == expected),
            "{error}"
        );
    }
    Ok(())
}

/// Rows change between the runs and between the reads of a run, by a fixed sequence of numbers.
/// Then a last run reads what is left, and the copy is the table.
#[laravel::test(app = common::create)]
async fn random_changes_between_the_runs_lose_no_change() -> laravel::Result<()> {
    let first = 10 * LONG;
    let mut seed = 11_u64;
    let mut below = |bound: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        i64::try_from((seed >> 33) % bound).unwrap()
    };
    let (mut read, mut whole) = (0, 0);
    for case in 0..60 {
        let source = since(TIMES[case % 5], Duration::ZERO);
        let limit = usize::try_from(1 + below(4)).unwrap();
        let mut table: BTreeMap<i64, i64> = (1..=20).map(|key| (key, 1)).collect();
        insert_changes(1..=20, Some(first)).await?;
        let mut copy = BTreeMap::new();
        let mut last: Option<String> = None;
        let mut tick = first;
        for round in 0..6 {
            let mut cursor = match &last {
                Some(last) => source.after_run(last, laravel::now().timestamp())?,
                None => None,
            };
            for pages in 0.. {
                assert!(pages < 1000, "case {case}: the source never ends");
                let page = source.read(cursor.as_deref(), limit).await?;
                read += page.records.len();
                copy.extend(read_of(&page.records));
                // The last run has no change during it, so that it reads each change before it.
                if round < 5 && below(3) == 0 {
                    tick += LONG * below(2);
                    let key = 1 + below(20);
                    let time = at(tick).set("seats", tick.to_string());
                    db::table("legacy_changes")
                        .filter(col("id").eq(key))
                        .update(time)
                        .await?;
                    table.insert(key, tick);
                }
                cursor = Some(page.cursor);
                if page.end {
                    break;
                }
            }
            whole += table.len();
            last = cursor;
        }

        assert_eq!(copy, table, "case {case}");
        db::table("legacy_changes").delete().await?;
    }
    assert!(read * 2 < whole, "{read} rows read, of {whole} in the runs");
    Ok(())
}
