//! A run of a feed whose source is a REST API, which a fake of `laravel::http::client` answers.
//! The program has no tenancy package.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::*;
use laravel::db::{self, col};
use laravel::http::client::{self, HttpFake, Request};
use redhaven_conveyance::{Batch, Error, Feed, Record, Rest, Source, resume, run, start};
use serde_json::{Value, json};

const API: &str = "https://api.example.com";
const PAGE: usize = 4;

/// The customers of `CUSTOMERS`, each a JSON object of its fields.
fn objects() -> Vec<Value> {
    let mut lines = CUSTOMERS.lines();
    let names: Vec<&str> = lines.next().unwrap().split(',').collect();
    lines
        .map(|line| {
            let fields = names
                .iter()
                .zip(line.split(','))
                .map(|(name, value)| ((*name).to_owned(), Value::String(value.to_owned())));
            Value::Object(fields.collect())
        })
        .collect()
}

/// The page `page`, from 1, of the customers.
fn page(page: usize) -> Vec<Value> {
    objects()
        .into_iter()
        .skip((page - 1) * PAGE)
        .take(PAGE)
        .collect()
}

fn query<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    let (_, query) = request.url().split_once('?')?;
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
}

/// An API with the customers in pages of four, in three ways: `/linked` names the next page by
/// its `Link` header, `/numbered` by a page number, and `/cursored` by a cursor of its body. It
/// fails the request of the second page while `failures` is above 0, and counts down.
fn api(failures: &Arc<AtomicUsize>) -> HttpFake {
    let failures = Arc::clone(failures);
    client::fake()
        .prevent_stray_requests()
        .with("api.example.com/*", move |request: &Request| {
            let path = request.url().split('?').next().unwrap();
            let number = match path.rsplit('/').next().unwrap() {
                "linked" => query(request, "after").map_or(1, |_| 2),
                "numbered" => query(request, "page").map_or(1, |page| page.parse().unwrap()),
                _ => query(request, "cursor").map_or(1, |_| 2),
            };
            if number == 2
                && failures
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok()
            {
                return client::response().status(503);
            }
            let records = page(number);
            match path.rsplit('/').next().unwrap() {
                "linked" if number == 1 => client::response()
                    .header("link", r#"</linked?after=C-4>; rel="next""#)
                    .json(records),
                "linked" => client::response().json(records),
                "numbered" => client::response().json(json!({ "data": records })),
                _ => client::response().json(json!({
                    "data": records,
                    "meta": { "next_cursor": if number == 1 { "c2" } else { "" } },
                })),
            }
        })
}

fn linked() -> Rest {
    Rest::new(client::get(format!("{API}/linked")).token("the token"))
}

fn numbered() -> Rest {
    Rest::new(client::get(format!("{API}/numbered")))
        .records("/data")
        .page_number("page")
}

fn cursored() -> Rest {
    Rest::new(client::get(format!("{API}/cursored")))
        .records("/data")
        .page_cursor("cursor", "/meta/next_cursor")
}

/// The customers of an API, in batches of two.
struct ImportFrom {
    source: Rest,
}

impl Feed for ImportFrom {
    const NAME: &'static str = "customers";
    type Source = Rest;
    type Input = CustomerInput;

    fn source(&self) -> Rest {
        self.source.clone()
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_run_reads_each_page_of_an_api() -> laravel::Result<()> {
    let failures = Arc::new(AtomicUsize::new(0));
    let http = api(&failures);

    for (tenant_id, source) in [
        ("linked", linked()),
        ("numbered", numbered()),
        ("cursored", cursored()),
    ] {
        let report = within(tenant(tenant_id), run(&ImportFrom { source })).await?;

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
    let urls: Vec<String> = http.sent().iter().map(|r| r.url().to_owned()).collect();
    assert_eq!(
        urls,
        [
            format!("{API}/linked"),
            format!("{API}/linked?after=C-4"),
            format!("{API}/numbered"),
            format!("{API}/numbered?page=2"),
            format!("{API}/numbered?page=3"),
            format!("{API}/cursored"),
            format!("{API}/cursored?cursor=c2"),
        ]
    );
    http.assert_sent(|request| {
        request.url().ends_with("?after=C-4")
            && request.has_header("authorization", "Bearer the token")
    });
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_next_link_gets_the_query_parameters_of_the_request_that_it_lacks() -> laravel::Result<()>
{
    let http =
        client::fake()
            .prevent_stray_requests()
            .with("api.example.com/*", |request: &Request| {
                match query(request, "after") {
                    None => client::response()
                        .header(
                            "link",
                            r#"<https://api.example.com/items?tag=a%20b&per_page=2&tag=c&after=1>; rel="next""#,
                        )
                        .json(json!([{ "id": "1" }])),
                    Some(_) => client::response().json(json!([{ "id": "2" }])),
                }
            });
    let source = Rest::new(client::get(format!("{API}/items")).query([
        ("per_page", "2"),
        ("tag", "a b"),
        ("tag", "c"),
        ("fields", "id"),
    ]));

    let first = source.read(None, 2).await?;
    let second = source.read(Some(&first.cursor), 2).await?;

    assert_eq!(second.records[0].get("id"), Some("2"));
    let urls: Vec<String> = http.sent().iter().map(|r| r.url().to_owned()).collect();
    assert_eq!(
        urls,
        [
            format!("{API}/items?per_page=2&tag=a+b&tag=c&fields=id"),
            format!("{API}/items?after=1&per_page=2&tag=a+b&tag=c&fields=id"),
        ]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_next_link_changes_a_parameter_of_the_url_and_not_of_the_query() -> laravel::Result<()> {
    let http =
        client::fake()
            .prevent_stray_requests()
            .with("api.example.com/*", |request: &Request| {
                match query(request, "offset") {
                    Some("0") => client::response()
                        .header("link", r#"</items?limit=1&offset=1>; rel="next""#)
                        .json(json!([{ "id": "1" }])),
                    _ => client::response().json(json!([{ "id": "2" }])),
                }
            });
    let in_the_query =
        Rest::new(client::get(format!("{API}/items")).query([("limit", 1), ("offset", 0)]));
    let in_the_url = Rest::new(client::get(format!("{API}/items?offset=0")).query([("limit", 1)]));

    let first = in_the_query.read(None, 2).await?;
    let error = in_the_query
        .read(Some(&first.cursor), 2)
        .await
        .expect_err("the request would send two offsets");
    let second = in_the_url.read(Some(&first.cursor), 2).await?;

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message == "the \
            `Link` header names a next page of https://api.example.com/items with other values of \
            the query parameter `offset` than the request's `query`; give `offset` in the URL of \
            the request, not in its `query`"),
        "{error}"
    );
    assert_eq!(second.records[0].get("id"), Some("2"));
    let urls: Vec<String> = http.sent().iter().map(|r| r.url().to_owned()).collect();
    assert_eq!(
        urls,
        [
            format!("{API}/items?limit=1&offset=0"),
            format!("{API}/items?offset=1&limit=1"),
        ]
    );
    Ok(())
}

/// The URLs of the requests of each read of `source`, up to its end.
async fn urls_of(source: &Rest) -> laravel::Result<Vec<String>> {
    let http =
        client::fake()
            .prevent_stray_requests()
            .with("api.example.com/*", |request: &Request| {
                let last = ["page=2", "at=c2"]
                    .iter()
                    .any(|last| request.url().contains(last));
                let records = if last {
                    json!([])
                } else {
                    json!([{ "id": "1" }])
                };
                let next = match query(request, "at") {
                    Some("*") => "c1",
                    Some("c1") => "c2",
                    _ => "",
                };
                client::response().json(json!({ "data": records, "next": next }))
            });
    let mut cursor = None;
    loop {
        assert!(http.sent().len() < 9, "the source never ends: {cursor:?}");
        let read = source.read(cursor.as_deref(), 2).await?;
        if read.end {
            return Ok(http.sent().iter().map(|r| r.url().to_owned()).collect());
        }
        cursor = Some(read.cursor);
    }
}

#[laravel::test(app = common::create)]
async fn the_url_of_the_request_gives_the_first_page() -> laravel::Result<()> {
    let request = |query: &str| {
        client::get(format!("{API}/items{query}")).query([("limit", "1"), ("tag", "a b")])
    };
    let numbered = |query| {
        Rest::new(request(query))
            .records("/data")
            .page_number("page")
    };
    let own = "limit=1&tag=a+b";

    let from_0 = urls_of(&numbered("?page=0&tag=c%20d&&page=0")).await?;
    let from_1 = urls_of(&numbered("?page=1")).await?;
    let unnamed = urls_of(&numbered("?pages=7")).await?;
    let cursored = Rest::new(request("?at=*&sort=id"))
        .records("/data")
        .page_cursor("at", "/next");
    let from_a_star = urls_of(&cursored).await?;

    assert_eq!(
        from_0,
        [
            format!("{API}/items?page=0&tag=c%20d&&page=0&{own}"),
            format!("{API}/items?tag=c%20d&{own}&page=1"),
            format!("{API}/items?tag=c%20d&{own}&page=2"),
        ]
    );
    assert_eq!(
        from_1,
        [
            format!("{API}/items?page=1&{own}"),
            format!("{API}/items?{own}&page=2"),
        ]
    );
    assert_eq!(
        unnamed,
        [
            format!("{API}/items?pages=7&{own}"),
            format!("{API}/items?pages=7&{own}&page=2"),
        ]
    );
    assert_eq!(
        from_a_star,
        [
            format!("{API}/items?at=*&sort=id&{own}"),
            format!("{API}/items?sort=id&{own}&at=c1"),
            format!("{API}/items?sort=id&{own}&at=c2"),
        ]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_page_parameter_in_the_query_stops_the_first_read_before_its_request()
-> laravel::Result<()> {
    let http = client::fake().with("api.example.com/*", client::response().json(json!([])));
    let request = client::get(format!("{API}/items?key=secret")).query([("page", 1)]);
    let sources = [
        Rest::new(request.clone()).page_number("page"),
        Rest::new(request).page_cursor("page", "/next"),
    ];

    for source in sources {
        for cursor in [None, Some("0 2")] {
            let error = source
                .read(cursor, 2)
                .await
                .expect_err("the next request would send two pages");

            assert!(
                matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message == "the \
                    request of https://api.example.com/items has the parameter `page` of its page \
                    in its `query`, so the request for the next page would have it twice; give the \
                    first `page` in the URL of the request, not in its `query`"),
                "{error}"
            );
        }
    }
    assert!(http.sent().is_empty());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_first_page_that_is_no_number_stops_the_read() -> laravel::Result<()> {
    let _http = client::fake().with(
        "api.example.com/*",
        client::response().json(json!([{ "id": "1" }])),
    );
    let source = Rest::new(client::get(format!("{API}/items?page=first"))).page_number("page");

    let error = source
        .read(None, 2)
        .await
        .expect_err("no number comes after the first page");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message == "the URL \
            of the request gives the parameter `page` of its page the value \"first\", which isn't \
            a page number"),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_failed_request_stops_the_run_and_a_resume_reads_the_same_page() -> laravel::Result<()> {
    let failures = Arc::new(AtomicUsize::new(1));
    let http = api(&failures);
    let feed = ImportFrom { source: cursored() };
    let id = start(&feed).await?;

    let stopped = resume(&feed, id)
        .await
        .expect_err("the API fails the request of the second page");
    let report = resume(&feed, id).await?;

    assert!(stopped.to_string().contains("503"), "{stopped}");
    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(
        rows_of("").await?,
        (expected_customers(""), expected_quarantine(""))
    );
    let second: Vec<Request> = http
        .sent()
        .into_iter()
        .filter(|request| request.url().ends_with("?cursor=c2"))
        .collect();
    assert_eq!(
        second.len(),
        2,
        "the failed request and the one of the resume"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_crash_between_pages_resumes_at_the_next_page() -> laravel::Result<()> {
    let failures = Arc::new(AtomicUsize::new(0));
    let http = api(&failures);
    let feed = ImportFrom { source: numbered() };
    let id = start(&feed).await?;
    let outages = outage(11, true);

    let crashed = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after the first page");
    outages.end();
    let (cursor,): (Option<String>,) = db::table("conveyance_runs")
        .select(["cursor"])
        .filter(col("id").eq(id))
        .first()
        .await?
        .unwrap();
    let before = http.sent().len();
    let report = resume(&feed, id).await?;

    assert!(crashed.is::<Outage>(), "{crashed}");
    assert_eq!(cursor.as_deref(), Some("0 2"));
    assert_eq!(
        http.sent()
            .iter()
            .skip(before)
            .map(|request| request.url().to_owned())
            .collect::<Vec<_>>(),
        [
            format!("{API}/numbered?page=2"),
            format!("{API}/numbered?page=3")
        ]
    );
    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(
        rows_of("").await?,
        (expected_customers(""), expected_quarantine(""))
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_page_that_lost_records_read_before_stops_the_read() -> laravel::Result<()> {
    let _http = client::fake().with("api.example.com/*", json!([{ "id": "1" }]));

    let error = linked()
        .read(Some("3 "), 2)
        .await
        .expect_err("the page has one record");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { change } if change == "its page had 3 records or more, and has 1 records"),
        "{error}"
    );
    Ok(())
}

/// An API of `total` records, one on a page, whose page 3 is empty.
fn counted(total: &Arc<AtomicUsize>) -> HttpFake {
    let total = Arc::clone(total);
    client::fake().with("api.example.com/*", move |request: &Request| {
        let records = match query(request, "page") {
            Some("3") => json!([]),
            page => json!([{ "id": page.unwrap_or("1") }]),
        };
        client::response().json(json!({ "data": records, "total": total.load(Ordering::Relaxed) }))
    })
}

#[laravel::test(app = common::create)]
async fn a_page_with_another_total_stops_the_read() -> laravel::Result<()> {
    let total = Arc::new(AtomicUsize::new(2));
    let _http = counted(&total);
    let source = numbered().total("/total");

    let first = source.read(None, 2).await?;
    let second = source.read(Some(&first.cursor), 2).await?;
    let end = source.clone().read(Some(&second.cursor), 2).await?;
    total.store(3, Ordering::Relaxed);
    let error = source
        .read(Some(&first.cursor), 2)
        .await
        .expect_err("the API counts another record");
    let of_an_older_run = source.read(Some("0 2"), 2).await?;
    let without_a_total = numbered().read(Some(&first.cursor), 2).await?;

    assert_eq!(first.cursor, "0/2 2");
    assert_eq!(second.cursor, "0/2 3");
    assert_eq!((end.cursor.as_str(), end.end), ("0/2 3", true));
    assert!(
        matches!(conveyance(&error), Error::SourceChanged { change } if change == "its API counted 2 records, and counts 3 now"),
        "{error}"
    );
    assert_eq!(of_an_older_run.cursor, "0/3 3");
    assert_eq!(without_a_total.cursor, "0 3");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_response_without_records_stops_the_read_and_names_the_url() -> laravel::Result<()> {
    let _http = client::fake()
        .with("api.example.com/html*", "<html>")
        .with("api.example.com/empty*", json!({ "items": [] }))
        .with("api.example.com/numbers*", json!({ "data": [1] }))
        .with("api.example.com/uncounted*", json!({ "data": [] }))
        .with(
            "api.example.com/broken*",
            client::response()
                .header("link", r#"<http://[::1>; rel="next""#)
                .json(json!([])),
        );
    let read = async |path: &str| {
        let source = Rest::new(client::get(format!("{API}/{path}?key=secret"))).records("/data");
        let source = match path {
            "broken" => source.records(""),
            "uncounted" => source.total("/total"),
            _ => source,
        };
        match source.read(None, 2).await {
            Ok(records) => panic!("{path}: {records:?}"),
            Err(error) => match conveyance(&error) {
                Error::Unreadable { record: 0, message } => message.clone(),
                other => panic!("{path}: {other}"),
            },
        }
    };

    assert!(
        read("html")
            .await
            .starts_with(&format!("the response of {API}/html isn't JSON: "))
    );
    assert_eq!(
        read("empty").await,
        format!(r#"the response of {API}/empty has no array of records at "/data""#)
    );
    assert_eq!(
        read("numbers").await,
        format!("the record 1 of the response of {API}/numbers isn't a JSON object")
    );
    assert_eq!(
        read("uncounted").await,
        format!(
            r#"the response of {API}/uncounted has no whole number at "/total", its total of records"#
        )
    );
    assert!(read("broken").await.starts_with(&format!(
        r#"the `Link` header of {API}/broken names the next page "http://[::1", which isn't a URL: "#
    )));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cursor_that_the_source_did_not_write_stops_the_read() -> laravel::Result<()> {
    let _http = client::fake().with("api.example.com/*", json!({ "data": [{ "id": "1" }] }));

    for (source, cursor) in [
        (linked(), "2"),
        (linked(), "x page"),
        (linked(), "0/x page"),
        (numbered(), "0 two"),
        (numbered(), "0 18446744073709551615"),
    ] {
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
async fn a_read_from_a_record_read_before_fetches_the_page_again() -> laravel::Result<()> {
    let failures = Arc::new(AtomicUsize::new(0));
    let http = api(&failures);
    let source = numbered();

    let first = source.read(None, 2).await?;
    let again = source.read(None, 2).await?;
    let skipped = source.read(Some("3 "), 2).await?;

    assert_eq!(first.records[0].get("Customer ID"), Some("C-1"));
    assert_eq!(again.records[0].get("Customer ID"), Some("C-1"));
    assert_eq!(skipped.records[0].get("Customer ID"), Some("C-4"));
    assert_eq!(http.sent().len(), 2);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_read_keeps_its_place_in_a_page() -> laravel::Result<()> {
    let failures = Arc::new(AtomicUsize::new(0));
    let _http = api(&failures);
    let source = numbered();

    let first = source.read(None, 3).await?;
    let second = source.read(Some(&first.cursor), 3).await?;
    let last = source.read(Some("2 2"), 3).await?;

    assert_eq!(
        (first.records.len(), first.cursor.as_str(), first.end),
        (3, "3 ", false)
    );
    assert_eq!(
        (second.records.len(), second.cursor.as_str(), second.end),
        (1, "0 2", false)
    );
    assert_eq!(second.records[0].get("Customer ID"), Some("C-4"));
    assert_eq!(
        (last.records.len(), last.cursor.as_str(), last.end),
        (0, "0 3", false)
    );
    Ok(())
}
