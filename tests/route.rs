//! The routes of a feed's runs, which an application turns on with `StatusRoute`. The program
//! has no tenancy package, so a request outside a tenant has the runs of no tenant.

mod common;

use common::*;
use laravel::http::{Next, Request, Response, middleware};
use laravel::testing::prelude::*;
use redhaven_conveyance::{Status, StatusRoute, resume, run, start, status};
use serde_json::{Value, json};

/// The application's own check of who may read runs.
#[middleware]
async fn needs_token(request: Request, next: Next) -> laravel::Result<Response> {
    laravel::abort_unless(request.header("x-token") == Some("secret"), 403)?;
    Ok(next.run(request).await)
}

/// An application with the routes at `/api/imports/runs`, behind `needs_token`.
fn with_the_route() -> Application {
    configure()
        .with_providers(|providers| {
            providers.add(StatusRoute::<ImportCustomers>::at("/imports", needs_token));
        })
        .refresh_database()
        .create()
}

fn path(run: impl std::fmt::Display) -> String {
    format!("/api/imports/runs/{run}")
}

/// The JSON of a run's status, field by field.
fn json_of(status: &Status, name: &str) -> Value {
    json!({
        "status": name,
        "run": status.report.run.to_string(),
        "read": status.report.read,
        "written": status.report.written,
        "rejected": status.report.rejected,
        "attempts": status.report.attempts,
        "started_at": status.started_at.to_string(),
        "updated_at": status.updated_at.to_string(),
        "finished_at": status.finished_at.map(|time| time.to_string()),
    })
}

#[laravel::test(app = with_the_route)]
async fn the_route_answers_with_the_json_of_the_run_s_status(
    app: Application,
) -> laravel::Result<()> {
    let report = run(&ImportCustomers::of(CUSTOMERS)).await?;
    let done = status::<ImportCustomers>(report.run)
        .await?
        .expect("the run");

    let body: Value = app
        .get(path(report.run))
        .header("x-token", "secret")
        .await
        .assert_ok()
        .json();

    assert_eq!(body, json_of(&done, "done"));
    assert_eq!(
        body,
        json!({
            "status": "done",
            "run": report.run.to_string(),
            "read": 6,
            "written": 3,
            "rejected": 3,
            "attempts": 1,
            "started_at": body["started_at"],
            "updated_at": body["updated_at"],
            "finished_at": body["updated_at"],
        })
    );
    let started = body["started_at"].as_str().expect("a time");
    assert!(
        started.len() >= 20 && started.ends_with('Z') && started.as_bytes()[10] == b'T',
        "{started}"
    );
    Ok(())
}

/// The customers' import, whose write fails with a message that quotes a record.
struct QuotesARecord;

impl redhaven_conveyance::Feed for QuotesARecord {
    const NAME: &'static str = "customers";
    type Source = redhaven_conveyance::Csv;
    type Input = CustomerInput;

    fn source(&self) -> redhaven_conveyance::Csv {
        redhaven_conveyance::Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &redhaven_conveyance::Record) -> Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    fn write(
        &self,
        rows: Vec<CustomerInput>,
        _: &redhaven_conveyance::Batch,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        std::future::ready(Err(laravel::abort_with(
            500,
            format!("duplicate key: {}", rows[0].email),
        )))
    }
}

#[laravel::test(app = with_the_route)]
async fn the_json_of_a_failed_run_leaves_its_error_out(app: Application) -> laravel::Result<()> {
    let feed = QuotesARecord;
    let id = start(&feed).await?;
    let _ = resume(&feed, id).await.expect_err("the write fails");
    let failed = status::<QuotesARecord>(id).await?.expect("the run");
    assert!(
        failed
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("ada@example.com"),
        "{failed:?}"
    );

    let response = app.get(path(id)).header("x-token", "secret").await;

    let body: Value = response.assert_ok().json();
    assert_eq!(body, json_of(&failed, "failed"));
    assert!(!body.to_string().contains("ada@example.com"), "{body}");
    Ok(())
}

#[laravel::test(app = with_the_route)]
async fn the_route_needs_the_application_s_middleware(app: Application) -> laravel::Result<()> {
    let id = start(&ImportCustomers::of(CUSTOMERS)).await?;

    app.get(path(id)).await.assert_status(403);
    app.get(path(id))
        .header("x-token", "wrong")
        .await
        .assert_status(403);
    let body: Value = app
        .get(path(id))
        .header("x-token", "secret")
        .await
        .assert_ok()
        .json();
    assert_eq!(body["status"], "pending");
    Ok(())
}

#[laravel::test(app = with_the_route)]
async fn a_run_of_another_tenant_or_an_unknown_id_is_a_404(
    app: Application,
) -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let theirs = within(tenant("acme"), start(&feed)).await?;

    for id in [theirs, laravel::str::uuid7()] {
        app.get(path(id))
            .header("x-token", "secret")
            .await
            .assert_status(404);
    }
    app.get(path("not-an-id"))
        .header("x-token", "secret")
        .await
        .assert_status(404);
    Ok(())
}

const LIST: &str = "/api/imports/runs";

#[laravel::test(app = with_the_route)]
async fn the_list_answers_with_the_json_of_each_run_from_the_newest_without_its_error(
    app: Application,
) -> laravel::Result<()> {
    let empty: Value = app
        .get(LIST)
        .header("x-token", "secret")
        .await
        .assert_ok()
        .json();
    app.freeze_time();
    let done = run(&ImportCustomers::of(CUSTOMERS)).await?.run;
    app.travel(std::time::Duration::from_secs(60));
    let failed = start(&QuotesARecord).await?;
    let _ = resume(&QuotesARecord, failed)
        .await
        .expect_err("the write fails");
    within(tenant("acme"), start(&ImportCustomers::of(CUSTOMERS))).await?;
    let done = status::<ImportCustomers>(done).await?.expect("the run");
    let failed = status::<ImportCustomers>(failed).await?.expect("the run");
    let (done, failed) = (json_of(&done, "done"), json_of(&failed, "failed"));

    assert_eq!(empty, json!({ "runs": [], "next": null }));
    for (query, runs) in [
        ("", json!([failed, done])),
        ("?state=failed", json!([failed])),
        ("?state=running", json!([])),
        ("?unchanged_for=60", json!([done])),
        ("?unchanged_for=60&state=failed", json!([])),
        ("?unchanged_for=18446744073709551615", json!([])),
    ] {
        let body: Value = app
            .get(format!("{LIST}{query}"))
            .header("x-token", "secret")
            .await
            .assert_ok()
            .json();
        assert_eq!(body, json!({ "runs": runs, "next": null }), "{query}");
        assert!(!body.to_string().contains("ada@example.com"), "{body}");
    }
    Ok(())
}

#[laravel::test(app = with_the_route)]
async fn the_next_of_a_page_goes_into_the_url_of_the_page_after_it(
    app: Application,
) -> laravel::Result<()> {
    let mut left = std::collections::BTreeSet::new();
    for _ in 0..51 {
        left.insert(start(&ImportCustomers::of(CUSTOMERS)).await?.to_string());
    }
    let mut path = LIST.to_owned();

    for length in [50, 1] {
        let body: Value = app
            .get(&path)
            .header("x-token", "secret")
            .await
            .assert_ok()
            .json();
        let runs = body["runs"].as_array().expect("the runs");
        assert_eq!(runs.len(), length);
        for run in runs {
            assert!(left.remove(run["run"].as_str().expect("an ID")), "{run}");
        }
        assert_eq!(body["next"].is_string(), length == 50);
        path = format!("{LIST}?after={}", body["next"].as_str().unwrap_or_default());
    }

    assert!(left.is_empty(), "{left:?}");
    Ok(())
}

#[laravel::test(app = with_the_route)]
async fn the_list_needs_the_application_s_middleware(app: Application) -> laravel::Result<()> {
    app.get(LIST).await.assert_status(403);
    app.get(format!("{LIST}?state=broken"))
        .header("x-token", "wrong")
        .await
        .assert_status(403);
    Ok(())
}

#[laravel::test(app = with_the_route)]
async fn a_value_of_the_list_s_query_that_it_can_t_read_is_a_422(
    app: Application,
) -> laravel::Result<()> {
    for query in [
        "state=broken",
        "state=Failed",
        "state=",
        "state=done&state=failed",
        "unchanged_for=soon",
        "unchanged_for=-1",
        "unchanged_for=1.5",
        "unchanged_for=18446744073709551616",
        "after=",
        "after=1",
        "after=%27%20or%201%3D1",
        "after=9223372036854775807-019b4f3e-7a10-7c3e-9d2a-5b6c7d8e9f01",
    ] {
        app.get(format!("{LIST}?{query}"))
            .header("x-token", "secret")
            .await
            .assert_status(422);
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_the_provider_there_is_no_route(app: Application) -> laravel::Result<()> {
    let id = start(&ImportCustomers::of(CUSTOMERS)).await?;

    for path in [path(id), LIST.to_owned()] {
        app.get(path)
            .header("x-token", "secret")
            .await
            .assert_status(404);
    }
    Ok(())
}
