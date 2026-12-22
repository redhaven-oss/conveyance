//! A request starts a run of the customers' import, and the application's job resumes it. The
//! run's status answers at `/api/imports/runs/{run}`, the route of Conveyance's `StatusRoute`,
//! with the imports' token, and its quarantine at `/api/imports/{run}/quarantine`.

use app::jobs::ResumeImport;
use laravel::db;
use laravel::queue;
use laravel::testing::prelude::*;
use serde_json::{Value, json};

#[laravel::test]
async fn a_request_starts_an_import_and_its_job_runs_it(app: Application) -> laravel::Result<()> {
    let queue = queue::fake();

    let started = app
        .post("/api/imports")
        .json(json!({ "file": "customers.csv" }))
        .await;

    let body: Value = started.assert_status(202).json();
    let run = body["run"].as_str().expect("the run's ID").to_owned();
    queue.assert_pushed_times::<ResumeImport>(1);
    let pending: Value = app
        .get(format!("/api/imports/runs/{run}"))
        .header("authorization", "Bearer test-token")
        .await
        .assert_ok()
        .json();
    assert_eq!(pending["status"], "pending");

    for job in queue.pushed::<ResumeImport>() {
        app.job(job.job().clone()).await.assert_succeeded();
    }

    let done: Value = app
        .get(format!("/api/imports/runs/{run}"))
        .header("authorization", "Bearer test-token")
        .await
        .assert_ok()
        .json();
    assert_eq!(done["status"], "done");
    assert_eq!(
        (
            &done["read"],
            &done["written"],
            &done["rejected"],
            &done["attempts"]
        ),
        (&json!(6), &json!(3), &json!(3), &json!(1))
    );
    let customers: Vec<(String, String, i64)> = db::table("customers")
        .select(["external_id", "email", "seats"])
        .order_by("external_id")
        .get()
        .await?;
    assert_eq!(
        customers,
        [
            ("C-1".to_owned(), "ada@analytical.example".to_owned(), 14),
            ("C-2".to_owned(), "grace@example.com".to_owned(), 3),
        ]
    );
    let quarantine: Value = app
        .get(format!("/api/imports/{run}/quarantine"))
        .await
        .assert_ok()
        .json();
    let records = quarantine["records"].as_array().expect("the records");
    let numbers: Vec<&Value> = records.iter().map(|record| &record["number"]).collect();
    assert_eq!(numbers, [&json!(3), &json!(4), &json!(5)]);
    assert!(records[0]["errors"]["email"].is_array(), "{records:?}");
    Ok(())
}

#[laravel::test]
async fn the_command_runs_an_import_to_its_end(app: Application) -> laravel::Result<()> {
    let path = format!(
        "{}/storage/imports/customers.csv",
        env!("CARGO_MANIFEST_DIR")
    );

    app.command(&format!("customers:import {path}"))
        .await
        .assert_successful()
        .assert_error_output_contains("6 records, 3 written, 3 in the quarantine.");

    let runs: Vec<(String,)> = db::table("conveyance_runs")
        .select(["status"])
        .get()
        .await?;
    assert_eq!(runs, [("done".to_owned(),)]);
    Ok(())
}

#[laravel::test]
async fn an_unknown_run_is_404_and_a_path_outside_the_imports_is_422(app: Application) {
    let id = laravel::str::uuid7();

    app.get(format!("/api/imports/runs/{id}"))
        .header("authorization", "Bearer test-token")
        .await
        .assert_status(404);
    app.post("/api/imports")
        .json(json!({ "file": "../.env" }))
        .await
        .assert_status(422);
    app.post("/api/imports")
        .json(json!({}))
        .await
        .assert_status(422);
}

#[laravel::test]
async fn the_status_of_a_run_needs_the_imports_token(app: Application) -> laravel::Result<()> {
    let run = redhaven_conveyance::start(&app::feeds::ImportCustomers {
        path: "customers.csv".to_owned(),
    })
    .await?;

    app.get(format!("/api/imports/runs/{run}"))
        .await
        .assert_status(403);
    app.get(format!("/api/imports/runs/{run}"))
        .header("authorization", "Bearer wrong")
        .await
        .assert_status(403);
    app.get(format!("/api/imports/runs/{run}"))
        .header("authorization", "Bearer test-token")
        .await
        .assert_ok();
    Ok(())
}

#[laravel::test]
async fn the_dashboard_needs_no_token_and_holds_no_run(app: Application) -> laravel::Result<()> {
    let run = redhaven_conveyance::start(&app::feeds::ImportCustomers {
        path: "customers.csv".to_owned(),
    })
    .await?;

    let page = app.get("/imports").await;

    page.assert_ok()
        .assert_see_html("<h1>Customer imports</h1>")
        .assert_dont_see_html(&run.to_string())
        .assert_dont_see_html("test-token");
    let policy = page.header("content-security-policy").expect("a policy");
    let nonce = policy
        .split_once("script-src 'nonce-")
        .and_then(|(_, rest)| rest.split_once('\''))
        .expect("a nonce")
        .0;
    page.assert_see_html(&format!("<script nonce=\"{nonce}\">"))
        .assert_see_html(&format!("<style nonce=\"{nonce}\">"));
    Ok(())
}
