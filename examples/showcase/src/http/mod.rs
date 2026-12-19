//! The handlers of the imports: one starts a run, and two read its audit trail.

use laravel::db::{self, col};
use laravel::http::StatusCode;
use laravel::prelude::*;
use laravel::str::Uuid;
use redhaven_conveyance::start as start_run;
use serde_json::{Value, json};

use crate::feeds::ImportCustomers;
use crate::jobs::ResumeImport;

/// A request to import the customers of a file in `storage/imports`.
#[laravel::input]
#[validate(anyone)]
pub struct NewImport {
    #[validate(required, max_length(255))]
    file: String,
}

/// Starts a run, and queues the job that resumes it. The response names the run.
pub async fn start(Valid(form): Valid<NewImport>) -> laravel::Result<(StatusCode, Json<Value>)> {
    if form.file.contains(['/', '\\']) || form.file.starts_with('.') {
        return Err(laravel::abort_with(
            422,
            "Name a file of `storage/imports` by its name alone.",
        ));
    }
    let feed = ImportCustomers {
        path: laravel::config()
            .app
            .storage_path(format!("imports/{}", form.file))
            .to_string_lossy()
            .into_owned(),
    };
    let run = start_run(&feed).await?;
    ResumeImport { feed, run }.dispatch().await?;

    Ok((StatusCode::ACCEPTED, Json(json!({ "run": run }))))
}

/// The row of a run in `conveyance_runs`: its audit trail.
pub async fn show(Params(run): Params<Uuid>) -> laravel::Result<Json<Value>> {
    type Row = (String, String, i64, i64, i64, i64, i64, Option<String>);
    let row: Option<Row> = db::table("conveyance_runs")
        .select([
            "feed", "status", "fetched", "applied", "written", "rejected", "attempts", "error",
        ])
        .filter(col("id").eq(run) & col("tenant_id").eq(""))
        .first()
        .await?;
    let (feed, status, fetched, applied, written, rejected, attempts, error) =
        row.or_abort(StatusCode::NOT_FOUND)?;

    Ok(Json(json!({
        "run": run,
        "feed": feed,
        "status": status,
        "read": fetched,
        "applied": applied,
        "written": written,
        "rejected": rejected,
        "attempts": attempts,
        "error": error,
    })))
}

/// The records of a run that their input rejected, with their errors.
pub async fn quarantine(Params(run): Params<Uuid>) -> laravel::Result<Json<Value>> {
    let rows: Vec<(i64, Value, Value)> = db::table("conveyance_quarantine")
        .select(["number", "record", "errors"])
        .filter(col("run_id").eq(run) & col("tenant_id").eq(""))
        .order_by("number")
        .get()
        .await?;
    let rows: Vec<Value> = rows
        .into_iter()
        .map(|(number, record, errors)| json!({ "number": number, "record": record, "errors": errors }))
        .collect();

    Ok(Json(json!({ "run": run, "records": rows })))
}
