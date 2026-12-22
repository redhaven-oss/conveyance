//! The handlers of the imports: one starts a run, and one reads its quarantine. The status of a
//! run answers at the route of Conveyance's `StatusRoute`, behind `ensure_imports_token`. The
//! dashboard is a page that reads the runs from that route.

use laravel::config::Section;
use laravel::db::{self, col};
use laravel::http::{Next, StatusCode, middleware};
use laravel::prelude::*;
use laravel::str::Uuid;
use laravel::view::Html;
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

/// The token that a request needs to read the status of a run.
#[derive(Clone, Section)]
pub struct Imports {
    /// The token, sent as `Authorization: Bearer <token>`. Without it, no request may read a run.
    #[env("IMPORTS_TOKEN")]
    pub token: Option<String>,
}

/// Lets a request through when it carries the imports' token. Conveyance's route of a run's
/// status has no check of its own of who may read runs: the application gives it this one.
#[middleware]
pub async fn ensure_imports_token(
    imports: Section<Imports>,
    request: Request,
    next: Next,
) -> laravel::Result<Response> {
    let sent = request
        .header("authorization")
        .and_then(|header| header.strip_prefix("Bearer "));
    laravel::abort_unless(
        imports.token.is_some() && sent == imports.token.as_deref(),
        403,
    )?;
    Ok(next.run(request).await)
}

/// The page of the runs. It holds no run, so it needs no token: its script asks for the token, and
/// reads the runs with it. The policy lets only the page's own script and style run.
pub async fn dashboard() -> Response {
    let nonce = laravel::str::random(32);
    Html::raw(include_str!("dashboard.html").replace("{nonce}", &nonce))
        .into_response()
        .with_header(
            "content-security-policy",
            format!(
                "default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; \
                 connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
            ),
        )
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
