use std::marker::PhantomData;
use std::time::Duration;

use laravel::OrAbort;
use laravel::axum::extract::Query;
use laravel::axum::http::Uri;
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel::http::{IntoMiddleware, Json, MiddlewareGroup, StatusCode};
use laravel::routing::Params;
use laravel::str::Uuid;
use serde::Deserialize;

use crate::feed::Feed;
use crate::run::{RunsPage, RunsQuery, State, Status, runs, status};

/// The routes of a feed's runs, in the `api` group, so under `/api` by default:
///
/// - `GET {prefix}/runs` lists the runs, newest first, with [`show_runs`].
/// - `GET {prefix}/runs/{run}` has the status of one run, with [`show_status`].
///
/// A provider of the application's own, and off until the application adds it. The application
/// gives it the prefix, and the middleware that authorizes both routes, such as one that checks
/// the user's role. The routes have no other check: the tenant says whose runs they read, not
/// who may read them.
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed};
/// # #[laravel::input]
/// # struct CustomerInput { email: String }
/// # struct ImportCustomers;
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::text("") }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// use laravel::http::{Next, Request, Response, middleware};
/// use redhaven_conveyance::StatusRoute;
///
/// #[middleware]
/// async fn ensure_admin(request: Request, next: Next) -> laravel::Result<Response> {
///     laravel::abort_unless(request.header("x-role") == Some("admin"), 403)?;
///     Ok(next.run(request).await)
/// }
///
/// laravel::Application::configure().with_providers(|providers| {
///     providers.add(StatusRoute::<ImportCustomers>::at("/imports", ensure_admin));
/// });
/// ```
///
/// Each feed has routes of its own, at a prefix of its own.
pub struct StatusRoute<F> {
    prefix: String,
    middleware: MiddlewareGroup,
    feed: PhantomData<fn() -> F>,
}

impl<F: Feed> StatusRoute<F> {
    /// The routes at `prefix`, behind `middleware`, for the runs of the feed `F`.
    #[must_use]
    pub fn at(prefix: &str, middleware: impl IntoMiddleware) -> Self {
        Self {
            prefix: prefix.to_owned(),
            middleware: middleware.into_group(),
            feed: PhantomData,
        }
    }
}

impl<F: Feed> ServiceProvider for StatusRoute<F> {
    fn register(&self, app: &mut Registrar) {
        let prefix = self.prefix.clone();
        let middleware = self.middleware.clone();
        app.routing().api(move |route| {
            route.prefix(&prefix).middleware(middleware).group(|route| {
                route.get("/runs", show_runs::<F>);
                route.get("/runs/{run}", show_status::<F>);
            });
        });
    }
}

/// The controller of a run's status: the [`Status`] of [`status`] as JSON, or a 404 for no run.
///
/// [`StatusRoute`] registers it. An application can register it in its own routes instead, with
/// a parameter `{run}` and the middleware that authorizes it:
///
/// ```ignore
/// route.get("/imports/{run}", redhaven_conveyance::show_status::<ImportCustomers>).middleware(ensure_admin);
/// ```
///
/// # Errors
///
/// As [`status`], and a 404 for no run.
pub async fn show_status<F: Feed>(Params(run): Params<Uuid>) -> laravel::Result<Json<Status>> {
    status::<F>(run)
        .await?
        .map(Json)
        .or_abort(StatusCode::NOT_FOUND)
}

#[derive(Deserialize)]
struct Asked {
    state: Option<State>,
    unchanged_for: Option<u64>,
    after: Option<String>,
}

/// The controller of a feed's list of runs: the [`RunsPage`] of [`runs`] as JSON.
///
/// The query of the URL has the fields of a [`RunsQuery`], each optional:
///
/// - `state`: `pending`, `running`, `failed`, `done`, `superseded`, or `cancelled`.
/// - `unchanged_for`: a time in whole seconds.
/// - `after`: the `next` of the page before.
///
/// [`StatusRoute`] registers it. An application can register it in its own routes instead, with
/// the middleware that authorizes it, as [`show_status`].
///
/// # Errors
///
/// As [`runs`], and a 422 for a value of the query that it can't read.
pub async fn show_runs<F: Feed>(uri: Uri) -> laravel::Result<Json<RunsPage>> {
    let Query(asked) = Query::<Asked>::try_from_uri(&uri).map_err(|error| {
        laravel::abort_with(StatusCode::UNPROCESSABLE_ENTITY, error.body_text())
    })?;
    let query = RunsQuery {
        state: asked.state,
        unchanged_for: asked.unchanged_for.map(Duration::from_secs),
        after: asked.after,
    };
    runs::<F>(query).await.map(Json)
}
