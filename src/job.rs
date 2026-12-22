/// Defines the application's queued job that resumes a run of one feed.
///
/// The job holds the feed and the run's ID, in the fields `feed` and `run`. Its `handle` calls
/// [`resume`](crate::resume). A job that fails goes back on the queue, and its next attempt
/// resumes the run from its checkpoint.
///
/// The short form names the job and its feed:
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed};
/// # #[laravel::input]
/// # pub struct CustomerInput { email: String }
/// # #[derive(serde::Serialize, serde::Deserialize)]
/// # pub struct ImportCustomers { path: String }
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::file(&self.path) }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// redhaven_conveyance::resume_job!(ResumeImport, ImportCustomers);
///
/// # async fn import(path: String) -> laravel::Result<()> {
/// let feed = ImportCustomers { path };
/// let run = redhaven_conveyance::start(&feed).await?;
/// ResumeImport { feed, run }.dispatch().await?;
/// # Ok(())
/// # }
/// ```
///
/// The feed is a field of a queued job, so it derives `Serialize` and `Deserialize`.
///
/// The long form takes the job's attributes, its visibility, fields of its own, the options of
/// `#[job(..)]`, and its middleware. A worker runs each job outside each tenant, and a run outside
/// a tenant is [`Error::Outside`](crate::Error::Outside). So with a tenancy package, the job
/// carries its tenant in a field, and its middleware is the tenancy package's:
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed};
/// # #[laravel::input]
/// # pub struct CustomerInput { email: String }
/// # #[derive(Clone, serde::Serialize, serde::Deserialize)]
/// # pub struct ImportCustomers { path: String }
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::file(&self.path) }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// # mod redhaven_tenantry {
/// #     pub type TenantId = String;
/// #     pub fn id() -> laravel::Result<TenantId> { Ok(TenantId::new()) }
/// #     #[laravel::queue::middleware]
/// #     pub async fn in_tenant(next: laravel::queue::Next, tenant: TenantId) -> laravel::Result<()> {
/// #         next.run().await
/// #     }
/// # }
/// use redhaven_tenantry::{TenantId, in_tenant};
///
/// redhaven_conveyance::resume_job! {
///     /// Resumes a run of the customers' import on a worker, in its tenant.
///     #[derive(Clone)]
///     pub struct ResumeImport(ImportCustomers) {
///         pub tenant_id: TenantId,
///     }
///     job(tries = 3);
///     middleware = |job| in_tenant(job.tenant_id.clone());
/// }
///
/// # async fn import(feed: ImportCustomers) -> laravel::Result<()> {
/// let run = redhaven_conveyance::start(&feed).await?;
/// let tenant_id = redhaven_tenantry::id()?;
/// ResumeImport { feed, run, tenant_id }.dispatch().await?;
/// # Ok(())
/// # }
/// ```
///
/// Each part of the long form is optional, after the struct, in this order:
///
/// - `job(..)` takes the options of the framework's `#[job(..)]`.
/// - `middleware = |job| ..;` gives what the job's `middleware` returns: an `impl IntoMiddleware`.
/// - `unique_id = |job| ..;` gives the ID that tells the job's unique dispatches apart, of any type
///   that is `ToString`. It needs `unique` or `unique_for` in `job(..)`.
/// - `debounce_id = |job| ..;` does the same for a debounced job. It needs `debounce_for`.
/// - `failed = |job, error| ..;` runs once the job failed for good, with its last
///   `&laravel::Error`. It can `.await`, and gives a `laravel::Result<()>`. A worker calls it
///   outside the job's middleware, so outside each tenant.
///
/// ```no_run
/// # use redhaven_conveyance::{Batch, Csv, Feed};
/// # #[laravel::input]
/// # pub struct CustomerInput { email: String }
/// # #[derive(Clone, serde::Serialize, serde::Deserialize)]
/// # pub struct ImportCustomers { path: String }
/// # impl Feed for ImportCustomers {
/// #     const NAME: &'static str = "customers";
/// #     type Source = Csv;
/// #     type Input = CustomerInput;
/// #     fn source(&self) -> Csv { Csv::file(&self.path) }
/// #     async fn write(&self, _: Vec<CustomerInput>, _: &Batch) -> laravel::Result<()> { Ok(()) }
/// # }
/// # async fn tell_the_team(_: laravel::str::Uuid, _: String) -> laravel::Result<()> { Ok(()) }
/// redhaven_conveyance::resume_job! {
///     pub struct ResumeImport(ImportCustomers);
///     job(tries = 3, unique_for = 1.hours());
///     unique_id = |job| job.run;
///     failed = |job, error| tell_the_team(job.run, error.to_string()).await;
/// }
/// ```
///
/// The macro writes each method itself, because the framework's `#[job]` can't read a method that
/// another crate's macro passes on to it. A job that needs the framework's `Attempt` is written by
/// hand, with `#[job]`, and its `handle` calls [`resume`](crate::resume).
///
/// Conveyance never enters a tenant. The tenancy package's middleware puts the job in its
/// tenant, and [`resume`](crate::resume) reads it there.
#[macro_export]
macro_rules! resume_job {
    ($job:ident, $feed:ty $(,)?) => {
        $crate::resume_job! {
            #[doc = ::core::concat!("Resumes a run of `", ::core::stringify!($feed), "` on a worker.")]
            pub struct $job($feed);
        }
    };
    (
        $(#[$attribute:meta])*
        $visibility:vis struct $job:ident($feed:ty)
        $({
            $(
                $(#[$field_attribute:meta])*
                $field_visibility:vis $field:ident: $field_type:ty
            ),* $(,)?
        })?
        $(;)?
        $(job($($option:tt)*);)?
        $(middleware = |$this:ident| $middleware:expr;)?
        $(unique_id = |$unique:ident| $unique_id:expr;)?
        $(debounce_id = |$debounced:ident| $debounce_id:expr;)?
        $(failed = |$job_that_failed:ident, $error:ident| $failed:expr;)?
    ) => {
        $(#[$attribute])*
        #[derive(::laravel::queue::Queueable)]
        $visibility struct $job {
            /// The feed of the run.
            $visibility feed: $feed,
            /// The run's ID, which `start` returned.
            $visibility run: ::laravel::str::Uuid,
            $($(
                $(#[$field_attribute])*
                $field_visibility $field: $field_type,
            )*)?
        }

        #[::laravel::queue::job($($($option)*)?)]
        impl $job {
            $(
                fn middleware(&self) -> impl ::laravel::queue::IntoMiddleware {
                    let $this: &Self = self;
                    $middleware
                }
            )?

            $(
                fn unique_id(&self) -> impl ::std::string::ToString {
                    let $unique: &Self = self;
                    $unique_id
                }
            )?

            $(
                fn debounce_id(&self) -> impl ::std::string::ToString {
                    let $debounced: &Self = self;
                    $debounce_id
                }
            )?

            async fn handle(self) -> ::laravel::Result<()> {
                $crate::resume(&self.feed, self.run).await?;
                ::core::result::Result::Ok(())
            }

            $(
                async fn failed(self, $error: &::laravel::Error) -> ::laravel::Result<()> {
                    let $job_that_failed: Self = self;
                    $failed
                }
            )?
        }
    };
}
