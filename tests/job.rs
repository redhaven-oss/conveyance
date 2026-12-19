//! The job of `resume_job!`, which resumes a run of one feed on a worker. The program has no
//! tenancy package, so a middleware of the test enters the job's scope, as a tenancy package's
//! does.

mod common;

use common::*;
use laravel::queue::{self, Job, Next};
use laravel::testing::prelude::*;
use redhaven_conveyance::{Batch, Csv, Error, Feed, Record, start};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The customers of a CSV text, in a struct that a job can hold.
#[derive(Clone, Serialize, Deserialize)]
pub struct ImportText {
    pub text: String,
}

impl Feed for ImportText {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text.as_str())
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }
}

fn feed() -> ImportText {
    ImportText {
        text: CUSTOMERS.to_owned(),
    }
}

/// Runs the job in the tenant with the ID `tenant_id`.
#[laravel::queue::middleware]
async fn in_scope(next: Next, tenant_id: String) -> laravel::Result<()> {
    within(tenant(&tenant_id), next.run()).await
}

redhaven_conveyance::resume_job!(ResumeText, ImportText);

redhaven_conveyance::resume_job! {
    /// A job that carries its tenant, when it has one.
    #[derive(Clone)]
    pub struct ResumeInTenant(ImportText) {
        /// The tenant of the run.
        pub tenant_id: Option<String>,
    }
    job(queue = "imports", tries = 3);
    middleware = |job| job.tenant_id.clone().map(in_scope);
}

#[laravel::test(app = common::create)]
async fn the_job_resumes_its_run_to_its_end(app: Application) -> laravel::Result<()> {
    let queue = queue::fake();
    let run = start(&feed()).await?;

    ResumeText { feed: feed(), run }.dispatch().await?;

    let pushed = queue.pushed::<ResumeText>();
    assert_eq!(pushed.len(), 1);
    for job in pushed {
        assert_eq!(job.run, run);
        let job = ResumeText {
            feed: job.feed.clone(),
            run: job.run,
        };
        app.job(job).await.assert_succeeded();
    }
    assert_eq!(
        runs().await?,
        [(String::new(), "done".to_owned(), 6, 6, 3, 3)]
    );
    assert_eq!(customers().await?.len(), 2);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_job_has_the_name_of_its_module_and_the_options_it_gives() -> laravel::Result<()> {
    let queue = queue::fake();
    let run = start(&feed()).await?;

    let job = ResumeInTenant {
        feed: feed(),
        run,
        tenant_id: None,
    };
    job.dispatch().await?;

    assert_eq!(<ResumeText as Job>::NAME, "job::ResumeText");
    assert_eq!(<ResumeInTenant as Job>::NAME, "job::ResumeInTenant");
    queue.assert_pushed_where::<ResumeInTenant>(|job| job.queue() == "imports");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_job_s_middleware_puts_it_in_its_tenant(app: Application) -> laravel::Result<()> {
    let run = within(tenant("acme"), start(&feed())).await?;
    let job = |tenant_id: Option<&str>| ResumeInTenant {
        feed: feed(),
        run,
        tenant_id: tenant_id.map(str::to_owned),
    };

    app.job(job(None)).await.assert_failed_with::<Error>();
    app.job(job(Some("globex")))
        .await
        .assert_failed_with::<Error>();
    assert_eq!(runs().await?[0].1, "pending");
    app.job(job(Some("acme"))).await.assert_succeeded();

    assert_eq!(
        runs().await?,
        [("acme".to_owned(), "done".to_owned(), 6, 6, 3, 3)]
    );
    let tenants: Vec<String> = customers().await?.into_iter().map(|row| row.0).collect();
    assert_eq!(tenants, ["acme", "acme"]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_failed_attempt_leaves_the_run_to_the_next_one(app: Application) -> laravel::Result<()> {
    let path = std::env::temp_dir().join(format!("conveyance-job-{}.csv", laravel::str::uuid7()));
    std::fs::write(&path, CUSTOMERS)?;
    let feed = ImportFile {
        path: path.to_string_lossy().into_owned(),
    };
    let run = start(&feed).await?;
    std::fs::remove_file(&path)?;

    app.job(ResumeFile {
        feed: feed.clone(),
        run,
    })
    .await
    .assert_failed_with::<Error>();
    assert_eq!(runs().await?[0].1, "failed");

    std::fs::write(&path, CUSTOMERS)?;
    app.job(ResumeFile { feed, run }).await.assert_succeeded();
    std::fs::remove_file(&path)?;
    assert_eq!(
        runs().await?,
        [(String::new(), "done".to_owned(), 6, 6, 3, 3)]
    );
    Ok(())
}

/// The customers of a CSV file.
#[derive(Clone, Serialize, Deserialize)]
pub struct ImportFile {
    pub path: String,
}

impl Feed for ImportFile {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::file(&self.path)
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }
}

redhaven_conveyance::resume_job!(ResumeFile, ImportFile);
