//! The Rust examples of `README.md` that need a tenancy package, each in a test. A program that
//! links Tenantry has a tenancy package, so they have a program of their own.

mod app;

use app::feed::ImportCustomers;
use laravel::db;
use laravel::testing::prelude::*;
use redhaven_tenantry::{TenantryServiceProvider, by, tenants};

use redhaven_tenantry::{TenantId, in_tenant};

redhaven_conveyance::resume_job! {
    /// Resumes a run of the customers' import on a worker, in its tenant.
    #[derive(Clone)]
    pub struct ResumeImport(ImportCustomers) {
        pub tenant_id: TenantId,
    }
    job(tries = 3);
    middleware = |job| in_tenant(job.tenant_id.clone());
}

fn create() -> Application {
    let builder = Application::configure().with_providers(|providers| {
        providers.add(TenantryServiceProvider::new().identify(by::domain()));
    });
    app::testing(builder, "warehouse").create()
}

#[laravel::test(app = create)]
async fn a_job_resumes_its_run_in_its_tenant() -> laravel::Result<()> {
    let acme: TenantId = "acme".parse()?;
    tenants::create().id(acme.clone()).await?;

    let run = redhaven_tenantry::run(&acme, async || {
        let feed = app::feed();
        let run = redhaven_conveyance::start(&feed).await?;
        ResumeImport {
            feed,
            run,
            tenant_id: redhaven_tenantry::id()?,
        }
        .dispatch()
        .await?;
        redhaven_conveyance::status::<ImportCustomers>(run).await
    })
    .await?;

    assert_eq!(run.expect("the tenant's run").report.written, 2);
    Ok(())
}

async fn delete(tenant: &TenantId) -> laravel::Result<()> {
    redhaven_tenantry::run(tenant, || {
        db::using_connection("warehouse", redhaven_conveyance::forget_tenant())
    })
    .await?;
    redhaven_tenantry::tenants::delete(tenant).await?;
    Ok(())
}

async fn runs_on_the_other_connection() -> laravel::Result<u64> {
    db::using_connection("warehouse", async {
        db::table("conveyance_runs").count().await
    })
    .await
}

#[laravel::test(app = create)]
async fn a_deleted_tenant_has_no_run_on_another_connection() -> laravel::Result<()> {
    Box::pin(db::using_connection("warehouse", db::migrate())).await?;
    let acme: TenantId = "acme".parse()?;
    tenants::create().id(acme.clone()).await?;
    let feed = app::feed();
    redhaven_tenantry::run(&acme, || {
        db::using_connection("warehouse", redhaven_conveyance::run(&feed))
    })
    .await?;
    assert_eq!(runs_on_the_other_connection().await?, 1);

    delete(&acme).await?;

    assert_eq!(runs_on_the_other_connection().await?, 0);
    Ok(())
}
