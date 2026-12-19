//! Conveyance with Tenantry, in each of Tenantry's two modes: one database for all tenants, and a
//! database for each tenant.

mod common;

use std::sync::Mutex;

use common::*;
use laravel::queue::{IntoMiddleware, Queueable, job};
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Report, resume, start};
use redhaven_tenantry::{TenantId, central, in_tenant, run, tenants};

async fn create_acme_and_globex() -> laravel::Result<()> {
    for tenant in ["acme", "globex"] {
        let domain = format!("{tenant}.test");
        tenants::create()
            .id(tenant_id(tenant))
            .domain(&domain)
            .await?;
    }
    Ok(())
}

fn counts(report: &Report) -> (u64, u64, u64) {
    (report.read, report.written, report.rejected)
}

#[laravel::test]
async fn each_tenant_runs_a_feed_in_its_own_rows_and_central_runs_a_central_one() {
    for mode in MODES {
        let deployment = Deployment::new("runs", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;

                let acme = run(tenant_id("acme"), || {
                    redhaven_conveyance::run(&ImportCustomers)
                })
                .await?;
                let globex = run(tenant_id("globex"), || {
                    redhaven_conveyance::run(&ImportCustomers)
                })
                .await?;
                let partners = central(|| redhaven_conveyance::run(&ImportPartners)).await?;

                for report in [&acme, &globex, &partners] {
                    assert_eq!(counts(report), (3, 2, 1));
                }
                let in_acme = run(tenant_id("acme"), || tenants_of("conveyance_runs")).await?;
                let in_central = central(|| tenants_of("conveyance_runs")).await?;
                let acme_customers = run(tenant_id("acme"), customers).await?;
                if mode == Mode::OneDatabase {
                    assert_eq!(in_central, ["", "acme", "globex"]);
                    assert_eq!(in_acme, in_central);
                    assert_eq!(acme_customers.len(), 6);
                } else {
                    assert_eq!(in_central, [""]);
                    assert_eq!(in_acme, ["acme"]);
                    let acme = |id: &str| ("acme".to_owned(), id.to_owned());
                    assert_eq!(acme_customers, [acme("C-1"), acme("C-3")]);
                }
                let quarantined =
                    run(tenant_id("globex"), || tenants_of("conveyance_quarantine")).await?;
                assert!(quarantined.contains(&"globex".to_owned()));
                Ok(())
            })
            .await;
    }
}

/// The outcome of a run: its counts, or the Conveyance error.
fn outcome(done: laravel::Result<Report>) -> String {
    match done {
        Ok(report) => format!("{:?}", counts(&report)),
        Err(error) => match error.downcast_ref::<redhaven_conveyance::Error>() {
            Some(error) => format!("{error:?}"),
            None => error.to_string(),
        },
    }
}

async fn import_customers() -> String {
    outcome(redhaven_conveyance::run(&ImportCustomers).await)
}

async fn import_partners() -> String {
    outcome(redhaven_conveyance::run(&ImportPartners).await)
}

fn with_routes(
    app: laravel::foundation::ApplicationBuilder,
) -> laravel::foundation::ApplicationBuilder {
    app.with_routing(|routing, _| {
        routing.api(|route| {
            route.get("/customers", import_customers);
            route.get("/partners", import_partners);
        });
    })
}

#[laravel::test]
async fn a_request_runs_in_the_tenant_of_its_domain_and_one_that_names_no_tenant_in_central() {
    for mode in MODES {
        let deployment = Deployment::new("requests", mode);
        let app = deployment.app(with_routes);
        let client = app.clone();
        deployment
            .run(app, async || {
                create_acme_and_globex().await?;

                let acme = client.get("http://acme.test/api/customers").await;
                assert_eq!(acme.assert_ok().text(), "(3, 2, 1)");
                let central_customers = client.get("http://app.test/api/customers").await;
                assert_eq!(
                    central_customers.assert_ok().text(),
                    "TenantInCentral { feed: \"customers\" }"
                );
                let central_partners = client.get("http://app.test/api/partners").await;
                assert_eq!(central_partners.assert_ok().text(), "(3, 2, 1)");
                let acme_partners = client.get("http://acme.test/api/partners").await;
                assert_eq!(
                    acme_partners.assert_ok().text(),
                    "CentralInTenant { feed: \"partners\" }"
                );
                Ok(())
            })
            .await;
    }
}

/// What each job saw: the outcome of its resume.
static OUTCOMES: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

/// A job that resumes a run of `ImportCustomers`, in its tenant when it carries one. It is the
/// application's job: Conveyance has no job of its own.
#[derive(Queueable)]
struct ResumeImport {
    label: String,
    run: Uuid,
    tenant_id: Option<TenantId>,
}

#[job]
impl ResumeImport {
    fn middleware(&self) -> impl IntoMiddleware {
        self.tenant_id.clone().map(in_tenant)
    }

    async fn handle(self) -> laravel::Result<()> {
        let done = resume(&ImportCustomers, self.run).await;
        OUTCOMES.lock().unwrap().push((self.label, outcome(done)));
        Ok(())
    }
}

fn outcomes_of(label: &str) -> Vec<String> {
    let outcomes = OUTCOMES.lock().unwrap();
    let of_the_label = outcomes.iter().filter(|(of, _)| of == label);
    of_the_label.map(|(_, outcome)| outcome.clone()).collect()
}

#[laravel::test]
async fn a_job_with_in_tenant_resumes_its_tenant_s_run_and_a_job_without_it_is_outside() {
    for mode in MODES {
        let deployment = Deployment::new("jobs", mode);
        let app = deployment.app(|app| app);
        let worker = app.clone();
        deployment
            .run(app, async || {
                create_acme_and_globex().await?;
                let id = run(tenant_id("acme"), || start(&ImportCustomers)).await?;
                let carried = format!("carried {mode:?}");
                let lost = format!("lost {mode:?}");
                let elsewhere = format!("elsewhere {mode:?}");

                let job = ResumeImport {
                    label: lost.clone(),
                    run: id,
                    tenant_id: None,
                };
                worker.job(job).await.assert_succeeded();
                let job = ResumeImport {
                    label: elsewhere.clone(),
                    run: id,
                    tenant_id: Some(tenant_id("globex")),
                };
                worker.job(job).await.assert_succeeded();
                let job = ResumeImport {
                    label: carried.clone(),
                    run: id,
                    tenant_id: Some(tenant_id("acme")),
                };
                worker.job(job).await.assert_succeeded();

                assert_eq!(outcomes_of(&lost), ["Outside { feed: \"customers\" }"]);
                assert_eq!(
                    outcomes_of(&elsewhere),
                    ["UnknownRun { feed: \"customers\" }"]
                );
                assert_eq!(outcomes_of(&carried), ["(3, 2, 1)"]);
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn tenantrys_spawn_keeps_the_tenant_and_the_framework_s_spawn_loses_it() {
    for mode in MODES {
        let deployment = Deployment::new("spawns", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;

                let (kept, lost) = run(tenant_id("acme"), || async {
                    let kept = redhaven_tenantry::spawn(async {
                        redhaven_conveyance::run(&ImportCustomers).await
                    });
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the test shows what the ban of clippy.toml stops"
                    )]
                    let lost = laravel::task::spawn(async {
                        redhaven_conveyance::run(&ImportCustomers).await
                    });
                    Ok::<_, laravel::Error>((kept.await, lost.await))
                })
                .await?;

                assert_eq!(outcome(kept?), "(3, 2, 1)");
                assert_eq!(outcome(lost?), "Outside { feed: \"customers\" }");
                Ok(())
            })
            .await;
    }
}

#[laravel::test]
async fn the_delete_of_a_tenant_deletes_its_runs_and_keeps_the_others() {
    for mode in MODES {
        let deployment = Deployment::new("deletes", mode);
        deployment
            .run(deployment.app(|app| app), async || {
                create_acme_and_globex().await?;
                for tenant in ["acme", "globex"] {
                    run(tenant_id(tenant), || {
                        redhaven_conveyance::run(&ImportCustomers)
                    })
                    .await?;
                }
                central(|| redhaven_conveyance::run(&ImportPartners)).await?;
                let each = mode == Mode::DatabaseForEachTenant;
                assert_eq!(deployment.tenant_has_runs("acme").await?, each);

                tenants::delete(tenant_id("acme")).await?;

                assert!(!deployment.tenant_has_runs("acme").await?);
                for table in [
                    "conveyance_runs",
                    "conveyance_staging",
                    "conveyance_quarantine",
                ] {
                    let in_central = central(|| tenants_of(table)).await?;
                    let in_globex = run(tenant_id("globex"), || tenants_of(table)).await?;
                    assert!(!in_central.contains(&"acme".to_owned()), "{table}");
                    assert!(in_globex.contains(&"globex".to_owned()), "{table}");
                    assert!(in_central.contains(&String::new()), "{table}");
                }
                let customers = central(customers).await?;
                assert!(customers.iter().all(|(tenant, _)| tenant != "acme"));
                Ok(())
            })
            .await;
    }
}
