//! Conveyance with Tenantry, in each of Tenantry's two modes: one database for all tenants, and a
//! database for each tenant.

mod common;

use std::sync::Mutex;

use common::*;
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Values, values};
use laravel::queue::Next;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Batch, Feed, Record, Report, Table, forget_tenant, resume, start};
use redhaven_tenantry::{TenantId, central, in_tenant, run, tenants};
use serde_json::{Value, json};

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

/// The customers of a table.
struct ImportFrom(Table);

impl Feed for ImportFrom {
    const NAME: &'static str = "customers_of_a_table";
    type Source = Table;
    type Input = CustomerInput;

    fn source(&self) -> Table {
        self.0.clone()
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("customer_id"),
            "email": record.text("email"),
            "seats": record.number("seats"),
        })
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        ImportCustomers.write(rows, batch).await
    }
}

/// Inserts `rows` customers of `owner` in `legacy_customers` on the default connection.
async fn insert_legacy_customers(owner: &str, rows: i64) -> laravel::Result<()> {
    let rows: Vec<Values> = (1..=rows)
        .map(|id| {
            values! {
                id: id,
                customer_id: format!("{owner}-{id}"),
                email: format!("{owner}@example.com"),
                seats: id,
            }
        })
        .collect();
    db::table("legacy_customers").insert(rows).await?;
    Ok(())
}

#[laravel::test]
async fn a_table_of_no_connection_reads_the_database_of_the_tenant() {
    let deployment = Deployment::new("tables", Mode::DatabaseForEachTenant);
    deployment
        .run(deployment.app(|app| app), async || {
            create_acme_and_globex().await?;
            central(|| insert_legacy_customers("central", 3)).await?;
            for (tenant, rows) in [("acme", 1), ("globex", 2)] {
                run(tenant_id(tenant), || insert_legacy_customers(tenant, rows)).await?;
            }

            let of_the_tenant = ImportFrom(Table::new("legacy_customers"));
            for (tenant, rows) in [("acme", 1_u64), ("globex", 2)] {
                let report = run(tenant_id(tenant), || {
                    redhaven_conveyance::run(&of_the_tenant)
                })
                .await?;
                let expected: Vec<_> = (1..=rows)
                    .map(|id| (tenant.to_owned(), format!("{tenant}-{id}")))
                    .collect();

                assert_eq!(counts(&report), (rows, rows, 0), "{tenant}");
                assert_eq!(run(tenant_id(tenant), customers).await?, expected);
            }
            let of_the_application = ImportFrom(Table::on("app", "legacy_customers"));
            let report = run(tenant_id("acme"), || {
                redhaven_conveyance::run(&of_the_application)
            })
            .await?;
            assert_eq!(counts(&report), (3, 3, 0));
            Ok(())
        })
        .await;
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

/// Keeps the outcome of the job's resume, by the job's label. The resume fails the job, so the
/// outcome is the job's error, if any.
#[laravel::queue::middleware]
async fn keep_outcome(next: Next, label: String) -> laravel::Result<()> {
    let done = next.run().await;
    let outcome = match &done {
        Ok(()) => "done".to_owned(),
        Err(error) => match error.downcast_ref::<redhaven_conveyance::Error>() {
            Some(error) => format!("{error:?}"),
            None => error.to_string(),
        },
    };
    OUTCOMES.lock().unwrap().push((label, outcome));
    done
}

redhaven_conveyance::resume_job! {
    /// The job of `resume_job!` for `ImportCustomers`, in its tenant when it carries one.
    pub struct ResumeImport(ImportCustomers) {
        pub label: String,
        pub tenant_id: Option<TenantId>,
    }
    middleware = |job| (keep_outcome(job.label.clone()), job.tenant_id.clone().map(in_tenant));
}

fn outcomes_of(label: &str) -> Vec<String> {
    let outcomes = OUTCOMES.lock().unwrap();
    let of_the_label = outcomes.iter().filter(|(of, _)| of == label);
    of_the_label.map(|(_, outcome)| outcome.clone()).collect()
}

#[laravel::test]
async fn the_job_of_resume_job_with_in_tenant_resumes_its_tenant_s_run_and_without_it_is_outside() {
    for mode in MODES {
        let deployment = Deployment::new("jobs", mode);
        let app = deployment.app(|app| app);
        let worker = app.clone();
        deployment
            .run(app, async || {
                create_acme_and_globex().await?;
                let id = run(tenant_id("acme"), || start(&ImportCustomers)).await?;
                let job = |label: &str, tenant: Option<&str>| ResumeImport {
                    feed: ImportCustomers,
                    run: id,
                    label: format!("{label} {mode:?}"),
                    tenant_id: tenant.map(tenant_id),
                };

                worker
                    .job(job("lost", None))
                    .await
                    .assert_failed_with::<redhaven_conveyance::Error>();
                worker
                    .job(job("elsewhere", Some("globex")))
                    .await
                    .assert_failed_with::<redhaven_conveyance::Error>();
                worker
                    .job(job("carried", Some("acme")))
                    .await
                    .assert_succeeded();

                let outcomes = |label: &str| outcomes_of(&format!("{label} {mode:?}"));
                assert_eq!(outcomes("lost"), ["Outside { feed: \"customers\" }"]);
                assert_eq!(
                    outcomes("elsewhere"),
                    ["UnknownRun { feed: \"customers\" }"]
                );
                assert_eq!(outcomes("carried"), ["done"]);
                let report = run(tenant_id("acme"), || resume(&ImportCustomers, id)).await?;
                assert_eq!(counts(&report), (3, 2, 1));
                assert_eq!(report.attempts, 1);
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

#[laravel::test]
async fn a_tenant_forgotten_on_another_connection_leaves_no_run_there_after_its_delete() {
    for mode in MODES {
        let deployment = Deployment::new("forgets", mode);
        let app = deployment.app(|app| {
            app.with_config(|config, _| {
                let mut warehouse = ConnectionConfig::new("sqlite::memory:");
                warehouse.max_connections = 1;
                config.database.add_connection("warehouse", warehouse);
            })
        });
        deployment
            .run(app, async || {
                Box::pin(db::using_connection("warehouse", db::migrate())).await?;
                create_acme_and_globex().await?;
                for tenant in ["acme", "globex"] {
                    run(tenant_id(tenant), || {
                        db::using_connection(
                            "warehouse",
                            redhaven_conveyance::run(&ImportCustomers),
                        )
                    })
                    .await?;
                }

                let deleted = run(tenant_id("acme"), || {
                    db::using_connection("warehouse", forget_tenant())
                })
                .await?;
                tenants::delete(tenant_id("acme")).await?;

                assert_eq!(deleted, 1 + 3 + 1);
                for table in [
                    "conveyance_runs",
                    "conveyance_staging",
                    "conveyance_quarantine",
                ] {
                    let mut left = db::using_connection("warehouse", tenants_of(table)).await?;
                    left.dedup();
                    assert_eq!(left, ["globex"], "{table}");
                }
                Ok(())
            })
            .await;
    }
}
