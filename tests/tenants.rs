//! A program with a tenancy package: this test binary submits a `Tenancy`, and enters each scope
//! itself, as a tenancy package does. `redhaven_tenant_contract::tenancy()` is the same in each test of a
//! binary, so the tests of a program without one are in other files.

mod common;

use std::time::Duration;

use common::*;
use laravel::db::{self, values};
use laravel::http::StatusCode;
use redhaven_conveyance::{
    Batch, Error, Feed, NoTenant, RunsQuery, Table, forget_tenant, resume, run, start, status,
};
use redhaven_tenant_contract::{Current, Tenancy};

redhaven_tenant_contract::tenancy!(Tenancy::new("conveyance-tests"));

#[test]
fn the_tenancy_package_finds_conveyance_s_tables_and_their_tenant_column() {
    let mut tables: Vec<_> = redhaven_tenant_contract::tenant_tables()
        .map(|table| (table.table(), table.column()))
        .collect();
    tables.sort_unstable();

    assert_eq!(
        tables,
        [
            ("conveyance_quarantine", "tenant_id"),
            ("conveyance_runs", "tenant_id"),
            ("conveyance_staging", "tenant_id"),
        ]
    );
    assert_eq!(
        redhaven_tenant_contract::tenancy().map(Tenancy::name),
        Some("conveyance-tests")
    );
}

fn of_the_tenant<T: Clone>(rows: &[T], tenant: &str, id: impl Fn(&T) -> &str) -> Vec<T> {
    rows.iter()
        .filter(|row| id(row) == tenant)
        .cloned()
        .collect()
}

#[laravel::test(app = common::create)]
async fn two_tenants_run_one_feed_and_each_has_its_own_rows() -> laravel::Result<()> {
    const GLOBEX: &str = "Customer ID,Email,Name,Seats\nC-1,hedy@globex.example,Hedy Lamarr,2\n";
    let longest = "a".repeat(63);

    let acme = within(tenant("acme"), run(&ImportCustomers::of(CUSTOMERS))).await?;
    let globex = within(tenant("globex"), run(&ImportCustomers::of(GLOBEX))).await?;
    let long = within(tenant(&longest), run(&ImportCustomers::of(GLOBEX))).await?;

    assert_eq!((acme.read, acme.written, acme.rejected), (6, 3, 3));
    assert_eq!((globex.read, globex.written, globex.rejected), (1, 1, 0));
    assert_eq!(long.written, 1);
    assert_eq!(
        customers().await?,
        [
            customer(&longest, "C-1", "hedy@globex.example", 2),
            customer("acme", "C-1", "ada@analytical.example", 14),
            customer("acme", "C-2", "grace@example.com", 3),
            customer("globex", "C-1", "hedy@globex.example", 2),
        ]
    );
    let quarantined = quarantine().await?;
    assert_eq!(of_the_tenant(&quarantined, "acme", |row| &row.0).len(), 3);
    assert_eq!(quarantined.len(), 3);
    let staged = staged().await?;
    assert_eq!(of_the_tenant(&staged, "acme", |row| &row.0).len(), 6);
    assert_eq!(of_the_tenant(&staged, "globex", |row| &row.0).len(), 1);
    Ok(())
}

/// The customers of `legacy_changes` that changed since the last run.
struct Changes;

impl Feed for Changes {
    const NAME: &'static str = "customers";
    type Source = Table;
    type Input = CustomerInput;

    fn source(&self) -> Table {
        Table::new("legacy_changes").changed_since_last_run("version", Duration::ZERO)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }
}

#[laravel::test(app = common::create)]
async fn a_tenant_syncs_what_changed_since_its_own_last_run() -> laravel::Result<()> {
    let row = |id: i64| {
        values! {
            id: id,
            version: id,
            customer_id: format!("C-{id}"),
            email: "ada@example.com",
            name: "Ada",
            seats: "1",
        }
    };
    db::table("legacy_changes")
        .insert(vec![row(1), row(2), row(3)])
        .await?;
    assert_eq!(within(tenant("acme"), run(&Changes)).await?.read, 3);
    assert_eq!(
        within(tenant("globex"), run(&Changes)).await?.read,
        3,
        "acme's run is none of globex"
    );
    assert_eq!(within(tenant("acme"), run(&Changes)).await?.read, 1);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feeds_after_batch_runs_in_the_tenant_of_its_run() -> laravel::Result<()> {
    for tenant_id in ["acme", "globex"] {
        let feed = Watched::of(CUSTOMERS);

        within(tenant(tenant_id), run(&feed)).await?;

        assert_eq!(feed.heard(), heard_of_customers(), "`Watched` checks it");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_tenant_resumes_only_its_own_runs() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = within(tenant("acme"), start(&feed)).await?;

    let error = within(tenant("globex"), resume(&feed, id))
        .await
        .expect_err("the run is acme's");

    assert!(
        matches!(conveyance(&error), Error::UnknownRun { feed: "customers" }),
        "{error}"
    );
    assert_eq!(error.status(), StatusCode::NOT_FOUND);
    assert_eq!(customers().await?, []);
    let report = within(tenant("acme"), resume(&feed, id)).await?;
    assert_eq!(report.written, 3);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_tenant_reads_the_status_of_its_own_runs_alone() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = within(tenant("acme"), start(&feed)).await?;

    let own = within(tenant("acme"), status::<ImportCustomers>(id)).await?;
    let other = within(tenant("globex"), status::<ImportCustomers>(id)).await?;
    let unknown = within(
        tenant("acme"),
        status::<ImportCustomers>(laravel::str::uuid7()),
    )
    .await?;

    assert_eq!(own.map(|status| status.report.run), Some(id));
    assert_eq!(other, None);
    assert_eq!(unknown, None);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_status_read_outside_a_tenant_is_an_error_before_any_sql() -> laravel::Result<()> {
    let id = within(tenant("acme"), start(&ImportCustomers::of(CUSTOMERS))).await?;
    let attempts = attempts();

    let error = within(Current::Outside, status::<ImportCustomers>(id))
        .await
        .unwrap_err();

    assert!(
        matches!(conveyance(&error), Error::Outside { feed: "customers" }),
        "{error}"
    );
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_tenant_lists_its_own_runs_alone() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let acme = within(tenant("acme"), start(&feed)).await?;
    let globex = within(tenant("globex"), start(&feed)).await?;

    for (id, own) in [
        ("acme", vec![acme]),
        ("globex", vec![globex]),
        ("initech", vec![]),
    ] {
        let list = redhaven_conveyance::runs::<ImportCustomers>(RunsQuery::default());
        let page = within(tenant(id), list).await?;

        let found: Vec<_> = page.runs.iter().map(|status| status.report.run).collect();
        assert_eq!(found, own, "{id}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_list_of_runs_outside_a_tenant_is_an_error_before_any_sql() -> laravel::Result<()> {
    let attempts = attempts();

    let list = redhaven_conveyance::runs::<ImportCustomers>(RunsQuery::default());
    let error = within(Current::Outside, list).await.unwrap_err();

    assert!(
        matches!(conveyance(&error), Error::Outside { feed: "customers" }),
        "{error}"
    );
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feed_in_the_wrong_place_is_an_error_before_any_sql() -> laravel::Result<()> {
    let attempts = attempts();
    let customers_feed = ImportCustomers::of(CUSTOMERS);
    let plans = ImportPlans { text: CUSTOMERS };

    let mut errors = Vec::new();
    let error = within(tenant("acme"), start(&plans)).await.unwrap_err();
    assert!(
        matches!(conveyance(&error), Error::CentralInTenant { feed: "plans" }),
        "{error}"
    );
    errors.push(error);
    let error = within(Current::Central, start(&customers_feed))
        .await
        .unwrap_err();
    assert!(
        matches!(
            conveyance(&error),
            Error::TenantInCentral { feed: "customers" }
        ),
        "{error}"
    );
    errors.push(error);
    for feed in [
        within(Current::Outside, start(&customers_feed)).await,
        within(Current::Outside, start(&plans)).await,
    ] {
        let error = feed.unwrap_err();
        assert!(
            matches!(conveyance(&error), Error::Outside { .. }),
            "{error}"
        );
        errors.push(error);
    }
    for (id, length) in [(String::new(), 0), ("a".repeat(64), 64)] {
        let error = within(tenant(&id), run(&customers_feed)).await.unwrap_err();
        assert!(
            matches!(
                conveyance(&error),
                Error::InvalidTenant { feed: "customers", length: found } if *found == length
            ),
            "{error}"
        );
        errors.push(error);
    }

    for error in errors {
        assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR, "{error}");
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    assert_eq!(runs().await?, []);
    Ok(())
}

/// The tenants with rows in each of Conveyance's tables, on the work's connection.
async fn holders() -> laravel::Result<[Vec<String>; 3]> {
    let of = |mut tenants: Vec<String>| {
        tenants.dedup();
        tenants
    };
    Ok([
        of(runs().await?.into_iter().map(|row| row.0).collect()),
        of(staged().await?.into_iter().map(|row| row.0).collect()),
        of(quarantine().await?.into_iter().map(|row| row.0).collect()),
    ])
}

#[laravel::test(app = with_a_warehouse)]
async fn a_forgotten_tenant_loses_its_rows_on_the_work_s_connection_alone() -> laravel::Result<()> {
    Box::pin(db::using_connection("warehouse", db::migrate())).await?;
    let import = async || {
        for tenant_id in ["acme", "globex"] {
            within(tenant(tenant_id), run(&ImportCustomers::of(CUSTOMERS))).await?;
        }
        within(tenant("acme"), start(&ImportCustomers::of(CUSTOMERS))).await?;
        within(Current::Central, run(&ImportPlans { text: CUSTOMERS })).await?;
        Ok::<_, laravel::Error>(())
    };
    import().await?;
    Box::pin(db::using_connection("warehouse", import())).await?;
    let every = ["", "acme", "globex"].map(str::to_owned).to_vec();
    let others = ["", "globex"].map(str::to_owned).to_vec();

    let deleted =
        db::using_connection("warehouse", within(tenant("acme"), forget_tenant())).await?;

    assert_eq!(
        deleted,
        2 + 6 + 3,
        "the runs, the staging, and the quarantine"
    );
    let in_the_warehouse = db::using_connection("warehouse", holders()).await?;
    assert_eq!(
        in_the_warehouse,
        [&others, &others, &others].map(Clone::clone)
    );
    assert_eq!(holders().await?, [&every, &every, &every].map(Clone::clone));
    let written = db::using_connection("warehouse", customers()).await?;
    assert_eq!(
        of_the_tenant(&written, "acme", |row| &row.0),
        expected_customers("acme"),
        "the rows of a feed's write are the application's"
    );

    assert_eq!(within(tenant("acme"), forget_tenant()).await?, 11);
    assert_eq!(
        holders().await?,
        [&others, &others, &others].map(Clone::clone)
    );
    assert_eq!(within(tenant("acme"), forget_tenant()).await?, 0);
    assert_eq!(quarantine().await?.len(), 6);
    assert_eq!(staged().await?.len(), 12);
    Ok(())
}

/// The application of the tests, with a second database, `warehouse`.
fn with_a_warehouse() -> laravel::Application {
    configure()
        .with_config(|config, _| {
            config.database.add_connection("warehouse", memory());
        })
        .refresh_database()
        .create()
}

#[laravel::test(app = common::create)]
async fn work_in_no_tenant_forgets_nothing_before_any_sql() -> laravel::Result<()> {
    let attempts = attempts();

    for scope in [Current::Central, Current::Outside, tenant("")] {
        let error = within(scope, forget_tenant()).await.unwrap_err();

        assert!(error.is::<NoTenant>(), "{error}");
        assert_eq!(
            error.to_string(),
            "the work is in no tenant, so there is no tenant whose runs `forget_tenant` can \
             delete; call it in the tenant with the tenancy package, before the tenancy package \
             deletes the tenant"
        );
    }

    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_central_feed_runs_in_central() -> laravel::Result<()> {
    let report = within(Current::Central, run(&ImportPlans { text: CUSTOMERS })).await?;

    assert_eq!((report.read, report.written, report.rejected), (6, 3, 3));
    let tenants: Vec<_> = runs().await?.into_iter().map(|row| row.0).collect();
    assert_eq!(tenants, [""]);
    Ok(())
}

#[test]
fn each_error_of_the_tenant_says_what_happened_and_names_the_fix() {
    let messages = [
        Error::Outside { feed: "customers" },
        Error::CentralInTenant { feed: "plans" },
        Error::TenantInCentral { feed: "customers" },
        Error::InvalidTenant {
            feed: "customers",
            length: 64,
        },
        Error::UnknownScope { feed: "customers" },
    ]
    .map(|error| error.to_string());

    assert_eq!(
        messages,
        [
            "the work on a run of `customers` is in no tenant and not in central; run it in its \
             tenant with the tenancy package: a queued job carries its tenant, and a task keeps \
             it only when the tenancy package spawns it",
            "the feed `plans` is central, and the work on its run is in a tenant; run the call in \
             central with the tenancy package, or remove `const CENTRAL: bool = true` from the \
             feed so that each tenant has its own runs",
            "the feed `customers` belongs to a tenant, and the work on its run is in central; run \
             the call in the run's tenant with the tenancy package, or give the feed \
             `const CENTRAL: bool = true` if it belongs to the platform",
            "the work on a run of `customers` is in a tenant whose ID has 64 characters, and a \
             tenant's ID has 1 to 63; give each tenant an ID of 1 to 63 characters",
            "the work on a run of `customers` is in a scope of `redhaven-tenant-contract` that this \
             version of Conveyance doesn't know; update `redhaven-conveyance`",
        ]
    );
}

#[laravel::test(app = common::create)]
async fn a_task_that_loses_the_scope_is_outside_and_writes_nothing() -> laravel::Result<()> {
    let attempts = attempts();

    let (framework, plain) = within(tenant("acme"), async {
        #[expect(
            clippy::disallowed_methods,
            reason = "the test shows what each ban of clippy.toml stops"
        )]
        let framework =
            laravel::task::spawn(async { run(&ImportCustomers::of(CUSTOMERS)).await.err() });
        #[expect(
            clippy::disallowed_methods,
            reason = "the test shows what each ban of clippy.toml stops"
        )]
        let plain = tokio::spawn(async { run(&ImportCustomers::of(CUSTOMERS)).await.err() });
        (framework.await, plain.await)
    })
    .await;

    for error in [framework?, plain.unwrap()] {
        let error = error.expect("the task is outside");
        assert!(
            matches!(conveyance(&error), Error::Outside { feed: "customers" }),
            "{error}"
        );
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    assert_eq!(runs().await?, []);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_task_that_carries_the_tenant_in_runs_in_it() -> laravel::Result<()> {
    let tenant_id = within(tenant("acme"), async {
        redhaven_tenant_contract::current()
    })
    .await;

    #[expect(
        clippy::disallowed_methods,
        reason = "the test carries the tenant into a task, as clippy.toml's reason says"
    )]
    let task = laravel::task::spawn(async move {
        let feed = ImportCustomers::of(CUSTOMERS);
        within(tenant_id, run(&feed)).await
    });

    let report = task.await??;
    assert_eq!(report.written, 3);
    let tenants: Vec<_> = runs().await?.into_iter().map(|row| row.0).collect();
    assert_eq!(tenants, ["acme"]);
    Ok(())
}
