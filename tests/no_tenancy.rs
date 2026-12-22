//! A program without a tenancy package, as most applications are. No crate of this test binary
//! submits a `Tenancy`. The binary enters a tenant itself, as no tenancy package would.

mod common;

use common::*;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Error, NoTenant, forget_tenant, run, start};
use redhaven_tenant_contract::Current;

#[test]
fn the_program_has_no_tenancy_package_and_still_names_conveyance_s_tables() {
    let mut tables: Vec<_> = redhaven_tenant_contract::tenant_tables()
        .map(|table| (table.table(), table.column()))
        .collect();
    tables.sort_unstable();

    assert!(redhaven_tenant_contract::tenancy().is_none());
    assert_eq!(
        tables,
        [
            ("conveyance_quarantine", "tenant_id"),
            ("conveyance_runs", "tenant_id"),
            ("conveyance_staging", "tenant_id"),
        ]
    );
}

#[laravel::test(app = common::create)]
async fn work_outside_a_tenant_never_forgets_the_runs_of_no_tenant() -> laravel::Result<()> {
    for scope in [tenant("acme"), Current::Outside] {
        within(scope, run(&ImportCustomers::of(CUSTOMERS))).await?;
    }

    for scope in [Current::Outside, Current::Central] {
        let error = within(scope, forget_tenant()).await.unwrap_err();
        assert!(error.is::<NoTenant>(), "{error}");
    }
    assert_eq!((runs().await?.len(), staged().await?.len()), (2, 12));

    assert_eq!(within(tenant("acme"), forget_tenant()).await?, 1 + 6 + 3);
    let tenants: Vec<_> = runs().await?.into_iter().map(|row| row.0).collect();
    assert_eq!(tenants, [""]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_a_tenancy_package_only_work_in_a_tenant_has_a_tenant() -> laravel::Result<()> {
    for scope in [tenant("acme"), Current::Central, Current::Outside] {
        let report = within(scope, run(&ImportCustomers::of(CUSTOMERS))).await?;
        assert_eq!((report.read, report.written, report.rejected), (6, 3, 3));
    }

    let statuses: Vec<_> = runs()
        .await?
        .into_iter()
        .map(|(tenant, status, ..)| (tenant, status))
        .collect();
    assert_eq!(
        statuses,
        [
            (String::new(), "done".to_owned()),
            (String::new(), "done".to_owned()),
            ("acme".to_owned(), "done".to_owned()),
        ]
    );
    assert_eq!(
        customers().await?,
        [
            customer("", "C-1", "ada@analytical.example", 14),
            customer("", "C-2", "grace@example.com", 3),
            customer("acme", "C-1", "ada@analytical.example", 14),
            customer("acme", "C-2", "grace@example.com", 3),
        ]
    );
    let quarantined: Vec<_> = quarantine()
        .await?
        .into_iter()
        .map(|(tenant, number, _)| (tenant, number))
        .collect();
    let mut expected: Vec<_> = ["", "", "acme"]
        .into_iter()
        .flat_map(|tenant| (3..=5).map(move |number| (tenant.to_owned(), number)))
        .collect();
    expected.sort_unstable();
    assert_eq!(quarantined, expected);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_a_tenancy_package_a_central_feed_is_as_any_other() -> laravel::Result<()> {
    for scope in [tenant("acme"), Current::Central, Current::Outside] {
        let report = within(scope, run(&ImportPlans { text: CUSTOMERS })).await?;
        assert_eq!((report.read, report.written, report.rejected), (6, 3, 3));
    }

    let tenants: Vec<_> = runs()
        .await?
        .into_iter()
        .map(|(tenant, ..)| tenant)
        .collect();
    assert_eq!(tenants, ["", "", "acme"]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn without_a_tenancy_package_a_tenant_s_id_still_has_1_to_63_characters()
-> laravel::Result<()> {
    let attempts = attempts();

    for (id, length) in [(String::new(), 0), ("a".repeat(64), 64)] {
        let error = within(tenant(&id), start(&ImportCustomers::of(CUSTOMERS)))
            .await
            .expect_err("the ID is invalid");
        assert!(
            matches!(
                conveyance(&error),
                Error::InvalidTenant { feed: "customers", length: found } if *found == length
            ),
            "{error}"
        );
    }

    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

/// A section of the application whose type name ends in the name of Tenantry's section.
mod redhaven_tenantry {
    pub struct Tenancy;
}

/// An application that names Tenantry's section in a section of its own and in its values, as no
/// Tenantry does.
fn with_tenantry_s_name() -> Application {
    configure()
        .refresh_database()
        .with_config(|config, _| {
            config.set(redhaven_tenantry::Tenancy);
            config.app.name = "redhaven_tenantry::Tenancy".into();
            config.app.url =
                r#"sections: ["redhaven_tenantry::Tenancy"], section_problems: {}"#.into();
        })
        .create()
}

#[laravel::test(app = with_tenantry_s_name)]
async fn a_section_or_a_value_that_names_tenantry_is_no_older_tenantry() -> laravel::Result<()> {
    let config = format!("{:?}", laravel::config());

    let report = run(&ImportCustomers::of(CUSTOMERS)).await?;

    assert!(
        config.contains(r#""no_tenancy::redhaven_tenantry::Tenancy""#),
        "{config}"
    );
    assert!(
        config.contains(r#"name: "redhaven_tenantry::Tenancy""#),
        "{config}"
    );
    assert_eq!(report.written, 3);
    Ok(())
}

#[tokio::test]
#[should_panic(expected = "can only be used inside the application")]
async fn outside_an_application_a_run_stops_where_the_framework_s_database_stops_it() {
    let ran = run(&ImportCustomers::of(CUSTOMERS)).await;

    panic!("`run` returned: {:?}", ran.err());
}
