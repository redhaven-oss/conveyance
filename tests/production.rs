//! Tests of what only a deployment shows: workers on connections of their own, whose
//! transactions commit. An application in a test has one connection and never commits. So each
//! test here has an application in the `production` environment, on a database of its own.

mod common;

use std::fmt::Write;

use common::deployment::{Deployment, together};
use common::{ImportCustomers, customers, quarantine, runs, staged};
use laravel::db;
use redhaven_conveyance::{Report, resume, start};

/// A CSV of `rows` customers. Each seventh has an invalid email, and each customer's ID comes
/// twice, so the second record of it wins.
fn many(rows: i64) -> &'static str {
    let mut text = "Customer ID,Email,Name,Seats\n".to_owned();
    for row in 1..=rows {
        let id = (row + 1).div_euclid(2);
        let email = if row % 7 == 0 {
            "not an email".to_owned()
        } else {
            format!("customer-{id}-{row}@example.com")
        };
        writeln!(text, "C-{id},{email},Customer {id},{}", row % 50 + 1).unwrap();
    }
    text.leak()
}

/// The last valid email of each customer of `many(rows)`, by its ID.
fn last_emails(rows: i64) -> Vec<(String, String)> {
    let mut last = std::collections::BTreeMap::new();
    for row in (1..=rows).filter(|row| row % 7 != 0) {
        let id = (row + 1).div_euclid(2);
        last.insert(
            format!("C-{id}"),
            format!("customer-{id}-{row}@example.com"),
        );
    }
    last.into_iter().collect()
}

#[laravel::test]
async fn many_workers_of_one_run_apply_each_record_once() {
    let deployment = Deployment::new("workers");
    deployment
        .run(deployment.configure().create(), async || {
            let rows = 240;
            let feed = ImportCustomers {
                text: many(rows),
                batch: 7,
            };
            let id = start(&feed).await?;

            let reports: Vec<laravel::Result<Report>> = together((0..8).map(|_| async move {
                let feed = ImportCustomers {
                    text: many(rows),
                    batch: 7,
                };
                resume(&feed, id).await
            }))
            .await;

            let rejected = rows / 7;
            for report in reports {
                let report = report?;
                let counts = [report.read, report.written, report.rejected];
                let expected = [240, 240 - rejected, rejected];
                assert_eq!(counts, expected.map(|count| u64::try_from(count).unwrap()));
            }
            let emails: Vec<_> = customers()
                .await?
                .into_iter()
                .map(|(_, id, email, _)| (id, email))
                .collect();
            let mut expected = last_emails(rows);
            expected.sort();
            let mut emails = emails;
            emails.sort();
            assert_eq!(emails, expected);
            let numbers: Vec<i64> = quarantine().await?.into_iter().map(|row| row.1).collect();
            let sevenths: Vec<i64> = (1..=rows).filter(|row| row % 7 == 0).collect();
            assert_eq!(numbers, sevenths);
            let staged: Vec<i64> = staged().await?.into_iter().map(|row| row.1).collect();
            assert_eq!(staged, (1..=rows).collect::<Vec<_>>());
            let run = runs().await?;
            assert_eq!(
                run,
                [(
                    String::new(),
                    "done".to_owned(),
                    240,
                    240,
                    240 - rejected,
                    rejected
                )]
            );
            let attempts: i64 = db::table("conveyance_runs")
                .select(["attempts"])
                .first::<(i64,)>()
                .await?
                .unwrap()
                .0;
            // Each worker that found the run not done claimed it once. A worker that came after the
            // end found it done, and claimed nothing.
            assert!((1..=8).contains(&attempts), "{attempts} attempts");
            Ok(())
        })
        .await;
}

#[laravel::test]
async fn a_worker_that_stops_leaves_the_run_to_the_next_one() {
    let deployment = Deployment::new("stopped");
    deployment
        .run(deployment.configure().create(), async || {
            let rows = 60;
            let feed = ImportCustomers {
                text: many(rows),
                batch: 5,
            };
            let id = start(&feed).await?;
            let stopped = common::outage(10, true);

            let error = resume(&feed, id).await.expect_err("the outage stops it");
            stopped.end();

            assert!(error.is::<common::Outage>(), "{error}");
            let report = resume(&feed, id).await?;
            assert_eq!(report.read, 60);
            assert_eq!(report.attempts, 2);
            let staged: Vec<i64> = staged().await?.into_iter().map(|row| row.1).collect();
            assert_eq!(staged, (1..=60).collect::<Vec<_>>());
            assert_eq!(customers().await?.len(), last_emails(rows).len());
            Ok(())
        })
        .await;
}
