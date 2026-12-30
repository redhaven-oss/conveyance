//! Tests of what only a deployment shows: workers on connections of their own, whose
//! transactions commit. An application in a test has one connection and never commits. So each
//! test here has an application in the `production` environment, on a database of its own.

mod common;

use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::deployment::{Deployment, driver, together};
use common::{
    CUSTOMERS, Cancels, CustomerInput, Heard, ImportCustomers, Watched, conveyance, counts,
    customers, expected_customers, expected_quarantine, quarantine, runs, staged, tenant, within,
    write_customers,
};
use laravel::db::{self, Driver, ErrorKind, col, values};
use redhaven_conveyance::{
    Batch, Csv, Error, Feed, Record, Records, Report, Source, forget_runs, forget_tenant, resume,
    retry_rejected, run, start,
};
use serde_json::Value;
use tokio::sync::{Barrier, Notify};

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
async fn many_workers_of_one_run_hear_of_each_batch_once() {
    let deployment = Deployment::new("heard");
    deployment
        .run(deployment.configure().create(), async || {
            let feed = Watched {
                batch: 7,
                ..Watched::of(many(240))
            };
            let id = start(&feed).await?;

            let reports = together((0..8).map(|_| {
                let feed = Watched {
                    batch: 7,
                    heard: Arc::clone(&feed.heard),
                    ..Watched::of(feed.text)
                };
                async move { resume(&feed, id).await }
            }))
            .await;

            for report in reports {
                report?;
            }
            let mut batches: Vec<_> = feed
                .heard()
                .into_iter()
                .filter_map(|heard| match heard {
                    Heard::Batch(first, (records, ..), _) => Some((first, records)),
                    Heard::Finish => None,
                })
                .collect();
            batches.sort_unstable();
            let mut next = 1;
            for (first, records) in batches {
                assert_eq!(first, next, "one call for each batch");
                next += records;
            }
            assert_eq!(next, 241);
            Ok(())
        })
        .await;
}

/// Two customers of a CSV text, whose write updates one at a time. Between the two, the first write
/// of each run waits until the other run wrote its first customer. An upsert would hang here: on
/// MySQL, it also locks the end of the table, so the other run could never write its first one.
struct Crossed {
    text: &'static str,
    met: Arc<Barrier>,
    writes: Arc<AtomicUsize>,
}

impl Feed for Crossed {
    const NAME: &'static str = "crossed";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text)
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(self.text).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let write = self.writes.fetch_add(1, Ordering::SeqCst);
        for (at, row) in rows.into_iter().enumerate() {
            db::table("customers")
                .filter(col("external_id").eq(row.external_id))
                .filter(col("tenant_id").eq(batch.tenant().unwrap_or_default()))
                .update(values! { name: row.name })
                .await?;
            // SQLite runs one transaction at a time, so there the other run would never come.
            if at == 0 && write < 2 && driver() != Driver::Sqlite {
                soon(self.met.wait()).await;
            }
        }
        Ok(())
    }
}

#[laravel::test]
async fn two_runs_that_deadlock_on_the_same_rows_both_end_in_their_first_attempt() {
    let deployment = Deployment::new("deadlock");
    deployment
        .run(deployment.configure().create(), async || {
            let met = Arc::new(Barrier::new(2));
            let writes = Arc::new(AtomicUsize::new(0));
            let text = "Customer ID,Email,Name,Seats\n\
                        C-1,ada@example.com,Ada Lovelace,1\n\
                        C-2,grace@example.com,Grace Hopper,2\n";
            let turned = "Customer ID,Email,Name,Seats\n\
                          C-2,grace@example.com,Grace Hopper,2\n\
                          C-1,ada@example.com,Ada Lovelace,1\n";
            run(&ImportCustomers::of(text)).await?;

            let reports: Vec<laravel::Result<Report>> = together([text, turned].map(|text| {
                let feed = Crossed {
                    text,
                    met: Arc::clone(&met),
                    writes: Arc::clone(&writes),
                };
                async move { run(&feed).await }
            }))
            .await;

            for report in reports {
                let report = report?;
                assert_eq!((report.written, report.attempts), (2, 1));
            }
            assert_eq!(customers().await?.len(), 2);
            let writes = writes.load(Ordering::SeqCst);
            // A cancelled run writes again, and can lock its first customer before the other run gets
            // it. Then the two deadlock again.
            let deadlocked = driver() != Driver::Sqlite;
            assert_eq!(writes > 2, deadlocked, "{writes} writes of two batches");
            Ok(())
        })
        .await;
}

/// MariaDB fails a write of a row that changed after the snapshot of its transaction with 1020, and
/// cancels the transaction. The framework then drops the connection, which a test that never
/// commits can't lose.
#[laravel::test]
async fn a_transaction_that_mariadb_cancels_for_its_snapshot_runs_again() {
    let deployment = Deployment::new("snapshot");
    deployment
        .run(deployment.configure().create(), async || {
            let feed = Cancels::of(1, ErrorKind::Other, Some(1020));

            let report = run(&feed).await?;

            assert_eq!((counts(&report), report.attempts), ((6, 3, 3), 1));
            assert_eq!(customers().await?, expected_customers(""));
            assert_eq!(quarantine().await?, expected_quarantine(""));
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

/// Waits for another worker, and fails when that one ends without the step, instead of hanging.
async fn soon<T>(step: impl Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(10), step)
        .await
        .expect("the other worker gets to its step")
}

/// The first write of the run has begun, and its transaction is open.
static WRITING: Notify = Notify::const_new();
/// The delete of the tenant's rows is done.
static FORGOTTEN: Notify = Notify::const_new();

/// The CSV of the customers. Its second read waits until the tenant is forgotten.
struct UntilForgotten;

impl Source for UntilForgotten {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        if cursor.is_some() {
            soon(FORGOTTEN.notified()).await;
        }
        Csv::text(CUSTOMERS).read(cursor, limit).await
    }
}

/// The customers in batches of three. Its write holds the transaction open for a while. Then the
/// third record goes to the quarantine.
struct SlowWrite;

impl Feed for SlowWrite {
    const NAME: &'static str = "customers";
    type Source = UntilForgotten;
    type Input = CustomerInput;

    fn source(&self) -> UntilForgotten {
        UntilForgotten
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await?;
        WRITING.notify_one();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        Ok(())
    }

    fn batch_size(&self) -> usize {
        3
    }
}

#[laravel::test]
async fn a_run_in_progress_of_a_forgotten_tenant_stops_and_leaves_no_row_behind() {
    let deployment = Deployment::new("forgotten");
    deployment
        .run(deployment.configure().create(), async || {
            let id = within(tenant("acme"), start(&SlowWrite)).await?;

            let done = together([true, false].map(|worker| async move {
                if worker {
                    let report = Box::pin(within(tenant("acme"), resume(&SlowWrite, id))).await;
                    return report.map(|report| report.read);
                }
                soon(WRITING.notified()).await;
                let deleted = within(tenant("acme"), forget_tenant()).await;
                FORGOTTEN.notify_one();
                deleted
            }))
            .await;

            let [resumed, forgotten] = &done[..] else {
                panic!("the worker and the delete are done: {done:?}");
            };
            let error = resumed.as_ref().expect_err("the run is gone");
            assert!(
                matches!(conveyance(error), Error::UnknownRun { feed: "customers" }),
                "{error}"
            );
            let deleted = *forgotten.as_ref().unwrap();
            assert_eq!(deleted, 1 + 3 + 1, "the open transaction's rows go too");
            assert_eq!(runs().await?, []);
            assert_eq!(staged().await?, []);
            assert_eq!(quarantine().await?, []);
            assert_eq!(customers().await?.len(), 2, "the committed batch stays");
            Ok(())
        })
        .await;
}

/// The customers of `many(60)` that a run wrote, each stamped with the run. Its `finish` deletes the
/// rows of the other runs.
struct Latest;

impl Feed for Latest {
    const NAME: &'static str = "latest";
    const SUPERSEDES: bool = true;
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(many(60))
    }

    fn input(&self, record: &Record) -> Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    fn key(&self, row: &CustomerInput) -> Option<String> {
        Some(row.external_id.clone())
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let rows: Vec<_> = rows
            .into_iter()
            .map(|row| {
                values! {
                    tenant_id: "",
                    external_id: row.external_id,
                    email: row.email,
                    run_id: batch.run(),
                }
            })
            .collect();
        db::table("synced_customers")
            .upsert(rows, ["tenant_id", "external_id"], ["email", "run_id"])
            .await?;
        Ok(())
    }

    async fn finish(&self, run: &redhaven_conveyance::Run) -> laravel::Result<()> {
        db::table("synced_customers")
            .filter(col("run_id").ne(run.id()))
            .delete()
            .await?;
        Ok(())
    }

    fn batch_size(&self) -> usize {
        5
    }
}

#[laravel::test]
async fn of_many_runs_at_once_the_newest_one_leaves_its_rows() {
    let deployment = Deployment::new("superseded");
    deployment
        .run(deployment.configure().create(), async || {
            let mut ids = Vec::new();
            for _ in 0..8 {
                ids.push(start(&Latest).await?);
            }
            let newest = *ids.last().unwrap();

            let reports: Vec<laravel::Result<Report>> = together(
                ids.into_iter()
                    .map(|id| async move { resume(&Latest, id).await }),
            )
            .await;

            for report in &reports[..7] {
                if let Err(error) = report {
                    assert!(error.is::<redhaven_conveyance::Superseded>(), "{error}");
                }
            }
            let last = reports.last().unwrap().as_ref().unwrap();
            assert_eq!((last.run, last.read), (newest, 60));
            let rows: Vec<(String, String, laravel::str::Uuid)> = db::table("synced_customers")
                .select(["external_id", "email", "run_id"])
                .get()
                .await?;
            assert!(rows.iter().all(|row| row.2 == newest), "{rows:?}");
            let mut emails: Vec<_> = rows.into_iter().map(|row| (row.0, row.1)).collect();
            emails.sort();
            let mut expected = last_emails(60);
            expected.sort();
            assert_eq!(emails, expected);
            Ok(())
        })
        .await;
}

/// The feed of `ImportCustomers`, mended: it gives each invalid email a valid one.
struct Mended;

impl Feed for Mended {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        panic!("a retry reads no source")
    }

    fn input(&self, record: &Record) -> Value {
        let mended = record.clone().with("Email", "mended@example.com");
        ImportCustomers::of(CUSTOMERS).input(&mended)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        3
    }
}

#[laravel::test]
async fn many_retries_of_one_run_write_each_rejected_record_once() {
    let deployment = Deployment::new("retried");
    deployment
        .run(deployment.configure().create(), async || {
            let id = run(&ImportCustomers::of(many(240))).await?.run;

            let reports: Vec<laravel::Result<Report>> =
                together((0..8).map(|_| async move { retry_rejected(&Mended, id).await })).await;

            for report in reports {
                assert_eq!(counts(&report?), (240, 240, 0));
            }
            assert_eq!(quarantine().await?, []);
            let mended = customers().await?;
            let mended = mended.iter().filter(|row| row.2 == "mended@example.com");
            assert_eq!(mended.count(), 34);
            Ok(())
        })
        .await;
}

/// `Mended`, where another retry of the run does all of it just before the first read of the
/// rejected records, once this retry read the run's counts.
struct Overtaken {
    run: laravel::str::Uuid,
    before: AtomicUsize,
}

impl Feed for Overtaken {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Mended.source()
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        Mended.write(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        if self.before.fetch_add(1, Ordering::Relaxed) == 0 {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(retry_rejected(&Mended, self.run))
            })
            .unwrap();
        }
        3
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_that_another_one_overtakes_returns_the_counts_of_now() {
    let deployment = Deployment::new("overtaken");
    deployment
        .run(deployment.configure().create(), async || {
            let id = run(&ImportCustomers::of(many(21))).await?.run;

            let feed = Overtaken {
                run: id,
                before: AtomicUsize::new(0),
            };
            let report = retry_rejected(&feed, id).await?;

            assert_eq!(counts(&report), (21, 21, 0));
            Ok(())
        })
        .await;
}

/// The write of the retry has begun. Its transaction is open, and holds the records that it
/// rejected again.
static RETRYING: Notify = Notify::const_new();

/// `Mended`, whose write holds the transaction open for a while. The seats of two records of
/// `CUSTOMERS` are still wrong.
struct SlowRetry;

impl Feed for SlowRetry {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Mended.source()
    }

    fn input(&self, record: &Record) -> Value {
        Mended.input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        Mended.write(rows, batch).await?;
        RETRYING.notify_one();
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        Ok(())
    }
}

#[laravel::test]
async fn a_run_that_is_forgotten_during_a_retry_leaves_no_rejected_record_behind() {
    let half_an_hour = std::time::Duration::from_mins(30);
    for (name, age, runs_left) in [
        ("kept", half_an_hour, 1),
        ("gone", std::time::Duration::ZERO, 0),
    ] {
        let deployment = Deployment::new(name);
        deployment
            .run(deployment.configure().create(), async || {
                let id = run(&ImportCustomers::of(CUSTOMERS)).await?.run;
                let an_hour_ago = laravel::now()
                    .timestamp()
                    .checked_sub(std::time::Duration::from_hours(1))?;
                db::table("conveyance_runs")
                    .update(values! { updated_at: an_hour_ago })
                    .await?;

                let done = together([true, false].map(|retries| async move {
                    if retries {
                        return retry_rejected(&SlowRetry, id).await.map(|_| 0);
                    }
                    soon(RETRYING.notified()).await;
                    forget_runs::<ImportCustomers>(age).await
                }))
                .await;

                let [retried, forgotten] = &done[..] else {
                    panic!("the retry and the cleanup are done: {done:?}");
                };
                if let Err(error) = retried {
                    assert!(
                        matches!(conveyance(error), Error::UnknownRun { .. }),
                        "{error}"
                    );
                }
                assert_eq!(*forgotten.as_ref().unwrap(), 1 - runs_left);
                assert_eq!(
                    runs().await?.len() as u64,
                    runs_left,
                    "at least {age:?} old"
                );
                let rejected = quarantine().await?.len();
                if runs_left == 0 {
                    assert_eq!(rejected, 0, "at least {age:?} old");
                } else if driver() == Driver::Postgres {
                    // The other databases show the cleanup the records that the retry put back.
                    assert_eq!(rejected, 2, "a run that stays keeps its records");
                }
                let written = customers().await?.len();
                assert_eq!(written, 3, "the batch of the retry stays");
                forget_runs::<ImportCustomers>(std::time::Duration::ZERO).await?;
                assert_eq!(quarantine().await?, [], "the next cleanup takes the rest");
                Ok(())
            })
            .await;
    }
}
