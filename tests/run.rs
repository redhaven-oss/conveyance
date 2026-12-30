//! A run of a feed from its start to its end, and from each point where it can stop. The program
//! has no tenancy package, so the work outside a tenant has the runs of no tenant.

mod common;

use common::*;
use laravel::config::filesystems::{LaravelCloudDisk, LocalDisk, ReadThroughDisk};
use laravel::db::{self, ErrorKind, col, values};
use laravel::http::StatusCode;
use laravel::http::client::{self, Request};
use laravel::time::SignedDuration;
use laravel::validation::InvalidInput;
use redhaven_conveyance::{
    Batch, Cancelled, Csv, Error, Feed, Mapped, MissingColumns, NotDone, OtherVersion, Parquet,
    Record, Records, RunsPage, RunsQuery, Source, State, Superseded, TooManyRejected, Xlsx, cancel,
    forget_runs, forget_tenant, prune, prune_quarantine, rejected, resume, retry_rejected, run,
    start, status,
};

#[laravel::test(app = common::create)]
async fn a_run_writes_the_valid_rows_and_quarantines_the_others() -> laravel::Result<()> {
    let report = run(&ImportCustomers::of(CUSTOMERS)).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(report.attempts, 1);
    assert_eq!(customers().await?, expected_customers(""));
    assert_eq!(quarantine().await?, expected_quarantine(""));
    let all: Vec<_> = (1..=6).map(|number| (String::new(), number)).collect();
    assert_eq!(staged().await?, all);
    assert_eq!(
        runs().await?,
        [(String::new(), "done".to_owned(), 6, 6, 3, 3)]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn each_batch_size_gives_the_same_rows() -> laravel::Result<()> {
    for batch in [1, 2, 5, 6, 7, 500] {
        let tenant_id = format!("batch-{batch}");
        let feed = ImportCustomers {
            text: CUSTOMERS,
            batch,
        };

        let report = within(tenant(&tenant_id), run(&feed)).await?;

        assert_eq!(counts(&report), (6, 3, 3), "a batch of {batch}");
    }
    let rows = customers().await?;
    for batch in [1, 2, 5, 6, 7, 500] {
        let tenant_id = format!("batch-{batch}");
        let of_the_tenant: Vec<_> = rows
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(
            of_the_tenant,
            expected_customers(&tenant_id),
            "a batch of {batch}"
        );
    }
    Ok(())
}

/// The customers in one batch, with the key of their external ID. Its write keeps the ID and
/// the email of each row that it got.
struct KeyedCustomers {
    written: std::sync::Mutex<Vec<(String, String)>>,
}

impl Feed for KeyedCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    fn key(&self, row: &CustomerInput) -> Option<String> {
        Some(row.external_id.clone())
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        self.written.lock().unwrap().extend(
            rows.iter()
                .map(|row| (row.external_id.clone(), row.email.clone())),
        );
        write_customers(rows, batch).await
    }
}

#[laravel::test(app = common::create)]
async fn a_write_gets_the_last_row_of_each_key_of_its_batch() -> laravel::Result<()> {
    let feed = KeyedCustomers {
        written: std::sync::Mutex::default(),
    };

    let report = run(&feed).await?;

    assert_eq!(
        *feed.written.lock().unwrap(),
        [
            ("C-2".to_owned(), "grace@example.com".to_owned()),
            ("C-1".to_owned(), "ada@analytical.example".to_owned()),
        ]
    );
    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(customers().await?, expected_customers(""));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_source_without_records_ends_the_run_at_once() -> laravel::Result<()> {
    let report = run(&ImportCustomers::of("Customer ID,Email,Name,Seats\n")).await?;

    assert_eq!(counts(&report), (0, 0, 0));
    assert_eq!(
        runs().await?,
        [(String::new(), "done".to_owned(), 0, 0, 0, 0)]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_that_is_done_resumes_as_its_report_and_writes_nothing() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let first = run(&feed).await?;
    let attempts = attempts();

    let again = resume(&feed, first.run).await?;

    assert_eq!(again, first);
    let writes: Vec<_> = attempts
        .lock()
        .unwrap()
        .iter()
        .filter(|sql| !sql.to_ascii_lowercase().starts_with("select"))
        .filter(|sql| !sql.to_ascii_lowercase().starts_with("update"))
        .cloned()
        .collect();
    assert_eq!(writes, Vec::<String>::new());
    assert_eq!(
        runs().await?,
        [(String::new(), "done".to_owned(), 6, 6, 3, 3)]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_outage_at_any_statement_resumes_with_each_record_applied_once() -> laravel::Result<()> {
    let mut stopped = 0;
    for at in 0..40 {
        let tenant_id = format!("at-{at}");
        let feed = ImportCustomers::of(CUSTOMERS);
        let id = within(tenant(&tenant_id), start(&feed)).await?;
        let outages = outage(at, false);

        let mut report = None;
        let mut errors = Vec::new();
        let mut after_the_end = 0;
        for _ in 0..3 {
            match within(tenant(&tenant_id), resume(&feed, id)).await {
                Ok(done) => {
                    report = Some(done);
                    break;
                }
                Err(error) => {
                    errors.push(error);
                    // An error after the run's end, in the read of the done row: the next resume
                    // finds the run done, and claims it no more.
                    let status: Option<(String,)> = db::table("conveyance_runs")
                        .select(["status"])
                        .filter(col("id").eq(id))
                        .first()
                        .await?;
                    after_the_end += usize::from(status.is_some_and(|(status,)| status == "done"));
                }
            }
        }
        outages.end();

        let report =
            report.unwrap_or_else(|| panic!("the run of {tenant_id} never ended: {errors:?}"));
        for error in &errors {
            assert!(error.is::<Outage>(), "{error}");
        }
        stopped += errors.len();
        assert_eq!(counts(&report), (6, 3, 3), "{tenant_id}");
        // An error at the first two statements, the read of the run's status and the claim,
        // stops the attempt before it claims the run.
        let claimed = errors.len() - usize::from(at <= 1) - after_the_end;
        assert_eq!(
            report.attempts,
            1 + u64::try_from(claimed).unwrap(),
            "{tenant_id}"
        );
        let rows = customers().await?;
        let of_the_tenant: Vec<_> = rows
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(of_the_tenant, expected_customers(&tenant_id));
        let quarantined = quarantine().await?;
        let of_the_tenant: Vec<_> = quarantined
            .into_iter()
            .filter(|row| row.0 == tenant_id)
            .collect();
        assert_eq!(of_the_tenant, expected_quarantine(&tenant_id));
    }

    assert!(stopped > 15, "the outages stopped {stopped} attempts");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_failed_attempt_keeps_its_error_until_the_run_is_done() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;
    let other = start(&feed).await?;
    outage(5, false);

    let error = resume(&feed, id)
        .await
        .expect_err("the outage stops the attempt");

    assert!(error.is::<Outage>(), "{error}");
    let row = |id| async move {
        db::table("conveyance_runs")
            .select(["status", "error"])
            .filter(col("id").eq(id))
            .first::<(String, Option<String>)>()
            .await
    };
    let (status, message) = row(id).await?.unwrap();
    assert_eq!(status, "failed");
    assert_eq!(message.as_deref(), Some("the test stopped this statement"));
    assert_eq!(row(other).await?, Some(("pending".to_owned(), None)));

    let report = resume(&feed, id).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(report.attempts, 2);
    assert_eq!(row(id).await?, Some(("done".to_owned(), None)));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_status_read_gives_a_pending_run_then_the_report_of_the_done_run() -> laravel::Result<()>
{
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;

    let pending = status::<ImportCustomers>(id).await?.expect("the run");
    let report = resume(&feed, id).await?;
    let done = status::<ImportCustomers>(id).await?.expect("the run");

    assert_eq!(pending.state, State::Pending);
    assert_eq!(
        (counts(&pending.report), pending.report.attempts),
        ((0, 0, 0), 0)
    );
    assert_eq!(pending.finished_at, None);
    assert_eq!(done.state, State::Done);
    assert_eq!(done.report, report);
    assert_eq!(done.error, None);
    assert!(done.started_at <= done.updated_at);
    assert_eq!(done.finished_at, Some(done.updated_at));
    Ok(())
}

/// The customers' import, whose write fails from the record `from` on.
struct FailsFrom {
    from: u64,
}

impl Feed for FailsFrom {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        if batch.first() >= self.from {
            return Err(Outage.into());
        }
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

/// Each column of the run's row that a run changes.
async fn row_of(id: laravel::str::Uuid) -> laravel::Result<Option<RunRow>> {
    db::table("conveyance_runs")
        .select([
            "status",
            "cursor",
            "exhausted",
            "fetched",
            "applied",
            "written",
            "rejected",
            "attempts",
            "error",
            "started_at",
            "updated_at",
            "finished_at",
        ])
        .filter(col("id").eq(id))
        .first()
        .await
}

type RunRow = (
    String,
    Option<String>,
    bool,
    i64,
    i64,
    i64,
    i64,
    i64,
    Option<String>,
    laravel::time::Timestamp,
    laravel::time::Timestamp,
    Option<laravel::time::Timestamp>,
);

#[laravel::test(app = common::create)]
async fn a_failed_run_reads_as_failed_with_its_committed_batches_and_its_error_and_stays_as_it_is()
-> laravel::Result<()> {
    let feed = FailsFrom { from: 5 };
    let id = start(&feed).await?;
    let _ = resume(&feed, id).await.expect_err("the write fails");
    let before = row_of(id).await?;
    let attempts = attempts();

    let failed = status::<FailsFrom>(id).await?.expect("the run");

    assert_eq!(failed.state, State::Failed);
    assert_eq!(
        (counts(&failed.report), failed.report.attempts),
        ((6, 2, 2), 1)
    );
    assert_eq!(
        failed.error.as_deref(),
        Some("the test stopped this statement")
    );
    assert_eq!(failed.finished_at, None);
    let statements = attempts.lock().unwrap().clone();
    assert_eq!(statements.len(), 1, "{statements:?}");
    assert!(statements[0].starts_with("select "), "{statements:?}");
    assert_eq!(row_of(id).await?, before);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_crashed_run_reads_as_running_with_its_committed_batches() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;
    let outages = outage(8, true);
    let _ = resume(&feed, id)
        .await
        .expect_err("the outage stops the attempt");
    outages.end();

    let crashed = status::<ImportCustomers>(id).await?.expect("the run");

    let (status, _, _, fetched, applied, written, rejected, attempts, error, _, _, _) =
        row_of(id).await?.expect("the row");
    assert_eq!((status.as_str(), error), ("running", None));
    assert!(applied > 0, "a batch was committed");
    assert_eq!(crashed.state, State::Running);
    assert_eq!(crashed.error, None);
    let signed = |count: u64| i64::try_from(count).unwrap();
    assert_eq!(
        (
            signed(crashed.report.read),
            signed(crashed.report.written),
            signed(crashed.report.rejected),
            signed(crashed.report.attempts)
        ),
        (fetched, written, rejected, attempts)
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_transaction_that_the_database_cancels_runs_again_in_the_same_attempt()
-> laravel::Result<()> {
    for kind in [ErrorKind::Deadlock, ErrorKind::SerializationFailure] {
        let tenant_id = format!("{kind:?}");
        let feed = Cancels::of(4, kind, None);

        let report = Box::pin(within(tenant(&tenant_id), run(&feed))).await?;

        assert_eq!((counts(&report), report.attempts), ((6, 3, 3), 1));
        let (rows, rejected) = rows_of(&tenant_id).await?;
        assert_eq!(rows, expected_customers(&tenant_id));
        assert_eq!(rejected, expected_quarantine(&tenant_id));
        let call = |first: u64, ids: &[&str]| {
            let ids: Vec<String> = ids.iter().map(|&id| id.to_owned()).collect();
            vec![(first, ids); 5]
        };
        assert_eq!(
            *feed.calls.lock().unwrap(),
            [call(1, &["C-1", "C-2"]), call(5, &["C-1"]), call(0, &[])].concat(),
            "each write gets the same rows again"
        );
        assert_eq!(
            *feed.after.lock().unwrap(),
            [1, 3, 5],
            "once for each batch"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_transaction_that_the_database_cancels_ten_times_in_a_row_fails_the_attempt()
-> laravel::Result<()> {
    let feed = Cancels::of(10, ErrorKind::Deadlock, None);
    let id = start(&feed).await?;

    let _ = resume(&feed, id).await.expect_err("the tenth cancel stops");

    assert_eq!(feed.calls.lock().unwrap().len(), 10);
    assert_eq!(customers().await?, vec![]);
    let failed = status::<Cancels>(id).await?.expect("the run");
    assert_eq!((failed.state, failed.report.attempts), (State::Failed, 1));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_error_that_cancels_no_transaction_fails_the_attempt_at_once() -> laravel::Result<()> {
    let feed = Cancels::of(1, ErrorKind::CheckViolation, Some(3819));

    let _ = run(&feed).await.expect_err("the check fails");

    assert_eq!(feed.calls.lock().unwrap().len(), 1);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cancel_inside_a_transaction_of_the_caller_goes_to_the_caller() -> laravel::Result<()> {
    let feed = Cancels::of(1, ErrorKind::Deadlock, None);

    let _ = Box::pin(db::transaction(async |_| run(&feed).await))
        .await
        .expect_err("the caller's transaction is cancelled too");

    assert_eq!(feed.calls.lock().unwrap().len(), 1);
    assert_eq!(runs().await?, vec![]);
    Ok(())
}

/// The customers of `CUSTOMERS`, whose feed has the version `V`, or none for 0. With `fails`, its
/// write fails after the first batch.
struct Versioned<const V: u32> {
    fails: bool,
}

impl<const V: u32> Feed for Versioned<V> {
    const NAME: &'static str = "customers";
    const VERSION: Option<u32> = if V == 0 { None } else { Some(V) };
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        if self.fails && batch.first() > 1 {
            return Err(Outage.into());
        }
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_resume_by_a_feed_of_another_version_applies_nothing_and_says_so() -> laravel::Result<()>
{
    let id = start(&Versioned::<1> { fails: true }).await?;
    let _ = resume(&Versioned::<1> { fails: true }, id)
        .await
        .expect_err("the second write fails");
    let before = (runs().await?, staged().await?, customers().await?);

    let error = resume(&Versioned::<2> { fails: false }, id)
        .await
        .expect_err("version 1 started the run");

    let refused: &OtherVersion = error.downcast_ref().expect("a refusal");
    assert_eq!(
        (refused.feed, refused.started, refused.version),
        ("customers", Some(1), 2)
    );
    let message = "a run of the feed `customers` started with version 1, and the feed now has \
                   version 2; start a new run, or resume the run with the code that started it";
    assert_eq!(error.to_string(), message);
    assert_eq!((runs().await?, staged().await?, customers().await?), before);
    let refused = status::<Versioned<2>>(id).await?.expect("the run");
    assert_eq!((refused.state, refused.report.attempts), (State::Failed, 1));
    assert_eq!(refused.error.as_deref(), Some(message));

    let report = resume(&Versioned::<1> { fails: false }, id).await?;
    assert_eq!((counts(&report), report.attempts), ((6, 3, 3), 2));
    let done = resume(&Versioned::<2> { fails: false }, id).await?;
    assert_eq!(done, report, "a done run applies nothing more");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_without_a_version_is_refused_only_by_a_feed_with_one() -> laravel::Result<()> {
    let feed = Versioned::<0> { fails: false };
    let old = start(&feed).await?;

    let error = resume(&Versioned::<1> { fails: false }, old)
        .await
        .expect_err("no version started the run");

    assert!(
        error.to_string().contains("started with no version"),
        "{error}"
    );
    assert_eq!(counts(&resume(&feed, old).await?), (6, 3, 3));
    let new = start(&Versioned::<1> { fails: false }).await?;
    assert_eq!(counts(&resume(&feed, new).await?), (6, 3, 3));
    let unknown = resume(&Versioned::<1> { fails: false }, laravel::str::uuid7())
        .await
        .unwrap_err();
    assert!(matches!(conveyance(&unknown), Error::UnknownRun { .. }));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feed_without_a_version_never_names_the_column_of_the_version() -> laravel::Result<()> {
    let attempts = attempts();

    run(&Versioned::<0> { fails: false }).await?;

    let statements = attempts.lock().unwrap().clone();
    let naming = |text: &str| statements.iter().filter(|sql| sql.contains(text)).count();
    assert!(naming("conveyance_runs") > 0);
    assert_eq!(naming("version"), 0, "{statements:?}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_status_read_of_another_feed_or_an_unknown_id_is_no_run() -> laravel::Result<()> {
    let id = start(&ImportCustomers::of(CUSTOMERS)).await?;

    assert_eq!(status::<ImportPlans>(id).await?, None);
    assert_eq!(
        status::<ImportCustomers>(laravel::str::uuid7()).await?,
        None
    );
    assert!(status::<ImportCustomers>(id).await?.is_some());
    Ok(())
}

/// The IDs of the runs of a page, in its order.
fn ids(page: &RunsPage) -> Vec<laravel::str::Uuid> {
    page.runs.iter().map(|status| status.report.run).collect()
}

/// The page of the customers' runs that `query` asks for.
async fn listed(query: RunsQuery) -> laravel::Result<RunsPage> {
    redhaven_conveyance::runs::<ImportCustomers>(query).await
}

#[laravel::test(app = common::create)]
async fn the_pages_of_the_runs_have_each_run_once_from_the_newest_also_when_many_start_at_once(
    app: laravel::Application,
) -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    app.freeze_time();
    let mut started = Vec::new();
    for _ in 0..3 {
        let mut at_once = Vec::new();
        for _ in 0..35 {
            at_once.push(start(&feed).await?);
        }
        at_once.sort_unstable();
        started.extend(at_once);
        app.travel(std::time::Duration::from_secs(1));
    }
    started.reverse();

    let first = listed(RunsQuery::default()).await?;
    let between = start(&feed).await?;
    let second = listed(RunsQuery::default().after(first.next.clone().unwrap())).await?;
    let third = listed(RunsQuery::default().after(second.next.clone().unwrap())).await?;

    assert_eq!(ids(&first), started[..50]);
    assert_eq!(ids(&second), started[50..100]);
    assert_eq!(ids(&third), started[100..]);
    assert_eq!(third.next, None);
    assert_eq!(ids(&listed(RunsQuery::default()).await?)[0], between);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_full_last_page_of_runs_has_no_next_and_no_run_is_an_empty_page() -> laravel::Result<()> {
    let empty = listed(RunsQuery::default()).await?;
    for _ in 0..50 {
        start(&ImportCustomers::of(CUSTOMERS)).await?;
    }

    let full = listed(RunsQuery::default()).await?;

    assert_eq!((empty.runs.len(), empty.next), (0, None));
    assert_eq!((full.runs.len(), full.next), (50, None));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_list_of_runs_filters_by_the_state_that_a_status_has() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let pending = start(&feed).await?;
    let done = run(&feed).await?.run;
    let failed = start(&FailsFrom { from: 1 }).await?;
    let _ = resume(&FailsFrom { from: 1 }, failed)
        .await
        .expect_err("the write fails");
    let running = start(&feed).await?;
    let unknown = start(&feed).await?;
    for (id, status) in [(running, "running"), (unknown, "paused")] {
        db::table("conveyance_runs")
            .filter(col("id").eq(id))
            .update(values! { status: status })
            .await?;
    }

    for (state, mut expected) in [
        (State::Pending, vec![pending]),
        (State::Running, vec![running, unknown]),
        (State::Failed, vec![failed]),
        (State::Done, vec![done]),
    ] {
        let page = listed(RunsQuery::default().state(state)).await?;

        let mut found = ids(&page);
        found.sort_unstable();
        expected.sort_unstable();
        assert_eq!(found, expected, "{state:?}");
        for listed in page.runs {
            assert_eq!(listed.state, state);
            let read = status::<ImportCustomers>(listed.report.run).await?;
            assert_eq!(read, Some(listed));
        }
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_list_of_runs_finds_the_runs_that_nothing_changed_for_a_time(
    app: laravel::Application,
) -> laravel::Result<()> {
    use std::time::Duration;

    let feed = ImportCustomers::of(CUSTOMERS);
    app.freeze_time();
    let crashed = start(&feed).await?;
    let outages = outage(8, true);
    let _ = resume(&feed, crashed)
        .await
        .expect_err("the outage stops the attempt");
    outages.end();
    let old = start(&feed).await?;
    app.travel(Duration::from_hours(1));
    let resumed = start(&feed).await?;
    app.travel(Duration::from_hours(1));
    let _ = resume(&FailsFrom { from: 1 }, resumed)
        .await
        .expect_err("the write fails");
    let unchanged = |time| RunsQuery::default().unchanged_for(time);

    let running = listed(unchanged(Duration::from_hours(2)).state(State::Running)).await?;
    let mut both = ids(&listed(unchanged(Duration::from_hours(2))).await?);
    both.sort_unstable();
    let mut expected = [crashed, old];
    expected.sort_unstable();

    assert_eq!(ids(&running), [crashed]);
    assert_eq!(both, expected);
    assert_eq!(ids(&listed(unchanged(Duration::ZERO)).await?).len(), 3);
    for longer in [
        Duration::from_secs(2 * 3_600 + 1),
        Duration::from_hours(24 * 365 * 3_000),
        Duration::MAX,
    ] {
        let page = listed(unchanged(longer)).await?;
        assert_eq!((page.runs, page.next), (Vec::new(), None), "{longer:?}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_list_has_the_runs_of_its_feed_and_tenant_alone_and_a_position_reaches_no_other()
-> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let own = start(&Versioned::<1> { fails: false }).await?;
    let acme = within(tenant("acme"), start(&feed)).await?;
    let plans = start(&ImportPlans { text: CUSTOMERS }).await?;
    let newest = RunsQuery::default().after(format!("253402000000000000-{own}"));

    for query in [RunsQuery::default(), newest] {
        assert_eq!(ids(&listed(query.clone()).await?), [own], "of each version");
        let theirs = within(tenant("acme"), listed(query.clone())).await?;
        assert_eq!(ids(&theirs), [acme]);
        let other = redhaven_conveyance::runs::<ImportPlans>(query).await?;
        assert_eq!(ids(&other), [plans]);
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_position_that_no_page_gave_is_a_422_before_any_sql() -> laravel::Result<()> {
    let id = laravel::str::uuid7();
    let attempts = attempts();

    for broken in [
        String::new(),
        "1".to_owned(),
        id.to_string(),
        format!("-1-{id}"),
        format!("soon-{id}"),
        format!("{}-{id}", i64::MAX),
        "1-not-an-id".to_owned(),
        format!("1-{id}' or 1=1"),
    ] {
        let error = listed(RunsQuery::default().after(broken.as_str()))
            .await
            .expect_err(&broken);
        assert_eq!(error.status(), StatusCode::UNPROCESSABLE_ENTITY, "{broken}");
    }

    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_list_of_runs_is_one_read_and_leaves_each_run_as_it_is() -> laravel::Result<()> {
    let feed = FailsFrom { from: 5 };
    let id = start(&feed).await?;
    let _ = resume(&feed, id).await.expect_err("the write fails");
    let before = row_of(id).await?;
    let attempts = attempts();

    let page = listed(RunsQuery::default()).await?;

    let statements = attempts.lock().unwrap().clone();
    assert_eq!(ids(&page), [id]);
    assert_eq!(statements.len(), 1, "{statements:?}");
    assert!(statements[0].starts_with("select "), "{statements:?}");
    assert!(!statements[0].contains(" for "), "{statements:?}");
    assert_eq!(row_of(id).await?, before);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_of_another_feed_or_tenant_is_unknown() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;

    let errors = [
        resume(&ImportPlans { text: CUSTOMERS }, id)
            .await
            .unwrap_err(),
        within(tenant("acme"), resume(&feed, id)).await.unwrap_err(),
        resume(&feed, laravel::str::uuid7()).await.unwrap_err(),
    ];

    for error in &errors {
        assert!(
            matches!(
                conveyance(error),
                Error::UnknownRun {
                    feed: "customers" | "plans"
                }
            ),
            "{error}"
        );
        assert_eq!(error.status(), StatusCode::NOT_FOUND);
    }
    assert_eq!(
        runs().await?,
        [(String::new(), "pending".to_owned(), 0, 0, 0, 0)]
    );
    Ok(())
}

struct Unnamed;

impl Feed for Unnamed {
    const NAME: &'static str = "";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }
}

#[laravel::test(app = common::create)]
async fn a_feed_without_a_stored_name_stops_before_any_sql() -> laravel::Result<()> {
    let attempts = attempts();

    let started = start(&Unnamed).await.unwrap_err();
    let resumed = resume(&Unnamed, laravel::str::uuid7()).await.unwrap_err();

    for error in [started, resumed] {
        assert!(
            matches!(conveyance(&error), Error::InvalidName { name: "" }),
            "{error}"
        );
    }
    assert_eq!(*attempts.lock().unwrap(), Vec::<String>::new());
    Ok(())
}

/// The customers of a CSV file.
struct ImportFile {
    path: String,
}

impl Feed for ImportFile {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::file(&self.path)
    }

    fn input(&self, record: &redhaven_conveyance::Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

fn file(name: &str, text: &str) -> String {
    let directory = format!("{}/run", env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&directory).unwrap();
    let path = format!("{directory}/{name}.csv");
    std::fs::write(&path, text).unwrap();
    path
}

#[laravel::test(app = common::create)]
async fn a_run_reads_a_file_and_stops_when_the_file_changed() -> laravel::Result<()> {
    let whole = ImportFile {
        path: file("whole", CUSTOMERS),
    };
    let report = run(&whole).await?;
    assert_eq!(counts(&report), (6, 3, 3));

    let path = file("changing", CUSTOMERS);
    let feed = ImportFile { path: path.clone() };
    let id = start(&feed).await?;
    outage(6, false);
    let stopped = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    assert!(stopped.is::<Outage>(), "{stopped}");
    std::fs::write(&path, format!("{CUSTOMERS}C-9,linus@example.com,Linus,2\n")).unwrap();

    let error = resume(&feed, id).await.expect_err("the file changed");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { .. }),
        "{error}"
    );
    assert!(error.to_string().contains("start a new run"), "{error}");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_stops_when_one_byte_of_its_file_changed_in_place() -> laravel::Result<()> {
    let path = file("edited", CUSTOMERS);
    let read = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_766_000_000);
    std::fs::File::options()
        .write(true)
        .open(&path)?
        .set_modified(read)?;
    let feed = ImportFile { path: path.clone() };
    let id = start(&feed).await?;
    outage(6, false);
    let stopped = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    assert!(stopped.is::<Outage>(), "{stopped}");
    std::fs::write(&path, CUSTOMERS.replace("C-5", "C-6"))?;
    std::fs::File::options()
        .write(true)
        .open(&path)?
        .set_modified(read + std::time::Duration::from_secs(1))?;

    let error = resume(&feed, id)
        .await
        .expect_err("a byte of the file changed");

    assert!(
        matches!(
            conveyance(&error),
            Error::SourceChanged { change }
                if change == "its time of last change was 1766000000000000000, and is \
                    1766000001000000000, in nanoseconds since 1970"
        ),
        "{error}"
    );
    assert_eq!(
        customers().await?,
        vec![
            customer("", "C-1", "ada@example.com", 12),
            customer("", "C-2", "grace@example.com", 3)
        ]
    );
    Ok(())
}

/// Writes `text` to the file at `path`, with the time of last change `changed`.
fn write_at(path: &std::path::Path, text: &str, changed: std::time::SystemTime) {
    std::fs::write(path, text).unwrap();
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(changed)
        .unwrap();
}

/// A time of last change in whole seconds, as a coarse clock of a file system gives it.
fn whole_seconds(since: std::time::Duration) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_secs(since.as_secs())
}

#[laravel::test(app = common::create)]
async fn a_change_of_a_file_during_a_read_of_it_fails_the_read() -> laravel::Result<()> {
    let at = |seconds| std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds);
    let path = std::path::PathBuf::from(file("during", CUSTOMERS));
    let source = Csv::file(&path);

    // On a busy machine, a read can end before the change. Then another read gets the change.
    let mut failed = None;
    for _ in 0..20 {
        write_at(&path, CUSTOMERS, at(1_766_000_000));
        let (read, ()) = tokio::join!(source.read(None, 2), async {
            write_at(&path, &CUSTOMERS.replace("Ada", "Eva"), at(1_766_000_001));
        });
        failed = read.err();
        if failed.is_some() {
            break;
        }
    }

    let error = failed.expect("the file changed after the read checked its time");
    assert!(
        matches!(conveyance(&error), Error::SourceChanged { .. }),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_first_read_waits_until_no_change_can_keep_the_time_of_its_file() -> laravel::Result<()> {
    let changed = whole_seconds(std::time::UNIX_EPOCH.elapsed()?);
    let path = std::path::PathBuf::from(file("racy", CUSTOMERS));
    write_at(&path, CUSTOMERS, changed);
    let source = Csv::file(&path);
    let soon = std::time::Duration::from_millis(100);

    let (read, ()) = tokio::join!(source.read(None, 1), async {
        tokio::time::sleep(soon).await;
        write_at(&path, &CUSTOMERS.replace("Ada", "Eva"), changed);
    });

    let read = read?;
    assert_eq!(read.records[0].get("Name"), Some("Eva Lovelace"));
    let second = source.read(Some(&read.cursor), 1).await?;
    assert_eq!(second.records[0].get("Customer ID"), Some("C-2"));

    let (read, ()) = tokio::join!(source.read(None, 1), async {
        tokio::time::sleep(soon).await;
        write_at(
            &path,
            CUSTOMERS,
            changed - std::time::Duration::from_secs(1),
        );
    });
    let error = read.expect_err("the time of the file changed during the wait");
    assert!(
        matches!(conveyance(&error), Error::SourceChanged { .. }),
        "{error}"
    );
    Ok(())
}

/// Changes one digit of the time that the workbook `book` has for its first file, which no reader
/// checks.
fn flip_a_date(book: &mut [u8]) {
    book[10] ^= 1;
}

/// Changes one letter of the name of the writer that the footer of the Parquet file `file` holds.
fn flip_the_creator(file: &mut [u8]) {
    let name = b"parquet-rs";
    let at = file
        .windows(name.len())
        .rposition(|window| window == name)
        .unwrap();
    file[at] = b'P';
}

/// The first two records of `source`, whose content is `CUSTOMERS`, then the rest, from the
/// cursor of the first read, and from the one that 0.2.7 wrote. Then the error of `changed`, with
/// another content of the same length, from the cursor of the first read.
async fn read_of_a_memory(
    source: impl Source,
    changed: impl Source,
) -> laravel::Result<laravel::Error> {
    let first = source.read(None, 2).await?;
    let (old, mark) = first.cursor.rsplit_once('@').unwrap();
    assert!(mark.starts_with('#'), "{mark}");
    for cursor in [old, &first.cursor] {
        let rest = source.read(Some(cursor), 10).await?;
        assert_eq!(rest.records.len(), 4, "{cursor} {rest:?}");
        assert_eq!(rest.records[0].get("Customer ID"), Some("C-3"));
    }
    changed.read(Some(old), 2).await?;

    Ok(changed
        .read(Some(&first.cursor), 2)
        .await
        .expect_err("the content changed"))
}

#[laravel::test(app = common::create)]
async fn a_change_of_a_content_in_memory_that_keeps_its_length_stops_the_read()
-> laravel::Result<()> {
    let changed = CUSTOMERS.replace("Ada", "Eva");
    let mut book = workbook(CUSTOMERS);
    let mut file = parquet(CUSTOMERS);
    let sources = [
        read_of_a_memory(Csv::text(CUSTOMERS), Csv::text(changed)).await?,
        {
            let first = Xlsx::bytes(book.clone()).sheet("Customers");
            flip_a_date(&mut book);
            read_of_a_memory(first, Xlsx::bytes(book).sheet("Customers")).await?
        },
        {
            let first = Parquet::bytes(file.clone());
            flip_the_creator(&mut file);
            read_of_a_memory(first, Parquet::bytes(file)).await?
        },
    ];

    for error in sources {
        assert!(
            matches!(conveyance(&error), Error::SourceChanged { change } if change.starts_with("the hash of its content")),
            "{error}"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_missing_file_stops_the_run_and_names_the_file() -> laravel::Result<()> {
    let feed = ImportFile {
        path: format!("{}/run/missing.csv", env!("CARGO_TARGET_TMPDIR")),
    };

    let error = run(&feed).await.expect_err("there is no file");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message.contains("missing.csv")),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cursor_that_the_source_didn_t_write_stops_the_run() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;
    db::table("conveyance_runs")
        .filter(col("id").eq(id))
        .update(values! { cursor: "page-2" })
        .await?;

    let error = resume(&feed, id)
        .await
        .expect_err("the cursor is no CSV cursor");

    assert!(
        matches!(conveyance(&error), Error::InvalidCursor { cursor } if cursor == "page-2"),
        "{error}"
    );
    Ok(())
}

/// The customers of a sheet of an XLSX workbook.
struct ImportWorkbook {
    source: Xlsx,
    batch: usize,
}

impl Feed for ImportWorkbook {
    const NAME: &'static str = "customers";
    type Source = Xlsx;
    type Input = CustomerInput;

    fn source(&self) -> Xlsx {
        self.source.clone()
    }

    fn input(&self, record: &redhaven_conveyance::Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        self.batch
    }
}

fn workbook_file(name: &str, text: &str) -> String {
    let directory = format!("{}/run", env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&directory).unwrap();
    let path = format!("{directory}/{name}.xlsx");
    std::fs::write(&path, workbook(text)).unwrap();
    path
}

#[laravel::test(app = common::create)]
async fn a_run_of_a_workbook_gives_the_rows_and_quarantine_of_the_csv() -> laravel::Result<()> {
    let path = workbook_file("customers", CUSTOMERS);
    let bytes = workbook(CUSTOMERS);
    for batch in [1, 2, 7] {
        let file = ImportWorkbook {
            source: Xlsx::file(&path).sheet("Customers"),
            batch,
        };
        let memory = ImportWorkbook {
            source: Xlsx::bytes(bytes.clone()).sheet("Customers"),
            batch,
        };

        let from_file = within(tenant(&format!("file-{batch}")), run(&file)).await?;
        let from_memory = within(tenant(&format!("memory-{batch}")), run(&memory)).await?;

        assert_eq!(counts(&from_file), (6, 3, 3), "a batch of {batch}");
        assert_eq!(counts(&from_memory), (6, 3, 3), "a batch of {batch}");
    }
    let rows = customers().await?;
    let rejected = quarantine().await?;
    for tenant_id in [
        "file-1", "file-2", "file-7", "memory-1", "memory-2", "memory-7",
    ] {
        let of_the_tenant: Vec<_> = rows
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(of_the_tenant, expected_customers(tenant_id), "{tenant_id}");
        let of_the_tenant: Vec<_> = rejected
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(of_the_tenant, expected_quarantine(tenant_id), "{tenant_id}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_of_a_workbook_stops_when_the_file_changed() -> laravel::Result<()> {
    let path = workbook_file("changing", CUSTOMERS);
    let feed = ImportWorkbook {
        source: Xlsx::file(&path).sheet("Customers"),
        batch: 2,
    };
    let id = start(&feed).await?;
    outage(6, false);
    let stopped = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    assert!(stopped.is::<Outage>(), "{stopped}");
    workbook_file(
        "changing",
        &format!("{CUSTOMERS}C-9,linus@example.com,Linus,2\n"),
    );

    let error = resume(&feed, id).await.expect_err("the file changed");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { .. }),
        "{error}"
    );
    assert_eq!(
        customers().await?,
        [
            customer("", "C-1", "ada@example.com", 12),
            customer("", "C-2", "grace@example.com", 3)
        ],
        "the first batch is written, and no record after it"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_read_of_a_workbook_from_an_earlier_cursor_reads_from_its_row() -> laravel::Result<()> {
    let source = Xlsx::bytes(workbook(CUSTOMERS)).sheet("Customers");
    let ids = |records: &Records| -> Vec<String> {
        records
            .records
            .iter()
            .filter_map(|record| record.get("Customer ID").map(str::to_owned))
            .collect()
    };

    let first = source.read(None, 2).await?;
    let second = source.read(Some(&first.cursor), 2).await?;
    let again = source.read(Some(&first.cursor), 2).await?;
    let third = source.read(Some(&again.cursor), 2).await?;

    assert_eq!(ids(&first), ["C-1", "C-2"]);
    assert_eq!(ids(&second), ["C-3", "C-4"]);
    assert_eq!(ids(&again), ["C-3", "C-4"]);
    assert_eq!(ids(&third), ["C-5", "C-1"]);
    assert!(third.end);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_duration_of_a_workbook_is_a_duration_of_an_input() -> laravel::Result<()> {
    let mut workbook = rust_xlsxwriter::Workbook::new();
    let format = rust_xlsxwriter::Format::new().set_num_format("[h]:mm:ss.000");
    let sheet = workbook.add_worksheet();
    sheet.write(0, 0, "Length")?;
    sheet.write_with_format(1, 0, 90.0 / 86_400.0, &format)?;
    sheet.write_with_format(2, 0, 90.125 / 86_400.0, &format)?;
    let source = Xlsx::bytes(workbook.save_to_buffer()?);

    let read = source.read(None, 2).await?;

    let lengths = read
        .records
        .iter()
        .map(|record| serde_json::from_value(record.text("Length")))
        .collect::<Result<Vec<SignedDuration>, _>>()?;
    assert_eq!(
        lengths,
        [
            SignedDuration::from_secs(90),
            SignedDuration::from_millis(90_125)
        ]
    );
    Ok(())
}

/// The pool of the runtime has one thread. A resume that held it between its reads would keep it
/// from each other resume. The sources drop before the runtime, which waits for its threads.
#[test]
fn a_resume_holds_no_thread_between_its_reads() -> laravel::Result<()> {
    async fn read_in_turns<S: Source>(sources: &[S]) -> laravel::Result<()> {
        let mut cursors = vec![None; sources.len()];
        for expected in [["C-1", "C-2"], ["C-3", "C-4"], ["C-5", "C-1"]] {
            for (source, cursor) in sources.iter().zip(&mut cursors) {
                let read = source.read(cursor.as_deref(), 2).await?;
                let ids: Vec<_> = read
                    .records
                    .iter()
                    .filter_map(|record| record.get("Customer ID"))
                    .collect();
                assert_eq!(ids, expected);
                *cursor = Some(read.cursor);
            }
        }
        Ok(())
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    let workbooks: Vec<_> = (0..4)
        .map(|_| Xlsx::bytes(workbook(CUSTOMERS)).sheet("Customers"))
        .collect();
    let files: Vec<_> = (0..4)
        .map(|_| Parquet::bytes(parquet_in_groups(CUSTOMERS, 6)))
        .collect();
    runtime.block_on(async {
        let app = common::create();
        let reads = app.scope(async || {
            read_in_turns(&workbooks).await?;
            read_in_turns(&files).await
        });
        tokio::time::timeout(std::time::Duration::from_secs(30), reads)
            .await
            .expect("a resume holds the one thread of the pool between its reads")
    })
}

#[laravel::test(app = common::create)]
async fn a_read_of_a_parquet_file_from_an_earlier_cursor_reads_from_its_row() -> laravel::Result<()>
{
    let source = Parquet::bytes(parquet_in_groups(CUSTOMERS, 6));
    let ids = |records: &Records| -> Vec<String> {
        records
            .records
            .iter()
            .filter_map(|record| record.get("Customer ID").map(str::to_owned))
            .collect()
    };

    let first = source.read(None, 2).await?;
    let second = source.read(Some(&first.cursor), 2).await?;
    let again = source.read(Some(&first.cursor), 2).await?;
    let third = source.read(Some(&again.cursor), 2).await?;

    assert_eq!(ids(&first), ["C-1", "C-2"]);
    assert_eq!(ids(&second), ["C-3", "C-4"]);
    assert_eq!(ids(&again), ["C-3", "C-4"]);
    assert_eq!(ids(&third), ["C-5", "C-1"]);
    assert!(third.end);
    Ok(())
}

#[laravel::input]
struct InstantInput {
    at: laravel::time::Timestamp,
}

#[laravel::input]
struct ClockInput {
    at: laravel::time::civil::DateTime,
}

#[laravel::test(app = common::create)]
async fn a_timestamp_of_a_parquet_file_decodes_as_an_instant_or_as_a_clock() -> laravel::Result<()>
{
    let nanos = arrow_array::TimestampNanosecondArray::from(vec![1_709_211_909_123_456_789]);
    let columns: [(&str, arrow_array::ArrayRef); 2] = [
        ("clock", std::sync::Arc::new(nanos.clone())),
        ("instant", std::sync::Arc::new(nanos.with_timezone("UTC"))),
    ];
    let batch = arrow_array::RecordBatch::try_from_iter(columns).unwrap();
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let source = Parquet::bytes(bytes);

    let page = source.read(None, 1).await?;

    let input = |column: &str| serde_json::json!({ "at": page.records[0].text(column) });
    let instant: InstantInput = serde_json::from_value(input("instant"))?;
    let clock: ClockInput = serde_json::from_value(input("clock"))?;
    assert_eq!(instant.at.as_nanosecond(), 1_709_211_909_123_456_789);
    assert_eq!(clock.at.to_string(), "2024-02-29T13:05:09.123456789");
    assert!(serde_json::from_value::<ClockInput>(input("instant")).is_err());
    assert!(serde_json::from_value::<InstantInput>(input("clock")).is_err());
    let converted = instant
        .at
        .to_zoned_datetime(laravel::time::tz::TimeZone::UTC);
    assert_eq!(converted.datetime(), clock.at);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_workbook_without_the_sheet_stops_the_run_and_names_its_sheets() -> laravel::Result<()> {
    let feed = ImportWorkbook {
        source: Xlsx::bytes(workbook(CUSTOMERS)).sheet("Orders"),
        batch: 2,
    };

    let error = run(&feed).await.expect_err("there is no sheet Orders");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message.contains("\"Orders\"") && message.contains("\"Notes\", \"Customers\"")),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_workbook_reads_its_first_sheet_without_a_name() -> laravel::Result<()> {
    let feed = ImportWorkbook {
        source: Xlsx::bytes(workbook(CUSTOMERS)),
        batch: 2,
    };

    let report = run(&feed).await?;

    assert_eq!(counts(&report), (0, 0, 0));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_missing_workbook_stops_the_run_and_names_the_file() -> laravel::Result<()> {
    let feed = ImportWorkbook {
        source: Xlsx::file(format!("{}/run/missing.xlsx", env!("CARGO_TARGET_TMPDIR"))),
        batch: 2,
    };

    let error = run(&feed).await.expect_err("there is no file");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message.contains("missing.xlsx")),
        "{error}"
    );
    Ok(())
}

/// The customers of a Parquet file.
struct ImportParquet {
    source: Parquet,
    batch: usize,
}

impl Feed for ImportParquet {
    const NAME: &'static str = "customers";
    type Source = Parquet;
    type Input = CustomerInput;

    fn source(&self) -> Parquet {
        self.source.clone()
    }

    fn input(&self, record: &redhaven_conveyance::Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        self.batch
    }
}

fn parquet_file(name: &str, text: &str) -> String {
    let directory = format!("{}/run", env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&directory).unwrap();
    let path = format!("{directory}/{name}.parquet");
    std::fs::write(&path, parquet(text)).unwrap();
    path
}

#[laravel::test(app = common::create)]
async fn a_run_of_a_parquet_file_gives_the_rows_and_quarantine_of_the_csv() -> laravel::Result<()> {
    let path = parquet_file("customers", CUSTOMERS);
    let bytes = parquet(CUSTOMERS);
    let tenants = [
        "file-1", "file-2", "file-3", "file-7", "memory-1", "memory-2", "memory-3", "memory-7",
    ];
    for tenant_id in tenants {
        let (place, batch) = tenant_id.split_once('-').unwrap();
        let source = match place {
            "file" => Parquet::file(&path),
            _ => Parquet::bytes(bytes.clone()),
        };
        let feed = ImportParquet {
            source,
            batch: batch.parse().unwrap(),
        };

        let report = within(tenant(tenant_id), run(&feed)).await?;

        assert_eq!(counts(&report), (6, 3, 3), "{tenant_id}");
    }
    let rows = customers().await?;
    let rejected = quarantine().await?;
    for tenant_id in tenants {
        let of_the_tenant: Vec<_> = rows
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(of_the_tenant, expected_customers(tenant_id), "{tenant_id}");
        let of_the_tenant: Vec<_> = rejected
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(of_the_tenant, expected_quarantine(tenant_id), "{tenant_id}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_of_a_parquet_file_resumes_after_each_row_group() -> laravel::Result<()> {
    let bytes = parquet(CUSTOMERS);
    let length = bytes.len();
    let mut checkpoints = std::collections::BTreeSet::new();
    for at in 0..40 {
        let tenant_id = format!("at-{at}");
        let feed = ImportParquet {
            source: Parquet::bytes(bytes.clone()),
            batch: 2,
        };
        let id = within(tenant(&tenant_id), start(&feed)).await?;
        let outages = outage(at, false);
        let stopped = within(tenant(&tenant_id), resume(&feed, id)).await;
        outages.end();
        if let Err(error) = stopped {
            assert!(error.is::<Outage>(), "{error}");
            let (cursor,): (Option<String>,) = db::table("conveyance_runs")
                .select(["cursor"])
                .filter(col("id").eq(id))
                .first()
                .await?
                .unwrap();
            let position = cursor.map(|cursor| {
                let (position, _hash) = cursor.split_once('@').unwrap();
                position.to_owned()
            });
            checkpoints.insert(position);
        }

        let report = within(tenant(&tenant_id), resume(&feed, id)).await?;

        assert_eq!(counts(&report), (6, 3, 3), "{tenant_id}");
        let rows = customers().await?;
        let of_the_tenant: Vec<_> = rows
            .iter()
            .filter(|row| row.0 == tenant_id)
            .cloned()
            .collect();
        assert_eq!(of_the_tenant, expected_customers(&tenant_id), "{tenant_id}");
    }

    let expected: std::collections::BTreeSet<_> = [None]
        .into_iter()
        .chain((1..=3).map(|group| Some(format!("{group}/0/{length}"))))
        .collect();
    assert_eq!(checkpoints, expected);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_of_a_parquet_file_stops_when_the_file_changed() -> laravel::Result<()> {
    let path = parquet_file("changing", CUSTOMERS);
    let feed = ImportParquet {
        source: Parquet::file(&path),
        batch: 2,
    };
    let id = start(&feed).await?;
    outage(6, false);
    let stopped = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    assert!(stopped.is::<Outage>(), "{stopped}");
    parquet_file(
        "changing",
        &format!("{CUSTOMERS}C-9,linus@example.com,Linus,2\n"),
    );

    let error = resume(&feed, id).await.expect_err("the file changed");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { .. }),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_file_that_is_no_parquet_file_stops_the_run() -> laravel::Result<()> {
    let missing = ImportParquet {
        source: Parquet::file(format!(
            "{}/run/missing.parquet",
            env!("CARGO_TARGET_TMPDIR")
        )),
        batch: 2,
    };
    let csv = ImportParquet {
        source: Parquet::bytes(CUSTOMERS.as_bytes()),
        batch: 2,
    };

    let missing = run(&missing).await.expect_err("there is no file");
    let csv = within(tenant("csv"), run(&csv))
        .await
        .expect_err("a CSV is no Parquet file");

    assert!(
        matches!(conveyance(&missing), Error::Unreadable { record: 0, message } if message.contains("missing.parquet")),
        "{missing}"
    );
    assert!(
        matches!(conveyance(&csv), Error::Unreadable { record: 0, .. }),
        "{csv}"
    );
    Ok(())
}

/// The customers of any source, in batches of two. Its write runs `then` after the first batch.
struct ImportFrom<S> {
    source: S,
    then: Option<(&'static str, Vec<u8>)>,
    batches: std::sync::atomic::AtomicUsize,
}

impl<S> ImportFrom<S> {
    fn of(source: S) -> Self {
        Self {
            source,
            then: None,
            batches: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl<S: redhaven_conveyance::Source + Clone + 'static> Feed for ImportFrom<S> {
    const NAME: &'static str = "customers";
    type Source = S;
    type Input = CustomerInput;

    fn source(&self) -> S {
        self.source.clone()
    }

    fn input(&self, record: &redhaven_conveyance::Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await?;
        let batches = self
            .batches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let (0, Some((path, contents))) = (batches, &self.then) {
            laravel::storage::disk("local")?
                .put(path, contents.clone())
                .await?;
        }
        Ok(())
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_run_reads_each_kind_of_file_from_a_disk() -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    disk.put("imports/customers.csv", CUSTOMERS).await?;
    disk.put("imports/customers.xlsx", workbook(CUSTOMERS))
        .await?;
    disk.put("imports/customers.parquet", parquet(CUSTOMERS))
        .await?;

    let csv = within(
        tenant("csv"),
        run(&ImportFrom::of(Csv::disk("local", "imports/customers.csv"))),
    )
    .await?;
    let xlsx = within(
        tenant("xlsx"),
        run(&ImportFrom::of(
            Xlsx::disk("local", "imports/customers.xlsx").sheet("Customers"),
        )),
    )
    .await?;
    let parquet = within(
        tenant("parquet"),
        run(&ImportFrom::of(Parquet::disk(
            "local",
            "imports/customers.parquet",
        ))),
    )
    .await?;

    for (tenant_id, report) in [("csv", csv), ("xlsx", xlsx), ("parquet", parquet)] {
        assert_eq!(counts(&report), (6, 3, 3), "{tenant_id}");
        assert_eq!(
            rows_of(tenant_id).await?,
            (
                expected_customers(tenant_id),
                expected_quarantine(tenant_id)
            ),
            "{tenant_id}"
        );
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_file_on_a_local_disk_that_changes_during_a_resume_stops_the_run() -> laravel::Result<()>
{
    let disk = laravel::storage::fake("local")?;
    disk.put("imports/customers.csv", CUSTOMERS).await?;
    let feed = ImportFrom {
        then: Some((
            "imports/customers.csv",
            CUSTOMERS.replace("alan", "eval").into_bytes(),
        )),
        ..ImportFrom::of(Csv::disk("local", "imports/customers.csv"))
    };

    let error = run(&feed)
        .await
        .expect_err("the file changed after the first batch");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { change } if change.contains("time of last change")),
        "{error}"
    );
    assert_eq!(
        customers().await?,
        vec![
            customer("", "C-1", "ada@example.com", 12),
            customer("", "C-2", "grace@example.com", 3)
        ]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_source_on_a_local_disk_reads_the_file_in_place() -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    disk.put("imports/customers.csv", CUSTOMERS).await?;
    let source = Csv::disk("local", "imports/customers.csv");

    let first = source.read(None, 2).await?;

    let path = disk.path("imports/customers.csv")?.unwrap();
    let shown = format!("{source:?}");
    assert!(shown.contains(&format!("InPlace({path:?})")), "{shown}");
    disk.delete("imports/customers.csv").await?;
    let error = source
        .read(Some(&first.cursor), 2)
        .await
        .expect_err("the file is gone");
    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message.starts_with(r#"the disk "local" can't read "imports/customers.csv": "#)),
        "{error}"
    );
    Ok(())
}

#[cfg(unix)]
#[laravel::test(app = common::create)]
async fn a_link_out_of_a_local_disk_is_not_read() -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    disk.make_directory("imports").await?;
    std::os::unix::fs::symlink(
        file("outside", CUSTOMERS),
        disk.path("imports/customers.csv")?.unwrap(),
    )?;

    let read = Csv::disk("local", "imports/customers.csv")
        .read(None, 2)
        .await;

    assert!(read.is_err(), "{read:?}");
    Ok(())
}

/// An application whose disk `through` reads `local`, then `archive`, and promotes to `local`, and
/// whose disk `unpromoted` does the same without a promotion.
fn with_read_through_disks() -> laravel::Application {
    common::configure()
        .with_config(|config, _| {
            let disks = &mut config.filesystems;
            disks.add_disk("archive", LocalDisk::new("archive"));
            disks.add_disk("through", ReadThroughDisk::new("local", "archive"));
            disks.add_disk(
                "unpromoted",
                ReadThroughDisk::new("local", "archive").without_promotion(),
            );
        })
        .refresh_database()
        .create()
}

#[laravel::test(app = with_read_through_disks)]
async fn a_file_that_a_read_through_disk_promotes_is_read_in_place() -> laravel::Result<()> {
    let primary = laravel::storage::fake("local")?;
    let archive = laravel::storage::fake("archive")?;
    archive.put("customers.csv", CUSTOMERS).await?;
    let source = Csv::disk("through", "customers.csv");

    let first = source.read(None, 2).await?;

    primary.assert_exists("customers.csv").await;
    let shown = format!("{source:?}");
    assert!(shown.contains("InPlace("), "{shown}");
    let rest = source.clone().read(Some(&first.cursor), 10).await?;
    assert_eq!(rest.records[0].get("Customer ID"), Some("C-3"));
    assert!(rest.end);
    Ok(())
}

#[laravel::test(app = with_read_through_disks)]
async fn a_file_that_a_read_through_disk_does_not_promote_is_read_from_a_copy()
-> laravel::Result<()> {
    let primary = laravel::storage::fake("local")?;
    let archive = laravel::storage::fake("archive")?;
    archive.put("customers.csv", CUSTOMERS).await?;
    let path = archive.path("customers.csv")?.unwrap();
    let changed = whole_seconds(std::time::Duration::from_secs(1_766_000_000));
    write_at(&path, CUSTOMERS, changed);
    let source = Csv::disk("unpromoted", "customers.csv");

    let first = source.read(None, 2).await?;

    primary.assert_missing("customers.csv").await;
    let shown = format!("{source:?}");
    assert!(shown.contains("Copy {"), "{shown}");
    let (old, mark) = first.cursor.rsplit_once('#').unwrap();
    assert!(old.ends_with("@1766000000000000000"), "{old}");
    for cursor in [old, &first.cursor] {
        let rest = source.clone().read(Some(cursor), 10).await?;
        assert_eq!(rest.records[0].get("Customer ID"), Some("C-3"));
        assert!(rest.end);
    }
    let text = Csv::text(CUSTOMERS).read(None, 2).await?;
    assert!(text.cursor.ends_with(mark), "{} {mark}", text.cursor);

    write_at(&path, &CUSTOMERS.replace("Ada", "Eva"), changed);
    source.read(Some(&first.cursor), 2).await?;
    let error = source
        .clone()
        .read(Some(&first.cursor), 2)
        .await
        .expect_err("the content changed, and its time didn't");
    assert!(
        matches!(conveyance(&error), Error::SourceChanged { .. }),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_resume_after_a_file_on_a_disk_changed_stops_the_run() -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    disk.put("imports/customers.csv", CUSTOMERS).await?;
    let feed = ImportFrom::of(Csv::disk("local", "imports/customers.csv"));
    let id = start(&feed).await?;
    outage(6, false);
    let stopped = resume(&feed, id)
        .await
        .expect_err("the outage stops the run after its first batch");
    assert!(stopped.is::<Outage>(), "{stopped}");
    let (cursor,): (Option<String>,) = db::table("conveyance_runs")
        .select(["cursor"])
        .filter(col("id").eq(id))
        .first()
        .await?
        .unwrap();
    let modified = disk
        .metadata("imports/customers.csv")
        .await?
        .last_modified
        .unwrap();
    let nanos = modified
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let marked = format!("/{}@{nanos}", CUSTOMERS.len());
    assert!(
        cursor
            .as_deref()
            .is_some_and(|cursor| cursor.ends_with(&marked)),
        "{cursor:?}"
    );
    disk.put("imports/customers.csv", CUSTOMERS.replace("Ada", "Eva"))
        .await?;

    let error = resume(&feed, id)
        .await
        .expect_err("the file changed in place");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { change } if change.contains("time of last change")),
        "{error}"
    );
    Ok(())
}

/// An application whose disk `cloud` is a bucket of Laravel Cloud's object storage, which a fake
/// of `laravel::http::client` answers with [`bucket`].
fn with_a_cloud_disk() -> laravel::Application {
    common::configure()
        .with_config(|config, _| {
            config.filesystems.add_disk(
                "cloud",
                LaravelCloudDisk::new("imports", "https://storage.example.test", "key", "secret"),
            );
        })
        .refresh_database()
        .create()
}

/// A bucket with one file at `name`, which answers each GET with the range that it asks for. A GET
/// whose `If-Match` isn't the file's `ETag` gets a `412`. With `changed`, a count of GETs and new
/// bytes, the GETs after that count get the new bytes, with another `ETag`. With `cut`, each GET
/// of more than one byte gets at most `cut` bytes of its range, as from a connection that dropped.
/// A `416` has no headers, as that of S3.
fn bucket(
    name: &'static str,
    file: Vec<u8>,
    changed: Option<(usize, Vec<u8>)>,
    cut: Option<usize>,
) -> impl Fn(&Request) -> client::FakeResponse + Send + Sync + 'static {
    let gets = std::sync::atomic::AtomicUsize::new(0);
    move |request| {
        let got = gets.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (version, file) = match &changed {
            Some((after, changed)) if got >= *after => (2, changed),
            _ => (1, &file),
        };
        let etag = format!("\"v{version}\"");
        let path = request.url().split('?').next().unwrap_or_default();
        if !path.ends_with(&format!("/imports/{name}")) {
            return client::response().status(404);
        }
        if request.header("if-match").is_some_and(|tag| tag != etag) {
            return client::response().status(412);
        }
        let (start, end) = request
            .header("range")
            .and_then(|range| range.strip_prefix("bytes="))
            .and_then(|range| range.split_once('-'))
            .map(|(start, end)| {
                let start: usize = start.parse().unwrap();
                (start, end.parse().map_or(file.len(), |end: usize| end + 1))
            })
            .unwrap();
        let size = file.len();
        if start >= size {
            return client::response().status(416);
        }
        let end = match cut {
            Some(cut) if end > start + 1 => end.min(size).min(start + cut),
            _ => end.min(size),
        };
        client::response()
            .status(206)
            .header(
                "content-range",
                &format!("bytes {start}-{}/{size}", end.max(start + 1) - 1),
            )
            .header("etag", &etag)
            .header("last-modified", "Mon, 21 Dec 2026 05:00:00 GMT")
            .body(file.get(start..end).unwrap().to_vec())
    }
}

/// The `Range` header of each request that the fake answered.
fn ranges(http: &client::HttpFake) -> Vec<String> {
    http.sent()
        .iter()
        .map(|request| request.header("range").unwrap_or_default().to_owned())
        .collect()
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_read_of_a_file_on_a_cloud_disk_gets_the_bytes_from_its_checkpoint() -> laravel::Result<()>
{
    let csv = client::fake().with(
        "storage.example.test/*",
        bucket("customers.csv", CUSTOMERS.into(), None, None),
    );
    let report = within(
        tenant("csv"),
        run(&ImportFrom::of(Csv::disk("cloud", "imports/customers.csv"))),
    )
    .await?;
    let lines: Vec<usize> = CUSTOMERS
        .split_inclusive('\n')
        .scan(0, |end, line| {
            *end += line.len();
            Some(*end)
        })
        .collect();
    assert_eq!(
        ranges(&csv),
        [
            "bytes=0-0".to_owned(),
            "bytes=0-".to_owned(),
            format!("bytes={}-", lines[2]),
            format!("bytes={}-", lines[4]),
        ]
    );
    drop(csv);

    let xlsx_bucket = client::fake().with(
        "storage.example.test/*",
        bucket("customers.xlsx", workbook(CUSTOMERS), None, None),
    );
    let xlsx = within(
        tenant("xlsx"),
        run(&ImportFrom::of(
            Xlsx::disk("cloud", "imports/customers.xlsx").sheet("Customers"),
        )),
    )
    .await?;
    drop(xlsx_bucket);
    let _parquet = client::fake().with(
        "storage.example.test/*",
        bucket("customers.parquet", parquet(CUSTOMERS), None, None),
    );
    let parquet = within(
        tenant("parquet"),
        run(&ImportFrom::of(Parquet::disk(
            "cloud",
            "imports/customers.parquet",
        ))),
    )
    .await?;

    for (tenant_id, report) in [("csv", report), ("xlsx", xlsx), ("parquet", parquet)] {
        assert_eq!(counts(&report), (6, 3, 3), "{tenant_id}");
        assert_eq!(
            rows_of(tenant_id).await?,
            (
                expected_customers(tenant_id),
                expected_quarantine(tenant_id)
            ),
            "{tenant_id}"
        );
    }
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn an_empty_file_on_a_cloud_disk_has_no_records() -> laravel::Result<()> {
    let http = client::fake().with(
        "storage.example.test/*",
        bucket("customers.csv", Vec::new(), None, None),
    );

    let report = run(&ImportFrom::of(Csv::disk("cloud", "imports/customers.csv"))).await?;

    assert_eq!(counts(&report), (0, 0, 0));
    assert_eq!(ranges(&http), ["bytes=0-0"]);
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_read_of_a_cloud_disk_whose_response_ends_early_asks_for_the_rest() -> laravel::Result<()>
{
    let five: String = CUSTOMERS.split_inclusive('\n').take(6).collect();
    let _http = client::fake().with(
        "storage.example.test/*",
        bucket("customers.csv", five.into(), None, Some(20)),
    );

    let report = run(&ImportFrom::of(Csv::disk("cloud", "imports/customers.csv"))).await?;

    assert_eq!(counts(&report), (5, 2, 3));
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn the_cursor_of_a_file_on_a_cloud_disk_holds_its_time_and_a_hash_of_its_etag()
-> laravel::Result<()> {
    let _http = client::fake().with(
        "storage.example.test/*",
        bucket("customers.csv", CUSTOMERS.into(), None, None),
    );
    let source = Csv::disk("cloud", "imports/customers.csv");

    let records = source.read(None, 2).await?;

    assert!(
        records
            .cursor
            .ends_with("@1797829200000000000#c81b8383f1b9e9be"),
        "{}",
        records.cursor
    );
    let shown = format!("{source:?}");
    assert!(
        shown.contains(&format!(
            "Signed {{ size: {}, mark: \"1797829200000000000#c81b8383f1b9e9be\", .. }}",
            CUSTOMERS.len()
        )),
        "{shown}"
    );
    assert!(!shown.contains("storage.example.test"), "{shown}");
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_file_on_a_cloud_disk_that_changed_within_its_second_stops_the_next_resume()
-> laravel::Result<()> {
    let _http = client::fake().with(
        "storage.example.test/*",
        bucket(
            "customers.csv",
            CUSTOMERS.into(),
            Some((2, CUSTOMERS.replace("Ada", "Eva").into())),
            None,
        ),
    );
    let source = Csv::disk("cloud", "imports/customers.csv");
    let first = source.read(None, 2).await?;

    let error = source
        .clone()
        .read(Some(&first.cursor), 2)
        .await
        .expect_err("the file has another `ETag`, and the same time");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { change } if change.contains("`ETag`")),
        "{error}"
    );
    let (of_0_2_7, _) = first.cursor.rsplit_once('#').unwrap();
    let read = source.clone().read(Some(of_0_2_7), 2).await?;
    assert_eq!(read.records[0].get("Customer ID"), Some("C-3"));
    Ok(())
}

/// A bucket as [`bucket`]'s, which answers `status` to each GET, after the first `gets`, whose URL
/// was signed in the same second as the first one's, or to each GET with `forever`.
fn expiring(
    gets: usize,
    status: u16,
    forever: bool,
) -> impl Fn(&Request) -> client::FakeResponse + Send + Sync + 'static {
    let open = bucket("customers.csv", CUSTOMERS.into(), None, None);
    let got = std::sync::atomic::AtomicUsize::new(0);
    let first = std::sync::OnceLock::new();
    move |request| {
        let expired = first.get_or_init(|| signed_at(request)) == &signed_at(request);
        let got = got.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if got >= gets && (expired || forever) {
            return client::response().status(status);
        }
        open(request)
    }
}

/// The second in which the URL of `request` was signed.
fn signed_at(request: &Request) -> String {
    request
        .url()
        .split(['?', '&'])
        .find(|pair| pair.starts_with("X-Amz-Date="))
        .unwrap()
        .to_owned()
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_read_with_an_expired_url_signs_another_and_the_next_reads_use_it() -> laravel::Result<()>
{
    for status in [400, 401, 403] {
        let http = client::fake().with("storage.example.test/*", expiring(2, status, false));
        let source = Csv::disk("cloud", "imports/customers.csv");
        let first = source.read(None, 2).await?;
        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;

        let second = source.read(Some(&first.cursor), 2).await?;
        let third = source.read(Some(&second.cursor), 2).await?;

        assert_eq!(second.records[0].get("Customer ID"), Some("C-3"));
        assert_eq!(third.records.len(), 2);
        assert!(third.end);
        let sent = http.sent();
        let [_, _, refused, renewed, next] = &*sent else {
            panic!("{status}: {} requests", sent.len());
        };
        assert_eq!(refused.header("range"), renewed.header("range"));
        assert_eq!(renewed.header("if-match"), Some("\"v1\""));
        assert_ne!(signed_at(refused), signed_at(renewed));
        assert_eq!(signed_at(renewed), signed_at(next));
    }
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_read_that_a_cloud_disk_refuses_twice_stops_the_run() -> laravel::Result<()> {
    let http = client::fake().with("storage.example.test/*", expiring(1, 403, true));

    let error = run(&ImportFrom::of(Csv::disk("cloud", "imports/customers.csv")))
        .await
        .expect_err("the bucket refuses the new URL too");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { message, .. } if message.contains("the disk answered a read of the bytes from 0 with 403")),
        "{error}"
    );
    assert!(!format!("{error:?}").contains("X-Amz"), "{error:?}");
    assert_eq!(ranges(&http), ["bytes=0-0", "bytes=0-", "bytes=0-"]);
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_read_of_a_cloud_disk_that_gets_no_bytes_twice_stops_the_run() -> laravel::Result<()> {
    let _http = client::fake().with(
        "storage.example.test/*",
        bucket("customers.csv", CUSTOMERS.into(), None, Some(0)),
    );

    let error = run(&ImportFrom::of(Csv::disk("cloud", "imports/customers.csv")))
        .await
        .expect_err("each response ends before its first byte");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { message, .. } if message.contains("the disk ended the file before its length")),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_file_on_a_cloud_disk_that_changes_during_a_resume_stops_the_run() -> laravel::Result<()>
{
    let _http = client::fake().with(
        "storage.example.test/*",
        bucket(
            "customers.csv",
            CUSTOMERS.into(),
            Some((2, CUSTOMERS.replace("Ada", "Eva").into())),
            None,
        ),
    );

    let error = run(&ImportFrom::of(Csv::disk("cloud", "imports/customers.csv")))
        .await
        .expect_err("the file changed after the first batch");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { message, .. } if message.contains("the file changed during the run's read of it")),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = with_a_cloud_disk)]
async fn a_missing_file_on_a_cloud_disk_stops_the_run_and_names_the_disk_and_the_file()
-> laravel::Result<()> {
    let _http = client::fake().with(
        "storage.example.test/*",
        bucket("customers.csv", CUSTOMERS.into(), None, None),
    );

    let error = run(&ImportFrom::of(Csv::disk("cloud", "imports/missing.csv")))
        .await
        .expect_err("the bucket has no such file");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message == r#"the disk "cloud" has no file "imports/missing.csv""#),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_missing_file_on_a_disk_stops_the_run_and_names_the_disk_and_the_file()
-> laravel::Result<()> {
    laravel::storage::fake("local")?;
    let feed = ImportFrom::of(Parquet::disk("local", "imports/missing.parquet"));

    let error = run(&feed).await.expect_err("the disk has no such file");

    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message == r#"the disk "local" has no file "imports/missing.parquet""#),
        "{error}"
    );
    Ok(())
}

/// An input whose fields have the names of the header row, so the feed keeps the default input.
#[laravel::input]
struct ContactInput {
    #[validate(required, max_length(16))]
    id: String,
    #[validate(required, email)]
    email: String,
}

type Seen = std::sync::Arc<std::sync::Mutex<Vec<(Option<String>, laravel::str::Uuid, u64, usize)>>>;

/// A feed with the default input and the default batch size. Its write keeps what each batch was.
struct ImportContacts {
    text: String,
    seen: Seen,
}

impl Feed for ImportContacts {
    const NAME: &'static str = "contacts";
    type Source = Csv;
    type Input = ContactInput;

    fn source(&self) -> Csv {
        Csv::text(self.text.as_str())
    }

    fn write(
        &self,
        rows: Vec<ContactInput>,
        batch: &Batch,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        let ids: Vec<u64> = rows
            .iter()
            .map(|row| row.id.trim_start_matches('P').parse().unwrap())
            .collect();
        let first = batch.first();
        assert_eq!(ids, (first..first + count(&ids)).collect::<Vec<_>>());
        assert!(rows.iter().all(|row| row.email.ends_with("@example.com")));
        self.seen.lock().unwrap().push((
            batch.tenant().map(str::to_owned),
            batch.run(),
            first,
            rows.len(),
        ));
        std::future::ready(Ok(()))
    }
}

fn count(ids: &[u64]) -> u64 {
    u64::try_from(ids.len()).unwrap()
}

#[laravel::test(app = common::create)]
async fn a_feed_has_the_default_input_and_batches_of_500_numbered_from_1() -> laravel::Result<()> {
    let rows: Vec<String> = (1..=1001)
        .map(|row| format!("P{row},p{row}@example.com"))
        .collect();
    let text = format!("id,email\n{}\n", rows.join("\n"));
    let feed = ImportContacts {
        text,
        seen: Seen::default(),
    };

    let report = run(&feed).await?;

    assert_eq!(counts(&report), (1001, 1001, 0));
    assert_eq!(
        *feed.seen.lock().unwrap(),
        [
            (None, report.run, 1, 500),
            (None, report.run, 501, 500),
            (None, report.run, 1001, 1),
        ]
    );
    let in_a_tenant = ImportContacts {
        text: "id,email\nP1,p1@example.com\n".to_owned(),
        seen: Seen::default(),
    };
    let report = within(tenant("acme"), run(&in_a_tenant)).await?;
    assert_eq!(
        *in_a_tenant.seen.lock().unwrap(),
        [(Some("acme".to_owned()), report.run, 1, 1)]
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_moves_only_its_own_checkpoint() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let first = start(&feed).await?;
    let second = start(&feed).await?;
    let third = start(&feed).await?;
    // The third run stopped after its last batch, and before its end: it read and applied each
    // record, as the first run will.
    db::table("conveyance_runs")
        .filter(col("id").eq(third))
        .update(values! { status: "failed", exhausted: true, fetched: 6, applied: 6 })
        .await?;

    resume(&feed, first).await?;

    let row = |id| async move {
        db::table("conveyance_runs")
            .select(["status", "cursor", "fetched", "applied", "attempts"])
            .filter(col("id").eq(id))
            .first::<(String, Option<String>, i64, i64, i64)>()
            .await
    };
    assert_eq!(row(first).await?.unwrap().0, "done");
    assert_eq!(
        row(second).await?,
        Some(("pending".to_owned(), None, 0, 0, 0))
    );
    assert_eq!(
        row(third).await?,
        Some(("failed".to_owned(), None, 6, 6, 0))
    );
    let report = resume(&feed, second).await?;
    assert_eq!(counts(&report), (6, 3, 3));
    Ok(())
}

/// The customers of `CUSTOMERS` with their emails in capitals, which the source's map makes small
/// again before the run stages them.
struct ImportShouted;

impl Feed for ImportShouted {
    const NAME: &'static str = "customers";
    type Source = Mapped<Csv>;
    type Input = CustomerInput;

    fn source(&self) -> Mapped<Csv> {
        let shouted: &'static str = CUSTOMERS.to_uppercase().leak();
        Csv::text(shouted).map(|record: Record| {
            let email = record.get("EMAIL").unwrap_or_default().to_lowercase();
            Record::new(
                record
                    .values()
                    .map(|(name, value)| (name.to_lowercase(), value.to_owned())),
            )
            .with("email", email)
        })
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        let shouted = Record::new([
            ("Customer ID", record.get("customer id").unwrap_or_default()),
            ("Email", record.get("email").unwrap_or_default()),
            ("Name", record.get("name").unwrap_or_default()),
            ("Seats", record.get("seats").unwrap_or_default()),
        ]);
        ImportCustomers::of(CUSTOMERS).input(&shouted)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_mapped_source_stages_each_record_as_its_map_changed_it() -> laravel::Result<()> {
    let report = run(&ImportShouted).await?;

    let (record,): (serde_json::Value,) = db::table("conveyance_staging")
        .select(["record"])
        .filter(col("number").eq(1))
        .first()
        .await?
        .unwrap();
    assert_eq!(
        record,
        serde_json::json!([
            ["customer id", "C-1"],
            ["email", "ada@example.com"],
            ["name", "ADA LOVELACE"],
            ["seats", "12"]
        ])
    );
    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(customers().await?, expected_customers(""));
    assert_eq!(quarantine().await?, expected_quarantine(""));
    let read = ImportShouted.source().read(Some("0/0"), 1).await;
    assert!(read.is_err(), "the cursor is the CSV source's");
    Ok(())
}

/// The customers of `CUSTOMERS`, with a batch check that knows no account `C-2`, and that gives
/// each other customer ten times its seats. With `uneven`, the check returns one result less.
///
/// The check reads the run's row, as a lookup of related models would read their table.
struct ImportKnown {
    uneven: bool,
}

impl Feed for ImportKnown {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn check_batch(
        &self,
        rows: Vec<CustomerInput>,
        batch: &Batch,
    ) -> laravel::Result<Vec<Result<CustomerInput, InvalidInput>>> {
        assert!(batch.first() % 2 == 1, "a batch has two records");
        assert!(
            !rows.is_empty(),
            "the batch of records 3 and 4 has no valid row to check"
        );
        let runs = db::table("conveyance_runs")
            .filter(col("id").eq(batch.run()))
            .count()
            .await?;
        assert_eq!(
            runs, 1,
            "the check reads the database in the run's transaction"
        );
        let mut results: Vec<_> = rows
            .into_iter()
            .map(|mut row| {
                if row.external_id == "C-2" {
                    Err(InvalidInput::new().with("external_id", "no account has this ID"))
                } else {
                    row.seats *= 10;
                    Ok(row)
                }
            })
            .collect();
        if self.uneven {
            results.pop();
        }
        Ok(results)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_batch_check_quarantines_the_rows_it_rejects_and_writes_the_rows_it_returns()
-> laravel::Result<()> {
    let report = run(&ImportKnown { uneven: false }).await?;

    assert_eq!(counts(&report), (6, 2, 4));
    assert_eq!(
        customers().await?,
        vec![customer("", "C-1", "ada@analytical.example", 140)]
    );
    let mut quarantined = expected_quarantine("");
    quarantined.insert(0, (String::new(), 2, vec!["external_id".to_owned()]));
    assert_eq!(quarantine().await?, quarantined);
    let (errors,): (serde_json::Value,) = db::table("conveyance_quarantine")
        .select(["errors"])
        .filter(col("number").eq(2))
        .first()
        .await?
        .unwrap();
    assert_eq!(
        errors,
        serde_json::json!({ "external_id": ["no account has this ID"] })
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_batch_check_with_a_result_less_than_its_rows_stops_the_run_and_moves_nothing()
-> laravel::Result<()> {
    let error = run(&ImportKnown { uneven: true })
        .await
        .expect_err("the check returned one result for two rows");

    assert!(
        matches!(
            conveyance(&error),
            Error::UnevenCheck {
                feed: "customers",
                rows: 2,
                results: 1
            }
        ),
        "{error}"
    );
    assert!(error.to_string().contains("return one result for each row"));
    assert_eq!(customers().await?, vec![]);
    assert_eq!(quarantine().await?, vec![]);
    let runs = runs().await?;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].3, 0, "the run applied no record");
    Ok(())
}

/// The customers of a CSV text, as a sync: each write stamps its rows with the run, and the
/// feed's `finish` deletes the rows of another run. It skips the delete after a run that rejected
/// a record. With `fails`, its first `finish` fails after its delete. With `ended`, its write marks
/// the run done, as a second worker that ended the run first.
struct SyncCustomers {
    text: &'static str,
    fails: bool,
    ended: bool,
    finished: std::sync::Mutex<Vec<Finished>>,
}

/// The tenant, the ID, and the counts of a run that a feed's `finish` got.
type Finished = (Option<String>, laravel::str::Uuid, u64, u64, u64);

impl SyncCustomers {
    fn of(text: &'static str) -> Self {
        Self {
            text,
            fails: false,
            ended: false,
            finished: std::sync::Mutex::default(),
        }
    }

    fn finished(&self) -> Vec<Finished> {
        self.finished.lock().unwrap().clone()
    }
}

impl Feed for SyncCustomers {
    const NAME: &'static str = "synced_customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(self.text).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let last: std::collections::BTreeMap<_, _> = rows
            .into_iter()
            .map(|row| (row.external_id, row.email))
            .collect();
        let rows: Vec<_> = last
            .into_iter()
            .map(|(external_id, email)| {
                values! {
                    tenant_id: batch.tenant().unwrap_or_default(),
                    external_id: external_id,
                    email: email,
                    run_id: batch.run(),
                }
            })
            .collect();
        db::table("synced_customers")
            .upsert(rows, ["tenant_id", "external_id"], ["email", "run_id"])
            .await?;
        if self.ended {
            db::table("conveyance_runs")
                .filter(col("id").eq(batch.run()))
                .update(values! { status: "done" })
                .await?;
        }
        Ok(())
    }

    async fn finish(&self, run: &redhaven_conveyance::Run) -> laravel::Result<()> {
        let attempt = {
            let mut finished = self.finished.lock().unwrap();
            finished.push((
                run.tenant().map(str::to_owned),
                run.id(),
                run.read(),
                run.written(),
                run.rejected(),
            ));
            finished.len()
        };
        if run.rejected() > 0 || run.read() == 0 {
            return Ok(());
        }
        db::table("synced_customers")
            .filter(
                col("tenant_id").eq(run.tenant().unwrap_or_default()) & col("run_id").ne(run.id()),
            )
            .delete()
            .await?;
        if self.fails && attempt == 1 {
            return Err(laravel::Error::msg("the first finish fails"));
        }
        Ok(())
    }
}

/// The external ID and the email of each synced customer, in the order of the IDs.
async fn synced() -> laravel::Result<Vec<(String, String)>> {
    db::table("synced_customers")
        .select(["external_id", "email"])
        .order_by("external_id")
        .get()
        .await
}

const VALID: &str = "\
Customer ID,Email,Name,Seats
C-1,ada@example.com,Ada Lovelace,12
C-2,grace@example.com,Grace Hopper,3
";

async fn stale(tenant: &str) -> laravel::Result<()> {
    db::table("synced_customers")
        .insert(values! {
            tenant_id: tenant,
            external_id: "C-9",
            email: "gone@example.com",
            run_id: laravel::str::uuid7(),
        })
        .await?;
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feeds_finish_deletes_the_rows_that_no_batch_of_its_run_wrote() -> laravel::Result<()> {
    stale("acme").await?;
    stale("globex").await?;
    let feed = SyncCustomers::of(VALID);

    let report = within(tenant("acme"), run(&feed)).await?;

    assert_eq!(
        feed.finished(),
        vec![(Some("acme".to_owned()), report.run, 2, 2, 0)]
    );
    assert_eq!(
        synced().await?,
        vec![
            ("C-1".to_owned(), "ada@example.com".to_owned()),
            ("C-2".to_owned(), "grace@example.com".to_owned()),
            ("C-9".to_owned(), "gone@example.com".to_owned()),
        ],
        "the stale row of globex stays"
    );
    let again = within(tenant("acme"), resume(&feed, report.run)).await?;
    assert_eq!(again.run, report.run);
    assert_eq!(feed.finished().len(), 1, "a done run doesn't finish again");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feeds_finish_gets_the_counts_of_a_run_that_rejected_records() -> laravel::Result<()> {
    stale("").await?;
    let feed = SyncCustomers::of(CUSTOMERS);

    let report = run(&feed).await?;

    assert_eq!(feed.finished(), vec![(None, report.run, 6, 3, 3)]);
    assert_eq!(
        synced().await?.len(),
        3,
        "the feed keeps C-9 after a rejection"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_finish_that_fails_leaves_the_run_undone_and_a_resume_runs_it_again()
-> laravel::Result<()> {
    stale("").await?;
    let feed = SyncCustomers {
        fails: true,
        ..SyncCustomers::of(VALID)
    };
    let id = start(&feed).await?;

    let error = resume(&feed, id).await.expect_err("the first finish fails");

    assert!(
        error.to_string().contains("the first finish fails"),
        "{error}"
    );
    assert_eq!(
        synced().await?.len(),
        3,
        "the failed finish deleted nothing"
    );
    assert_eq!(runs().await?[0].1, "failed");
    resume(&feed, id).await?;
    assert_eq!(feed.finished().len(), 2);
    assert_eq!(synced().await?.len(), 2);
    assert_eq!(runs().await?[0].1, "done");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_worker_that_finds_its_run_done_does_not_finish_it_again() -> laravel::Result<()> {
    stale("").await?;
    let feed = SyncCustomers {
        ended: true,
        ..SyncCustomers::of(VALID)
    };

    run(&feed).await?;

    assert_eq!(feed.finished(), vec![]);
    assert_eq!(
        synced().await?.len(),
        3,
        "the worker that ended the run deleted nothing"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feed_hears_of_each_batch_after_its_commit_and_before_its_finish() -> laravel::Result<()>
{
    let feed = Watched::of(CUSTOMERS);

    let report = run(&feed).await?;

    assert_eq!(feed.heard(), heard_of_customers());
    let _ = resume(&feed, report.run).await?;
    assert_eq!(
        feed.heard(),
        heard_of_customers(),
        "a done run has no batch"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feed_hears_only_of_the_batches_that_its_attempt_committed() -> laravel::Result<()> {
    let stopped = |stops_at| Watched {
        stops_at: Some(stops_at),
        ..Watched::of(CUSTOMERS)
    };
    let heard = heard_of_customers();
    let (first, second, last) = (stopped(5), stopped(0), Watched::of(CUSTOMERS));
    let id = start(&first).await?;

    let _ = resume(&first, id).await.expect_err("the write fails");
    let _ = resume(&second, id).await.expect_err("the finish fails");
    let report = resume(&last, id).await?;

    assert_eq!(first.heard(), heard[..2], "the third batch rolled back");
    assert_eq!(second.heard(), heard[2..]);
    assert_eq!(last.heard(), heard[3..]);
    assert_eq!(counts(&report), (6, 3, 3));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feed_whose_after_batch_fails_has_its_run_done_in_one_attempt() -> laravel::Result<()> {
    let feed = Watched {
        fails: true,
        ..Watched::of(CUSTOMERS)
    };

    let report = run(&feed).await?;

    assert_eq!((counts(&report), report.attempts), ((6, 3, 3), 1));
    assert_eq!(feed.heard(), heard_of_customers());
    assert_eq!(customers().await?, expected_customers(""));
    let done = status::<Watched>(report.run).await?.expect("the run");
    assert_eq!((done.state, done.error), (State::Done, None));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_inside_a_transaction_of_the_caller_has_no_batch_to_hear_of() -> laravel::Result<()> {
    let feed = Watched::of(CUSTOMERS);

    let report = Box::pin(db::transaction(async |_| run(&feed).await)).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(feed.heard(), [Heard::Finish]);
    Ok(())
}

/// How many records each run has in the staging, by its tenant, in the order of the tenants and
/// the counts.
async fn staged_by_run() -> laravel::Result<Vec<(String, i64)>> {
    let rows: Vec<(String, laravel::str::Uuid)> = db::table("conveyance_staging")
        .select(["tenant_id", "run_id"])
        .get()
        .await?;
    let mut counts = std::collections::BTreeMap::new();
    for row in rows {
        *counts.entry(row).or_insert(0) += 1;
    }
    let mut counts: Vec<_> = counts
        .into_iter()
        .map(|((tenant, _), count)| (tenant, count))
        .collect();
    counts.sort();
    Ok(counts)
}

/// The customers, in batches of two, of a feed that keeps no staging once a run is done.
struct Unstaged;

impl Feed for Unstaged {
    const NAME: &'static str = "unstaged";
    const KEEPS_STAGING: bool = false;
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(CUSTOMERS)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_feed_that_keeps_no_staging_deletes_its_runs_staging_when_each_is_done()
-> laravel::Result<()> {
    within(tenant("acme"), run(&ImportCustomers::of(CUSTOMERS))).await?;
    let id = within(tenant("acme"), start(&Unstaged)).await?;

    let report = within(tenant("acme"), resume(&Unstaged, id)).await?;
    let after_the_run = staged_by_run().await?;
    db::table("conveyance_staging")
        .insert(values! {
            tenant_id: "acme",
            run_id: id,
            number: 6,
            record: serde_json::json!([["Customer ID", "C-1"]]),
        })
        .await?;
    let again = within(tenant("acme"), resume(&Unstaged, id)).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(counts(&again), (6, 3, 3));
    assert_eq!(after_the_run, [("acme".to_owned(), 6)]);
    assert_eq!(staged_by_run().await?, [("acme".to_owned(), 6)]);
    assert_eq!(
        quarantine().await?.len(),
        6,
        "each run keeps its quarantine"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_prune_deletes_the_staging_of_each_done_run_of_its_feed_and_tenant_past_its_age(
    app: laravel::Application,
) -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let done = within(tenant("acme"), run(&feed)).await?;
    within(tenant("globex"), run(&feed)).await?;
    within(tenant("acme"), run(&SyncCustomers::of(VALID))).await?;
    let undone = within(tenant("acme"), start(&feed)).await?;
    db::table("conveyance_staging")
        .insert(values! {
            tenant_id: "acme",
            run_id: undone,
            number: 1,
            record: serde_json::json!([["Customer ID", "C-1"]]),
        })
        .await?;
    let before = staged_by_run().await?;
    app.travel(std::time::Duration::from_hours(1));

    let young = within(
        tenant("acme"),
        prune(&feed, std::time::Duration::from_hours(2)),
    )
    .await?;
    let never = within(tenant("acme"), prune(&feed, std::time::Duration::MAX)).await?;
    let outages = outage(2, false);
    let stopped = within(
        tenant("acme"),
        prune(&feed, std::time::Duration::from_mins(30)),
    )
    .await
    .expect_err("the outage stops the second delete");
    outages.end();
    let after_the_outage = staged_by_run().await?;
    let pruned = within(
        tenant("acme"),
        prune(&feed, std::time::Duration::from_mins(30)),
    )
    .await?;
    let again = within(
        tenant("acme"),
        prune(&feed, std::time::Duration::from_mins(30)),
    )
    .await?;

    assert_eq!(
        before,
        [
            ("acme".to_owned(), 1),
            ("acme".to_owned(), 2),
            ("acme".to_owned(), 6),
            ("globex".to_owned(), 6),
        ]
    );
    assert_eq!((young, never), (0, 0), "no done run is old enough");
    assert!(stopped.is::<Outage>(), "{stopped}");
    assert!(
        after_the_outage.contains(&("acme".to_owned(), 4)),
        "the first delete took a batch of two: {after_the_outage:?}"
    );
    assert_eq!((pruned, again), (4, 0));
    assert_eq!(
        staged_by_run().await?,
        [
            ("acme".to_owned(), 1),
            ("acme".to_owned(), 2),
            ("globex".to_owned(), 6),
        ],
        "the undone run, the other feed, and the other tenant keep their staging"
    );
    let report = within(tenant("acme"), resume(&feed, done.run)).await?;
    assert_eq!(counts(&report), (6, 3, 3), "the run's row stays");
    assert_eq!(
        quarantine().await?.len(),
        6,
        "each tenant's quarantine stays"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_forgotten_tenant_s_records_go_500_at_a_time_and_a_later_call_deletes_the_rest()
-> laravel::Result<()> {
    let run = laravel::str::uuid7();
    for numbers in [1..=600, 601..=1_200] {
        let rows: Vec<_> = numbers
            .map(|number: i64| {
                values! {
                    tenant_id: "acme",
                    run_id: run,
                    number: number,
                    record: serde_json::json!([]),
                }
            })
            .collect();
        db::table("conveyance_staging").insert(rows).await?;
    }
    let mut left = Vec::new();

    for _ in 0..2 {
        let outages = outage(3, true);
        let stopped = within(tenant("acme"), forget_tenant())
            .await
            .expect_err("the outage stops the call after its first delete of records");
        outages.end();
        assert!(stopped.is::<Outage>(), "{stopped}");
        left.push(staged().await?.len());
    }
    let deleted = within(tenant("acme"), forget_tenant()).await?;

    assert_eq!(left, [700, 200]);
    assert_eq!(deleted, 200);
    assert_eq!(staged().await?, []);
    Ok(())
}

/// The customers of a CSV text, as the sync of `SyncCustomers`, in batches of one, with a feed that
/// supersedes its older runs. With `newer`, a newer run of the feed goes to its end after the first
/// batch. With `fails`, its first `finish` fails.
struct LatestCustomers {
    sync: SyncCustomers,
    newer: bool,
}

impl LatestCustomers {
    fn of(text: &'static str) -> Self {
        Self {
            sync: SyncCustomers::of(text),
            newer: false,
        }
    }

    fn failing(text: &'static str) -> Self {
        let mut feed = Self::of(text);
        feed.sync.fails = true;
        feed
    }
}

impl Feed for LatestCustomers {
    const NAME: &'static str = "latest_customers";
    const SUPERSEDES: bool = true;
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        self.sync.source()
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        self.sync.input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        self.sync.write(rows, batch).await
    }

    async fn after_batch(
        &self,
        batch: &Batch,
        _: &redhaven_conveyance::BatchCounts,
    ) -> laravel::Result<()> {
        if self.newer && batch.first() == 1 {
            newer_run().await?;
        }
        Ok(())
    }

    async fn finish(&self, run: &redhaven_conveyance::Run) -> laravel::Result<()> {
        self.sync.finish(run).await
    }

    fn batch_size(&self) -> usize {
        1
    }
}

/// The type breaks the cycle of a feed whose callback runs the feed.
fn newer_run() -> std::pin::Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>> {
    Box::pin(async { run(&LatestCustomers::of(NEWER)).await.map(drop) })
}

const NEWER: &str = "\
Customer ID,Email,Name,Seats
C-1,ada@analytical.example,Ada Lovelace,12
C-2,grace@navy.example,Grace Hopper,3
C-3,edsger@example.com,Edsger Dijkstra,1
";

fn newer_customers() -> Vec<(String, String)> {
    [
        ("C-1", "ada@analytical.example"),
        ("C-2", "grace@navy.example"),
        ("C-3", "edsger@example.com"),
    ]
    .map(|(id, email)| (id.to_owned(), email.to_owned()))
    .to_vec()
}

async fn state_of<F: Feed>(run: laravel::str::Uuid) -> laravel::Result<(State, u64)> {
    let status = status::<F>(run).await?.expect("the run");
    Ok((status.state, status.report.attempts))
}

#[laravel::test(app = common::create)]
async fn an_older_run_that_resumes_after_a_newer_one_is_refused_and_deletes_nothing()
-> laravel::Result<()> {
    let old = LatestCustomers::failing(VALID);
    let failed = start(&old).await?;
    let waiting = start(&old).await?;
    let _ = resume(&old, failed).await.expect_err("the finish fails");

    let new = run(&LatestCustomers::of(NEWER)).await?;

    for run in [failed, waiting, failed] {
        let error = resume(&old, run).await.expect_err("a newer run took over");
        let superseded = error.downcast_ref::<Superseded>().expect("superseded");
        assert_eq!(superseded.feed, "latest_customers");
    }
    assert_eq!(
        old.sync.finished().len(),
        1,
        "no finish after the newer run"
    );
    assert_eq!(synced().await?, newer_customers());
    let superseded = State::Superseded;
    assert_eq!(state_of::<LatestCustomers>(failed).await?, (superseded, 1));
    assert_eq!(state_of::<LatestCustomers>(waiting).await?, (superseded, 0));
    let again = resume(&LatestCustomers::of(NEWER), new.run).await?;
    assert_eq!(again, new, "the newer run stays done");
    let list = async |state| -> laravel::Result<Vec<_>> {
        let page = redhaven_conveyance::runs::<LatestCustomers>(RunsQuery::default().state(state));
        Ok(page.await?.runs.iter().map(|run| run.report.run).collect())
    };
    assert_eq!(list(superseded).await?, [waiting, failed]);
    assert_eq!(list(State::Running).await?, [] as [laravel::str::Uuid; 0]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_in_progress_stops_when_a_newer_one_takes_over() -> laravel::Result<()> {
    let old = LatestCustomers {
        newer: true,
        ..LatestCustomers::of(VALID)
    };
    let id = start(&old).await?;

    let error = resume(&old, id).await.expect_err("a newer run took over");

    assert!(error.is::<Superseded>(), "{error}");
    assert_eq!(old.sync.finished(), []);
    assert_eq!(synced().await?, newer_customers());
    let status = status::<LatestCustomers>(id).await?.expect("the run");
    assert_eq!(
        (status.state, status.report.written),
        (State::Superseded, 1)
    );
    Ok(())
}

/// The row of a `start` can reach the database after the first resume of a newer run.
#[laravel::test(app = common::create)]
async fn a_run_that_a_newer_one_did_not_see_supersedes_itself() -> laravel::Result<()> {
    let feed = LatestCustomers::of(NEWER);
    let new = run(&feed).await?;
    let old = LatestCustomers::of(VALID);
    let id = start(&old).await?;
    let earlier = laravel::now().timestamp() - SignedDuration::from_mins(1);
    db::table("conveyance_runs")
        .filter(col("id").eq(id))
        .update(values! { started_at: earlier })
        .await?;

    let error = resume(&old, id).await.expect_err("a newer run took over");

    assert!(error.is::<Superseded>(), "{error}");
    assert_eq!(synced().await?, newer_customers());
    assert_eq!(
        state_of::<LatestCustomers>(id).await?,
        (State::Superseded, 1)
    );
    assert_eq!(state_of::<LatestCustomers>(new.run).await?.0, State::Done);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_resume_of_a_done_run_supersedes_none() -> laravel::Result<()> {
    let old = start(&LatestCustomers::of(VALID)).await?;
    let feed = LatestCustomers::of(NEWER);
    let new = run(&feed).await?;
    // As a run that failed before its feed had `SUPERSEDES`.
    db::table("conveyance_runs")
        .filter(col("id").eq(old))
        .update(values! { status: "failed" })
        .await?;

    assert_eq!(resume(&feed, new.run).await?, new);

    assert_eq!(state_of::<LatestCustomers>(old).await?, (State::Failed, 0));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_newer_run_supersedes_only_older_runs_of_its_feed_and_tenant() -> laravel::Result<()> {
    let feed = LatestCustomers::of(VALID);
    let other_feed = start(&SyncCustomers::of(VALID)).await?;
    let other_tenant = within(tenant("acme"), start(&feed)).await?;
    let old = start(&feed).await?;
    let pending = start(&feed).await?;

    resume(&feed, old).await?;

    assert_eq!(state_of::<LatestCustomers>(old).await?, (State::Done, 1));
    assert_eq!(
        state_of::<LatestCustomers>(pending).await?,
        (State::Pending, 0),
        "a run that no call resumed takes over from none, and a newer one stays"
    );
    resume(&feed, pending).await?;
    assert_eq!(state_of::<LatestCustomers>(old).await?, (State::Done, 1));
    assert_eq!(
        state_of::<SyncCustomers>(other_feed).await?,
        (State::Pending, 0)
    );
    let in_acme = within(tenant("acme"), state_of::<LatestCustomers>(other_tenant)).await?;
    assert_eq!(in_acme, (State::Pending, 0));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_feed_that_does_not_supersede_runs_each_run_to_its_end() -> laravel::Result<()> {
    let feed = SyncCustomers::of(VALID);
    let old = start(&feed).await?;
    run(&feed).await?;

    resume(&feed, old).await?;

    assert_eq!(state_of::<SyncCustomers>(old).await?, (State::Done, 1));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_prune_deletes_the_staging_of_a_superseded_run_past_its_age(
    app: laravel::Application,
) -> laravel::Result<()> {
    let old = LatestCustomers::failing(VALID);
    let id = start(&old).await?;
    let _ = resume(&old, id).await.expect_err("the finish fails");
    let before_a_newer_run = prune(&old, std::time::Duration::ZERO).await?;
    run(&LatestCustomers::of(NEWER)).await?;
    app.travel(std::time::Duration::from_hours(1));

    let young = prune(&old, std::time::Duration::from_hours(2)).await?;
    let pruned = prune(&old, std::time::Duration::from_mins(30)).await?;

    assert_eq!((before_a_newer_run, young, pruned), (0, 0, 2 + 3));
    assert_eq!(staged().await?, []);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cancelled_run_writes_nothing_more_and_keeps_what_it_wrote() -> laravel::Result<()> {
    let feed = LatestCustomers::failing(VALID);
    let failed = start(&feed).await?;
    let _ = resume(&feed, failed).await.expect_err("the finish fails");
    let waiting = start(&feed).await?;

    let cancelled = cancel::<LatestCustomers>(failed).await?;
    let pending = cancel::<LatestCustomers>(waiting).await?;

    assert_eq!(
        (
            cancelled.state,
            cancelled.report.written,
            cancelled.finished_at
        ),
        (State::Cancelled, 2, None)
    );
    assert_eq!(
        (pending.state, pending.report.attempts),
        (State::Cancelled, 0)
    );
    for run in [failed, waiting] {
        let error = resume(&feed, run).await.expect_err("the run is cancelled");
        let cancelled = error.downcast_ref::<Cancelled>().expect("cancelled");
        assert_eq!(cancelled.feed, "latest_customers");
    }
    assert_eq!(cancel::<LatestCustomers>(failed).await?, cancelled);
    assert_eq!(feed.sync.finished().len(), 1, "no finish after the cancel");
    assert_eq!(synced().await?.len(), 2, "the committed batches stay");
    let list = async |state| -> laravel::Result<Vec<_>> {
        let page = redhaven_conveyance::runs::<LatestCustomers>(RunsQuery::default().state(state));
        Ok(page.await?.runs.iter().map(|run| run.report.run).collect())
    };
    assert_eq!(list(State::Cancelled).await?, [waiting, failed]);
    assert_eq!(list(State::Running).await?, [] as [laravel::str::Uuid; 0]);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cancel_reaches_only_an_undone_run_of_its_feed_and_tenant() -> laravel::Result<()> {
    let feed = SyncCustomers::of(VALID);
    let done = run(&feed).await?.run;
    let before = status::<SyncCustomers>(done).await?.expect("the run");
    let in_acme = within(tenant("acme"), start(&feed)).await?;

    assert_eq!(cancel::<SyncCustomers>(done).await?, before);

    let other_feed = cancel::<ImportCustomers>(done).await.expect_err("no run");
    let other_tenant = cancel::<SyncCustomers>(in_acme).await.expect_err("no run");
    for error in [other_feed, other_tenant] {
        assert!(
            matches!(conveyance(&error), Error::UnknownRun { .. }),
            "{error}"
        );
    }
    let in_acme = within(tenant("acme"), state_of::<SyncCustomers>(in_acme)).await?;
    assert_eq!(in_acme, (State::Pending, 0));
    Ok(())
}

/// The customers, in batches of one. The application cancels the run after its first batch.
struct CancelledCustomers;

impl Feed for CancelledCustomers {
    const NAME: &'static str = "cancelled_customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(VALID)
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(VALID).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    async fn after_batch(
        &self,
        batch: &Batch,
        _: &redhaven_conveyance::BatchCounts,
    ) -> laravel::Result<()> {
        cancel::<Self>(batch.run()).await.map(drop)
    }

    fn batch_size(&self) -> usize {
        1
    }
}

#[laravel::test(app = common::create)]
async fn a_cancel_stops_a_run_in_progress_at_its_next_step() -> laravel::Result<()> {
    let id = start(&CancelledCustomers).await?;

    let error = resume(&CancelledCustomers, id)
        .await
        .expect_err("cancelled");

    assert!(error.is::<Cancelled>(), "{error}");
    let status = status::<CancelledCustomers>(id).await?.expect("the run");
    assert_eq!(
        (status.state, status.report.read, status.report.written),
        (State::Cancelled, 1, 1)
    );
    assert_eq!(status.error, None);
    assert_eq!(customers().await?.len(), 1);
    Ok(())
}

/// Two old runs of `acme`, one done and one cancelled, and four runs that a cleanup of old runs of
/// `customers` in `acme` keeps: one that failed, one that is young, one of another tenant, and one
/// of another feed. Each has six staged records, and each but the failed one has three in the
/// quarantine. It returns the two old runs, then the failed one, then the young one.
async fn old_runs(app: &laravel::Application) -> laravel::Result<[laravel::str::Uuid; 4]> {
    let feed = ImportCustomers::of(CUSTOMERS);
    within(tenant("globex"), run(&feed)).await?;
    within(tenant("acme"), run(&SyncCustomers::of(CUSTOMERS))).await?;
    let done = within(tenant("acme"), run(&feed)).await?.run;
    let ended = within(tenant("acme"), run(&feed)).await?.run;
    let failed = within(tenant("acme"), run(&feed)).await?.run;
    for (run, status) in [(ended, "cancelled"), (failed, "failed")] {
        db::table("conveyance_runs")
            .filter(col("id").eq(run))
            .update(values! { status: status })
            .await?;
    }
    app.travel(std::time::Duration::from_hours(1));
    let young = within(tenant("acme"), run(&feed)).await?.run;
    Ok([done, ended, failed, young])
}

/// The runs of `acme` that have a row in `table`, by the column of their ID.
async fn runs_in(
    table: &'static str,
    id: &'static str,
) -> laravel::Result<Vec<laravel::str::Uuid>> {
    let rows: Vec<(laravel::str::Uuid,)> = db::table(table)
        .select([id])
        .filter(col("tenant_id").eq("acme"))
        .order_by(id)
        .get()
        .await?;
    let mut runs: Vec<_> = rows.into_iter().map(|(run,)| run).collect();
    runs.dedup();
    Ok(runs)
}

const HALF_AN_HOUR: std::time::Duration = std::time::Duration::from_mins(30);

#[laravel::test(app = common::create)]
async fn a_prune_of_the_quarantine_deletes_the_records_of_old_ended_runs_alone(
    app: laravel::Application,
) -> laravel::Result<()> {
    let [done, ended, failed, young] = old_runs(&app).await?;
    let prune = |age| within(tenant("acme"), prune_quarantine::<ImportCustomers>(age));

    let none = prune(std::time::Duration::from_hours(2)).await?;
    let never = prune(std::time::Duration::MAX).await?;
    let pruned = prune(HALF_AN_HOUR).await?;
    let again = prune(HALF_AN_HOUR).await?;

    assert_eq!((none, never, pruned, again), (0, 0, 3 + 3, 0));
    let kept = runs_in("conveyance_quarantine", "run_id").await?;
    assert_eq!(
        kept.len(),
        3,
        "the failed run, the young one, the other feed's"
    );
    assert!(kept.contains(&failed) && kept.contains(&young), "{kept:?}");
    let globex = quarantine().await?;
    assert_eq!(globex.iter().filter(|row| row.0 == "globex").count(), 3);
    for table in [("conveyance_runs", "id"), ("conveyance_staging", "run_id")] {
        let kept = runs_in(table.0, table.1).await?;
        assert!(kept.contains(&done) && kept.contains(&ended), "{table:?}");
    }
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_forgotten_run_leaves_no_row_and_the_other_runs_stay(
    app: laravel::Application,
) -> laravel::Result<()> {
    let [done, _, failed, young] = old_runs(&app).await?;
    let customers_before = customers().await?;
    let forget = |age| within(tenant("acme"), forget_runs::<ImportCustomers>(age));

    let none = forget(std::time::Duration::from_hours(2)).await?;
    // The read of the runs, then a read and a delete of the first run's staging.
    let outages = outage(3, true);
    let stopped = forget(HALF_AN_HOUR).await.expect_err("the outage");
    outages.end();
    let after_the_outage = runs_in("conveyance_runs", "id").await?.len();
    let forgotten = forget(HALF_AN_HOUR).await?;
    let again = forget(HALF_AN_HOUR).await?;

    assert!(stopped.is::<Outage>(), "{stopped}");
    assert_eq!(after_the_outage, 5, "the row of a run goes last");
    assert_eq!((none, forgotten, again), (0, 2, 0));
    for (table, id) in [
        ("conveyance_runs", "id"),
        ("conveyance_staging", "run_id"),
        ("conveyance_quarantine", "run_id"),
    ] {
        let kept = runs_in(table, id).await?;
        assert_eq!(kept.len(), 3, "{table}: {kept:?}");
        assert!(kept.contains(&failed) && kept.contains(&young), "{table}");
    }
    let globex: Vec<_> = runs()
        .await?
        .into_iter()
        .filter(|run| run.0 == "globex")
        .collect();
    assert_eq!(globex.len(), 1);
    assert_eq!(customers().await?, customers_before);
    let gone = within(tenant("acme"), status::<ImportCustomers>(done)).await?;
    assert_eq!(gone, None);
    Ok(())
}

/// Without the newer run's row, nothing would tell the older run that a newer one took over.
#[laravel::test(app = common::create)]
async fn an_older_run_stays_refused_after_the_newer_one_is_forgotten() -> laravel::Result<()> {
    let old = LatestCustomers::of(VALID);
    let id = start(&old).await?;
    run(&LatestCustomers::of(NEWER)).await?;
    // As a run that failed before its feed had `SUPERSEDES`.
    db::table("conveyance_runs")
        .filter(col("id").eq(id))
        .update(values! { status: "failed" })
        .await?;

    let forgotten = forget_runs::<LatestCustomers>(std::time::Duration::ZERO).await?;

    assert_eq!(forgotten, 2);
    let error = resume(&old, id).await.expect_err("the run is gone");
    assert!(
        matches!(conveyance(&error), Error::UnknownRun { .. }),
        "{error}"
    );
    assert_eq!(synced().await?, newer_customers());
    Ok(())
}

/// The customers of a CSV source.
struct CustomersOf(Csv);

impl Feed for CustomersOf {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        self.0.clone()
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        1
    }
}

/// `CUSTOMERS`, as Excel exports it in Western Europe, with an accent in the name of `C-2`.
fn of_excel(name: &str) -> std::path::PathBuf {
    let text = CUSTOMERS.replace(',', ";").replace("Grace", "Gr\u{e2}ce");
    let bytes: Vec<u8> = text
        .chars()
        .map(|char| u8::try_from(char).unwrap())
        .collect();
    let path = std::path::PathBuf::from(file(name, ""));
    std::fs::write(&path, bytes).unwrap();
    path
}

/// The names of the staged records, in their order.
async fn staged_names() -> laravel::Result<Vec<String>> {
    let rows: Vec<(serde_json::Value,)> = db::table("conveyance_staging")
        .select(["record"])
        .order_by("number")
        .get()
        .await?;
    Ok(rows
        .iter()
        .map(|(record,)| {
            let fields: Vec<(String, String)> = serde_json::from_value(record.clone()).unwrap();
            fields
                .into_iter()
                .find_map(|(name, value)| (name == "Name").then_some(value))
                .expect("a name")
        })
        .collect())
}

#[laravel::test(app = common::create)]
async fn a_run_of_an_export_of_excel_gives_the_rows_and_quarantine_of_the_csv()
-> laravel::Result<()> {
    let source = Csv::file(of_excel("excel"))
        .delimiter(b';')
        .encoding("windows-1252");

    let report = run(&CustomersOf(source)).await?;

    assert_eq!((report.read, report.written, report.rejected), (6, 3, 3));
    assert_eq!(
        customers().await?,
        [
            customer("", "C-1", "ada@analytical.example", 14),
            customer("", "C-2", "grace@example.com", 3),
        ]
    );
    assert_eq!(staged_names().await?[1], "Gr\u{e2}ce Hopper");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_that_an_encoding_stopped_goes_on_once_the_feed_names_it() -> laravel::Result<()> {
    let source = Csv::file(of_excel("stopped")).delimiter(b';');
    let feed = CustomersOf(source.clone());
    let id = start(&feed).await?;

    let error = resume(&feed, id).await.expect_err("the file isn't UTF-8");

    let Error::Unreadable { message, .. } = conveyance(&error) else {
        panic!("{error}");
    };
    assert!(message.contains("`Csv::encoding`"), "{message}");
    let stopped = status::<CustomersOf>(id).await?.expect("the run");
    assert_eq!((stopped.state, stopped.report.written), (State::Failed, 1));

    let report = resume(&CustomersOf(source.encoding("latin1")), id).await?;

    assert_eq!((report.read, report.written, report.rejected), (6, 3, 3));
    assert_eq!(staged_names().await?[1], "Gr\u{e2}ce Hopper");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_text_in_memory_has_a_delimiter_and_no_encoding() -> laravel::Result<()> {
    let source = Csv::text("id\tname\n1\tRen\u{e9}e\n")
        .encoding("windows-1252")
        .delimiter(b'\t');

    let read = source.read(None, 5).await?;

    assert_eq!(
        read.records,
        [Record::new([("id", "1"), ("name", "Ren\u{e9}e")])]
    );
    Ok(())
}

/// The customers, in batches of two, of a feed that requires two columns and stops a run that
/// rejected more than `most` records.
struct StrictCustomers {
    text: String,
    most: u64,
    finished: std::sync::atomic::AtomicBool,
}

impl StrictCustomers {
    fn of(text: impl Into<String>, most: u64) -> Self {
        Self {
            text: text.into(),
            most,
            finished: false.into(),
        }
    }

    fn finished(&self) -> bool {
        self.finished.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl Feed for StrictCustomers {
    const NAME: &'static str = "strict_customers";
    const REQUIRES: &'static [&'static str] = &["Customer ID", "Email"];
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::text(self.text.as_str())
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn tolerates(&self, run: &redhaven_conveyance::Run) -> bool {
        assert!(
            run.rejected() > 0,
            "a run without a rejected record asks nothing"
        );
        run.rejected() <= self.most
    }

    fn finish(
        &self,
        _: &redhaven_conveyance::Run,
    ) -> impl Future<Output = laravel::Result<()>> + Send {
        self.finished
            .store(true, std::sync::atomic::Ordering::Relaxed);
        std::future::ready(Ok(()))
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_run_without_a_required_column_stops_before_it_stages_a_record() -> laravel::Result<()> {
    let renamed = StrictCustomers::of(CUSTOMERS.replace("Email", "E-mail"), 3);
    let semicolons = StrictCustomers::of(CUSTOMERS.replace(',', ";"), 3);
    let id = start(&renamed).await?;

    for (feed, missing) in [
        (&renamed, &["Email"][..]),
        (&semicolons, &["Customer ID", "Email"]),
    ] {
        let error = resume(feed, id).await.expect_err("a column is missing");

        let error = error.downcast_ref::<MissingColumns>().expect("missing");
        assert_eq!(
            (error.feed, &error.columns[..]),
            ("strict_customers", missing)
        );
        assert!(
            error
                .to_string()
                .contains(&format!("`{}`", missing.join("`, `")))
        );
        let stopped = status::<StrictCustomers>(id).await?.expect("the run");
        assert_eq!(
            (stopped.state, counts(&stopped.report)),
            (State::Failed, (0, 0, 0))
        );
        assert_eq!(staged().await?, []);
        assert!(!feed.finished());
    }

    let report = resume(&StrictCustomers::of(CUSTOMERS, 3), id).await?;

    assert_eq!(counts(&report), (6, 3, 3), "the mended source goes on");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_required_column_can_be_absent_from_a_short_record_or_an_empty_source()
-> laravel::Result<()> {
    let short = "Customer ID,Email,Name,Seats\nC-1\nC-2,grace@example.com,Grace,3\nC-3\nC-4\n";

    let report = run(&StrictCustomers::of(short, 3)).await?;
    let empty = run(&StrictCustomers::of("Customer ID\n", 0)).await?;

    assert_eq!(counts(&report), (4, 1, 3));
    assert_eq!(counts(&empty), (0, 0, 0));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_that_rejects_more_than_its_feed_tolerates_stops_until_it_does() -> laravel::Result<()>
{
    // Of the batches of two, the second has two rejected records, and the last has one.
    let strict = StrictCustomers::of(CUSTOMERS, 1);
    let id = start(&strict).await?;

    for attempt in 1..=2 {
        let error = resume(&strict, id)
            .await
            .expect_err("too many are rejected");

        let error = error.downcast_ref::<TooManyRejected>().expect("too many");
        assert_eq!(
            (error.feed, error.rejected, error.read),
            ("strict_customers", 2, 4)
        );
        let stopped = status::<StrictCustomers>(id).await?.expect("the run");
        assert_eq!(
            (
                stopped.state,
                counts(&stopped.report),
                stopped.report.attempts
            ),
            (State::Failed, (4, 2, 2), attempt)
        );
        assert_eq!(quarantine().await?.len(), 2, "the errors are there to read");
    }

    let lenient = StrictCustomers::of(CUSTOMERS, 2);
    let error = resume(&lenient, id).await.expect_err("the last batch");
    assert!(error.is::<TooManyRejected>(), "{error}");
    assert!(!strict.finished() && !lenient.finished(), "no finish");
    assert_eq!(quarantine().await?.len(), 3);

    let last = StrictCustomers::of(CUSTOMERS, 3);
    let report = resume(&last, id).await?;

    assert_eq!((counts(&report), last.finished()), ((6, 3, 3), true));
    assert_eq!(customers().await?, expected_customers(""));
    let done = resume(&strict, id).await?;
    assert_eq!(done.rejected, 3, "a done run asks nothing");
    Ok(())
}

/// The customers of `ImportCustomers`, once their feed was mended: it takes the email of `C-3` and
/// the seats of `C-5`, and still rejects the seats of `C-4`. Its batch check rejects `taken`.
struct MendedCustomers {
    batch: usize,
    taken: &'static str,
}

impl MendedCustomers {
    fn in_batches_of(batch: usize) -> Self {
        Self { batch, taken: "" }
    }
}

impl Feed for MendedCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        panic!("a retry reads no source")
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        let mut record = record.clone();
        if record.get("Email") == Some("not an email") {
            record = record.with("Email", "edsger@example.com");
        }
        if record.get("Seats") == Some("0") {
            record = record.with("Seats", "1");
        }
        ImportCustomers::of(CUSTOMERS).input(&record)
    }

    async fn check_batch(
        &self,
        rows: Vec<CustomerInput>,
        batch: &Batch,
    ) -> laravel::Result<Vec<Result<CustomerInput, laravel::validation::InvalidInput>>> {
        assert!(batch.first() >= 3, "the first records were valid");
        let taken = || laravel::validation::InvalidInput::new().with("external_id", "is taken");
        std::future::ready(Ok(rows
            .into_iter()
            .map(|row| {
                if row.external_id == self.taken {
                    Err(taken())
                } else {
                    Ok(row)
                }
            })
            .collect()))
        .await
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        self.batch
    }
}

/// The customers after a retry by `MendedCustomers`.
fn mended_customers(tenant: &str) -> Vec<(String, String, String, i64)> {
    vec![
        customer(tenant, "C-1", "ada@analytical.example", 14),
        customer(tenant, "C-2", "grace@example.com", 3),
        customer(tenant, "C-3", "edsger@example.com", 4),
        customer(tenant, "C-5", "ken@example.com", 1),
    ]
}

/// The number and the names of the fields with errors, of each record in the run's quarantine.
async fn rejected_fields(run: laravel::str::Uuid) -> laravel::Result<Vec<(u64, Vec<String>)>> {
    let rows = rejected::<ImportCustomers>(run, 0).await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let fields = row.errors.as_object().unwrap().keys().cloned().collect();
            (row.number, fields)
        })
        .collect())
}

#[laravel::test(app = common::create)]
async fn a_retry_writes_the_records_that_the_mended_feed_takes() -> laravel::Result<()> {
    for batch in [1, 2, 500] {
        let tenant_id = format!("batch-{batch}");
        let feed = MendedCustomers::in_batches_of(batch);
        within(tenant(&tenant_id), async {
            let before = run(&ImportCustomers::of(CUSTOMERS)).await?;

            let report = retry_rejected(&feed, before.run).await?;

            assert_eq!(counts(&report), (6, 5, 1), "batches of {batch}");
            assert_eq!(report.attempts, before.attempts);
            assert_eq!(
                rejected_fields(before.run).await?,
                [(4, vec!["record".to_owned()])]
            );
            let status = status::<ImportCustomers>(before.run).await?.unwrap();
            assert_eq!((status.state, &status.report), (State::Done, &report));
            assert_eq!(retry_rejected(&feed, before.run).await?, report);
            Ok::<_, laravel::Error>(())
        })
        .await?;
    }
    let expected: Vec<_> = ["batch-1", "batch-2", "batch-500"]
        .into_iter()
        .flat_map(mended_customers)
        .collect();
    assert_eq!(customers().await?, expected);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_retry_changes_no_other_run(app: laravel::Application) -> laravel::Result<()> {
    app.freeze_time();
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = run(&feed).await?.run;
    let other = run(&feed).await?.run;
    let before = status::<ImportCustomers>(other).await?;
    app.travel(std::time::Duration::from_hours(1));

    retry_rejected(&MendedCustomers::in_batches_of(500), id).await?;

    assert_eq!(status::<ImportCustomers>(other).await?, before);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_record_that_a_retry_rejects_stays_with_its_new_errors() -> laravel::Result<()> {
    let id = run(&ImportCustomers::of(CUSTOMERS)).await?.run;
    let feed = MendedCustomers {
        batch: 500,
        taken: "C-3",
    };

    let report = retry_rejected(&feed, id).await?;

    assert_eq!(counts(&report), (6, 4, 2));
    let rows = rejected::<ImportCustomers>(id, 0).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].number, 3);
    assert_eq!(rows[0].record.get("Email"), Some("not an email"));
    assert_eq!(
        rows[0].errors,
        serde_json::json!({ "external_id": ["is taken"] })
    );
    assert_eq!(rows[1].number, 4);
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_outage_at_any_statement_of_a_retry_leaves_whole_batches() -> laravel::Result<()> {
    let feed = MendedCustomers::in_batches_of(1);
    let mut stopped = 0;
    for at in 0..60 {
        let tenant_id = format!("at-{at:02}");
        let id = within(tenant(&tenant_id), run(&ImportCustomers::of(CUSTOMERS)))
            .await?
            .run;

        let outages = outage(at, true);
        let first = within(tenant(&tenant_id), retry_rejected(&feed, id)).await;
        outages.end();

        let left = within(tenant(&tenant_id), async {
            let status = status::<ImportCustomers>(id).await?.unwrap();
            let left = rejected::<ImportCustomers>(id, 0).await?.len() as u64;
            assert_eq!(status.state, State::Done);
            assert_eq!(status.report.rejected, left, "an outage at {at}");
            assert_eq!(status.report.written, 6 - left, "an outage at {at}");
            Ok::<_, laravel::Error>(left)
        })
        .await?;
        let wrote = customers().await?;
        let wrote = wrote.iter().filter(|row| row.0 == tenant_id).count() as u64;
        assert_eq!(wrote, 5 - left, "an outage at {at}");

        let report = within(tenant(&tenant_id), retry_rejected(&feed, id)).await?;
        assert_eq!(counts(&report), (6, 5, 1), "an outage at {at}");
        match first {
            Err(error) => {
                assert!(error.is::<Outage>(), "{error}");
                stopped += 1;
            }
            Ok(_) => break,
        }
    }
    assert!((20..60).contains(&stopped), "{stopped} statements");
    Ok(())
}

#[laravel::test(app = common::create)]
async fn only_a_done_run_of_the_feed_and_tenant_retries_its_records() -> laravel::Result<()> {
    let mended = MendedCustomers::in_batches_of(500);
    let done = run(&ImportCustomers::of(CUSTOMERS)).await?.run;
    let pending = start(&ImportCustomers::of(CUSTOMERS)).await?;
    let cancelled = start(&ImportCustomers::of(CUSTOMERS)).await?;
    cancel::<ImportCustomers>(cancelled).await?;

    for run in [pending, cancelled] {
        let error = retry_rejected(&mended, run).await.expect_err("not done");
        assert_eq!(
            error.downcast_ref::<NotDone>().expect("not done").feed,
            "customers"
        );
    }
    let unknown = [
        retry_rejected(&SyncCustomers::of(CUSTOMERS), done)
            .await
            .err(),
        within(tenant("acme"), retry_rejected(&mended, done))
            .await
            .err(),
        rejected::<SyncCustomers>(done, 0).await.err(),
        within(tenant("acme"), rejected::<ImportCustomers>(done, 0))
            .await
            .err(),
    ];
    for error in unknown {
        let error = error.expect("no such run");
        assert!(
            matches!(conveyance(&error), Error::UnknownRun { .. }),
            "{error}"
        );
    }
    assert_eq!(rejected_fields(done).await?.len(), 3);
    assert_eq!(customers().await?, expected_customers(""));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_list_of_rejected_records_goes_on_after_a_number() -> laravel::Result<()> {
    use std::fmt::Write as _;

    let mut text = "Customer ID,Email,Name,Seats\n".to_owned();
    for number in 1..=60 {
        writeln!(text, "C-{number},no email,Ada,1").unwrap();
    }
    let id = run(&StrictCustomers::of(text, 60)).await?.run;

    let list = async |after| -> laravel::Result<Vec<u64>> {
        let rows = rejected::<StrictCustomers>(id, after).await?;
        Ok(rows.iter().map(|row| row.number).collect())
    };

    assert_eq!(list(0).await?, (1..=50).collect::<Vec<_>>());
    assert_eq!(list(50).await?, (51..=60).collect::<Vec<_>>());
    assert_eq!(list(60).await?, [] as [u64; 0]);
    Ok(())
}

/// The customers of `LatestCustomers`, mended. With `newer`, its write runs a newer run first.
struct MendedLatest {
    newer: bool,
}

impl Feed for MendedLatest {
    const NAME: &'static str = "latest_customers";
    const SUPERSEDES: bool = true;
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        panic!("a retry reads no source")
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        MendedCustomers::in_batches_of(1).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        if self.newer {
            newer_run().await?;
        }
        SyncCustomers::of(CUSTOMERS).write(rows, batch).await
    }
}

#[laravel::test(app = common::create)]
async fn a_retry_of_an_older_run_writes_nothing_over_a_newer_one() -> laravel::Result<()> {
    let older = run(&LatestCustomers::of(CUSTOMERS)).await?.run;
    let before = synced().await?;

    let during = MendedLatest { newer: true };
    let error = retry_rejected(&during, older)
        .await
        .expect_err("a newer run");
    assert!(error.is::<Superseded>(), "{error}");
    assert_eq!(synced().await?, before, "the batch rolled back");

    let mended = MendedLatest { newer: false };
    start(&LatestCustomers::of(NEWER)).await?;
    let report = retry_rejected(&mended, older).await?;
    assert_eq!(counts(&report), (6, 5, 1), "no call resumed the newer run");

    run(&LatestCustomers::of(NEWER)).await?;
    let error = retry_rejected(&mended, older)
        .await
        .expect_err("a newer run");
    assert!(error.is::<Superseded>(), "{error}");
    assert_eq!(synced().await?, newer_customers());
    Ok(())
}

/// The customers of `MendedCustomers`, in batches of one, whose write the database cancels.
struct CancelledRetry(Cancels);

impl Feed for CancelledRetry {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        panic!("a retry reads no source")
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        MendedCustomers::in_batches_of(1).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        self.0.write(rows, batch).await
    }

    fn batch_size(&self) -> usize {
        1
    }
}

#[laravel::test(app = common::create)]
async fn a_retry_that_the_database_cancels_tries_each_batch_ten_times() -> laravel::Result<()> {
    let id = run(&ImportCustomers::of(CUSTOMERS)).await?.run;
    let calls = |feed: &CancelledRetry| feed.0.calls.lock().unwrap().len();

    let ten = CancelledRetry(Cancels::of(10, ErrorKind::Deadlock, None));
    let _ = retry_rejected(&ten, id)
        .await
        .expect_err("the tenth cancel");
    assert_eq!(calls(&ten), 10);

    let other = CancelledRetry(Cancels::of(1, ErrorKind::CheckViolation, Some(3819)));
    let _ = retry_rejected(&other, id).await.expect_err("no cancel");
    assert_eq!(calls(&other), 1);

    let inside = CancelledRetry(Cancels::of(1, ErrorKind::Deadlock, None));
    let _ = Box::pin(db::transaction(async |_| retry_rejected(&inside, id).await))
        .await
        .expect_err("the caller's transaction is cancelled too");
    assert_eq!(calls(&inside), 1);
    assert_eq!(rejected_fields(id).await?.len(), 3);
    assert_eq!(customers().await?, expected_customers(""));

    let nine = CancelledRetry(Cancels::of(9, ErrorKind::Deadlock, None));
    let report = retry_rejected(&nine, id).await?;
    assert_eq!((counts(&report), calls(&nine)), ((6, 5, 1), 2 * 10));
    assert_eq!(customers().await?, mended_customers(""));
    Ok(())
}
