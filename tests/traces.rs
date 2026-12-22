//! The spans and events of `tracing` that a run emits, read with a layer of the test's own. An
//! application sends them on with its subscriber, such as Laravel's, to OpenTelemetry.

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::deployment::Deployment;
use common::*;
use laravel::db::{self, ErrorKind, values};
use laravel::str::Uuid;
use redhaven_conveyance::{resume, run, start};
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;

/// A span or an event of Conveyance: its name, its fields, and, for an event, the name of its
/// span.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
    name: String,
    fields: BTreeMap<String, String>,
    span: Option<String>,
}

/// Keeps each span of Conveyance when it closes, and each event of Conveyance.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<Seen>>>);

struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

fn of_conveyance(target: &str) -> bool {
    target.starts_with("redhaven_conveyance")
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Kept {
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let mut fields = Fields(BTreeMap::new());
        attributes.record(&mut fields);
        context.span(id).unwrap().extensions_mut().insert(fields);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, context: Context<'_, S>) {
        let span = context.span(id).unwrap();
        let mut extensions = span.extensions_mut();
        values.record(extensions.get_mut::<Fields>().unwrap());
    }

    fn on_event(&self, event: &Event<'_>, context: Context<'_, S>) {
        if !of_conveyance(event.metadata().target()) {
            return;
        }
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(Seen {
            name: event.metadata().name().to_owned(),
            fields: fields.0,
            span: context.event_span(event).map(|span| span.name().to_owned()),
        });
    }

    fn on_close(&self, id: Id, context: Context<'_, S>) {
        let span = context.span(&id).unwrap();
        if !of_conveyance(span.metadata().target()) {
            return;
        }
        let fields = span.extensions().get::<Fields>().unwrap().0.clone();
        self.0.lock().unwrap().push(Seen {
            name: span.name().to_owned(),
            fields,
            span: None,
        });
    }
}

impl Kept {
    /// What `work` emitted.
    async fn of<T>(work: impl Future<Output = T>) -> (T, Vec<Seen>) {
        let kept = Self::default();
        let subscriber = tracing_subscriber::registry().with(kept.clone());
        let result = Box::pin(work.with_subscriber(subscriber)).await;
        let seen = kept.0.lock().unwrap().clone();
        (result, seen)
    }
}

/// No event.
const NONE: [BTreeMap<String, String>; 0] = [];

fn named<'a>(seen: &'a [Seen], name: &str) -> Vec<&'a Seen> {
    seen.iter().filter(|seen| seen.name == name).collect()
}

fn fields(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

/// The fields of each event of `name`, without its message.
fn events(seen: &[Seen], name: &str) -> Vec<BTreeMap<String, String>> {
    named(seen, name)
        .into_iter()
        .map(|seen| {
            assert_eq!(seen.span.as_deref(), Some("conveyance.run"), "{seen:?}");
            let mut fields = seen.fields.clone();
            fields.remove("message");
            fields
        })
        .collect()
}

/// The sum of each counter, by the name of its metric. A layer of metrics makes a label of each
/// other field, its message too, so the feed is the only one.
fn metrics(seen: &[Seen]) -> BTreeMap<String, u64> {
    let mut metrics = BTreeMap::new();
    for mut fields in events(seen, "conveyance.count") {
        assert_eq!(fields.remove("feed").as_deref(), Some("customers"));
        for (name, value) in fields {
            let metric = name.strip_prefix("monotonic_counter.");
            let metric = metric.unwrap_or_else(|| panic!("`{name}` would be a label"));
            *metrics.entry(metric.to_owned()).or_default() += value.parse::<u64>().unwrap();
        }
    }
    metrics
}

/// The metrics of the records of `CUSTOMERS`, each counted once, and of `runs`.
fn counted(runs: &[(&str, u64)]) -> BTreeMap<String, u64> {
    [
        ("conveyance.records.read", 6),
        ("conveyance.records.written", 3),
        ("conveyance.records.rejected", 3),
        ("conveyance.runs.done", 1),
    ]
    .iter()
    .chain(runs)
    .map(|(name, value)| ((*name).to_owned(), *value))
    .collect()
}

#[laravel::test(app = common::create)]
async fn a_run_is_a_span_with_an_event_for_each_batch_each_quarantined_record_and_its_end()
-> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = within(tenant("acme"), start(&feed)).await?;

    let (report, seen) = Box::pin(Kept::of(within(tenant("acme"), resume(&feed, id)))).await;

    assert_eq!(counts(&report?), (6, 3, 3));
    let run = id.to_string();
    let spans: Vec<_> = named(&seen, "conveyance.run")
        .into_iter()
        .map(|span| span.fields.clone())
        .collect();
    assert_eq!(
        spans,
        [fields(&[
            ("feed", "customers"),
            ("run", &run),
            ("tenant", "acme"),
            ("attempt", "1"),
            ("read", "6"),
            ("written", "3"),
            ("rejected", "3"),
            ("status", "done"),
        ])]
    );
    let batch = |first: &str, written: &str, rejected: &str| {
        fields(&[
            ("first", first),
            ("records", "2"),
            ("written", written),
            ("rejected", rejected),
        ])
    };
    assert_eq!(
        events(&seen, "conveyance.batch"),
        [
            batch("1", "2", "0"),
            batch("3", "0", "2"),
            batch("5", "1", "1")
        ]
    );
    let quarantined = |number: &str, field: &str| fields(&[("number", number), ("fields", field)]);
    assert_eq!(
        events(&seen, "conveyance.quarantine"),
        [
            quarantined("3", "email"),
            quarantined("4", "record"),
            quarantined("5", "seats"),
        ]
    );
    assert_eq!(
        events(&seen, "conveyance.done"),
        [fields(&[
            ("read", "6"),
            ("written", "3"),
            ("rejected", "3")
        ])]
    );
    assert_eq!(events(&seen, "conveyance.retry"), NONE);
    assert_eq!(events(&seen, "conveyance.resume"), NONE);
    assert_eq!(metrics(&seen), counted(&[]));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn no_span_or_event_holds_a_value_of_a_record() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;
    let outages = outage(9, false);
    let (failed, mut seen) = Box::pin(Kept::of(resume(&feed, id))).await;
    outages.end();
    let (done, more) = Box::pin(Kept::of(resume(&feed, id))).await;
    seen.extend(more);

    assert!(failed.is_err());
    assert_eq!(done?.attempts, 2);
    let values: Vec<&str> = CUSTOMERS
        .lines()
        .flat_map(|line| line.split(','))
        .filter(|value| value.parse::<u64>().is_err())
        .collect();
    let messages = [Outage.to_string()];
    for seen in &seen {
        for (name, text) in &seen.fields {
            for value in values
                .iter()
                .copied()
                .chain(messages.iter().map(String::as_str))
            {
                assert!(
                    !text.contains(value),
                    "the field `{name}` of `{}` holds `{value}`: {text}",
                    seen.name
                );
            }
        }
    }
    Ok(())
}

/// The span of each attempt, and the events of a retry and of a resume, of a run that `stop`
/// stops once.
async fn after(stop: impl FnOnce() -> Outages) -> laravel::Result<(Uuid, Vec<Seen>)> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;
    let outages = stop();
    let (stopped, mut seen) = Box::pin(Kept::of(resume(&feed, id))).await;
    outages.end();
    let _ = stopped.expect_err("the outage stops the attempt");
    let (report, more) = Box::pin(Kept::of(resume(&feed, id))).await;
    seen.extend(more);
    assert_eq!(counts(&report?), (6, 3, 3));
    Ok((id, seen))
}

#[laravel::test(app = common::create)]
async fn a_run_after_a_failed_attempt_is_a_retry() -> laravel::Result<()> {
    let (id, seen) = after(|| outage(9, false)).await?;

    let spans: Vec<_> = named(&seen, "conveyance.run")
        .into_iter()
        .map(|span| span.fields.clone())
        .collect();
    let run = id.to_string();
    assert_eq!(
        spans,
        [
            fields(&[
                ("feed", "customers"),
                ("run", &run),
                ("attempt", "1"),
                ("status", "failed"),
                ("otel.status_code", "error"),
            ]),
            fields(&[
                ("feed", "customers"),
                ("run", &run),
                ("attempt", "2"),
                ("read", "6"),
                ("written", "3"),
                ("rejected", "3"),
                ("status", "done"),
            ]),
        ]
    );
    assert_eq!(
        events(&seen, "conveyance.retry"),
        [fields(&[("attempt", "2"), ("applied", "2")])]
    );
    assert_eq!(events(&seen, "conveyance.resume"), NONE);
    assert_eq!(
        metrics(&seen),
        counted(&[
            ("conveyance.attempts.failed", 1),
            ("conveyance.runs.retried", 1)
        ])
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_run_after_an_attempt_that_never_ended_it_is_a_resume() -> laravel::Result<()> {
    let (_, seen) = after(|| outage(9, true)).await?;

    assert_eq!(
        events(&seen, "conveyance.resume"),
        [fields(&[("attempt", "2"), ("applied", "2")])]
    );
    assert_eq!(events(&seen, "conveyance.retry"), NONE);
    assert_eq!(events(&seen, "conveyance.done").len(), 1);
    assert_eq!(
        metrics(&seen),
        counted(&[
            ("conveyance.attempts.failed", 1),
            ("conveyance.runs.resumed", 1)
        ])
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_cancelled_transaction_is_an_event_and_its_batch_is_one() -> laravel::Result<()> {
    let feed = Cancels::of(2, ErrorKind::Deadlock, None);

    let (report, seen) = Box::pin(Kept::of(run(&feed))).await;

    assert_eq!(report?.attempts, 1);
    let cancelled = |applied: &str, retry: &str| fields(&[("applied", applied), ("retry", retry)]);
    assert_eq!(
        events(&seen, "conveyance.cancelled"),
        [
            cancelled("0", "1"),
            cancelled("0", "2"),
            cancelled("4", "1"),
            cancelled("4", "2"),
            cancelled("6", "1"),
            cancelled("6", "2"),
        ]
    );
    assert_eq!(events(&seen, "conveyance.batch").len(), 3);
    assert_eq!(events(&seen, "conveyance.quarantine").len(), 3);
    assert_eq!(events(&seen, "conveyance.done").len(), 1);
    assert_eq!(events(&seen, "conveyance.retry"), NONE);
    assert_eq!(metrics(&seen), counted(&[]));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn an_after_batch_that_fails_is_an_event_without_its_error() -> laravel::Result<()> {
    let feed = Watched {
        fails: true,
        ..Watched::of(CUSTOMERS)
    };

    let (report, seen) = Box::pin(Kept::of(within(tenant("acme"), run(&feed)))).await;

    let id = report?.run.to_string();
    let failed = |first: &str| {
        fields(&[
            ("feed", "customers"),
            ("run", &id),
            ("tenant", "acme"),
            ("first", first),
        ])
    };
    assert_eq!(
        events(&seen, "conveyance.after_batch_failed"),
        [failed("1"), failed("3"), failed("5")]
    );
    assert_eq!(events(&seen, "conveyance.done").len(), 1);
    let texts = || seen.iter().flat_map(|seen| seen.fields.values());
    assert!(
        texts().all(|text| !text.contains("ada@example.com")),
        "{seen:?}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_resume_of_a_done_run_ends_nothing() -> laravel::Result<()> {
    let feed = ImportCustomers::of(CUSTOMERS);
    let id = start(&feed).await?;
    // Each `resume` of this file runs in `Kept::of`. `tracing` asks the first thread that emits an
    // event whether to keep it, so one without a subscriber can turn it off for the other tests.
    Box::pin(Kept::of(resume(&feed, id))).await.0?;

    let (report, seen) = Box::pin(Kept::of(resume(&feed, id))).await;

    assert_eq!(report?.attempts, 1);
    assert_eq!(events(&seen, "conveyance.done"), NONE);
    assert_eq!(events(&seen, "conveyance.batch"), NONE);
    assert_eq!(named(&seen, "conveyance.run").len(), 1);
    assert_eq!(metrics(&seen), BTreeMap::new());
    Ok(())
}

/// A second worker reads the status `running`. Then the first ends the run, before the claim of the
/// second. The hook runs before the claim's statement has a connection, so it can end the run there.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_whose_run_ends_before_its_claim_resumes_nothing() {
    let deployment = Deployment::new("ended");
    deployment
        .run(deployment.configure().create(), async || {
            let feed = ImportCustomers::of(CUSTOMERS);
            let id = start(&feed).await?;
            let set = |status: &'static str| {
                db::table("conveyance_runs").update(values! { status: status })
            };
            set("running").await?;
            let ended = AtomicBool::new(false);
            db::manager().before_executing(move |query| {
                if query.sql.starts_with("update") && !ended.swap(true, Ordering::SeqCst) {
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(async { set("done").await })
                    })?;
                }
                Ok(())
            });

            let (report, seen) = Box::pin(Kept::of(resume(&feed, id))).await;

            assert_eq!(report?.attempts, 0, "it claimed nothing");
            assert_eq!(events(&seen, "conveyance.resume"), NONE);
            assert_eq!(metrics(&seen), BTreeMap::new());
            Ok(())
        })
        .await;
}
