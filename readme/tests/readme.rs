//! The Rust examples of `README.md` that need no tenancy package, each in a test or in code that a
//! test runs. A context around an example, such as a feed or a route, is what an application would
//! have.

mod app;

use std::collections::HashMap;
use std::future::{Ready, ready};
use std::sync::Mutex;

use app::feed::{CustomerInput, ImportCustomers};
use laravel::db::{self, col, values};
use laravel::foundation::ApplicationBuilder;
use laravel::str::Uuid;
use laravel::testing::prelude::*;
use redhaven_conveyance::{Batch, BatchCounts, Feed, Record, Table};
use serde_json::{Value, json};

fn testing(builder: ApplicationBuilder) -> Application {
    app::testing(builder, "legacy").create()
}

fn create() -> Application {
    testing(Application::configure())
}

mod runs {
    use super::*;

    redhaven_conveyance::resume_job!(ResumeImport, ImportCustomers);

    #[laravel::test(app = create)]
    async fn a_run_goes_to_its_end_now_or_in_a_job() -> laravel::Result<()> {
        let feed = app::feed();
        let report = redhaven_conveyance::run(&feed).await?;

        let run = redhaven_conveyance::start(&feed).await?;
        ResumeImport { feed, run }.dispatch().await?;

        assert_eq!((report.read, report.written, report.rejected), (3, 2, 1));
        let status = redhaven_conveyance::status::<ImportCustomers>(run).await?;
        assert_eq!(status.expect("the run").report.written, 2);
        Ok(())
    }
}

mod the_options_of_the_job {
    use super::*;

    static TOLD: Mutex<Vec<(Uuid, String)>> = Mutex::new(Vec::new());

    fn tell_the_team(run: Uuid, error: String) -> Ready<laravel::Result<()>> {
        TOLD.lock().unwrap().push((run, error));
        ready(Ok(()))
    }

    redhaven_conveyance::resume_job! {
        pub struct ResumeImport(ImportCustomers);
        job(tries = 3, unique_for = 1.hours());
        unique_id = |job| job.run;
        failed = |job, error| tell_the_team(job.run, error.to_string()).await;
    }

    #[laravel::test(app = create)]
    async fn a_job_that_failed_for_good_tells_the_team() {
        let feed = app::feed();
        let run = laravel::str::uuid7();

        let error = ResumeImport { feed, run }.dispatch().await;

        let error = error.expect_err("no run has the ID").to_string();
        assert_eq!(*TOLD.lock().unwrap(), [(run, error)]);
    }
}

/// A feed that declares each part of the README's examples that is on its own there.
mod a_whole_feed {
    use super::*;
    use redhaven_conveyance::Csv;

    use redhaven_conveyance::Run;

    #[derive(Default)]
    struct Progress(Mutex<Vec<(Uuid, u64, u64)>>);

    impl Progress {
        fn push(&self, run: Uuid, written: u64, rejected: u64) -> Ready<laravel::Result<()>> {
            self.0.lock().unwrap().push((run, written, rejected));
            ready(Ok(()))
        }
    }

    struct SyncCustomers {
        text: &'static str,
        progress: Progress,
    }

    impl Feed for SyncCustomers {
        const NAME: &'static str = "customers";
        const VERSION: Option<u32> = Some(2);
        const REQUIRES: &'static [&'static str] = &["Customer ID", "Email"];
        const SUPERSEDES: bool = true;
        type Source = Csv;
        type Input = CustomerInput;

        fn source(&self) -> Csv {
            Csv::text(self.text)
        }

        fn input(&self, record: &Record) -> Value {
            app::feed().input(record)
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
            db::table("customers")
                .upsert(rows, ["tenant_id", "external_id"], ["email", "run_id"])
                .await?;
            Ok(())
        }

        async fn after_batch(&self, batch: &Batch, counts: &BatchCounts) -> laravel::Result<()> {
            let run = counts.run();
            self.progress
                .push(batch.run(), run.written(), run.rejected())
                .await
        }

        fn tolerates(&self, run: &Run) -> bool {
            run.rejected() <= 10 || run.rejected() * 20 <= run.read()
        }

        async fn finish(&self, run: &Run) -> laravel::Result<()> {
            if run.rejected() > 0 || run.read() == 0 {
                return Ok(());
            }
            db::table("customers")
                .filter(
                    col("tenant_id").eq(run.tenant().unwrap_or_default())
                        & col("run_id").ne(run.id()),
                )
                .delete()
                .await?;
            Ok(())
        }
    }

    #[laravel::test(app = create)]
    async fn a_run_deletes_what_its_source_no_longer_has() -> laravel::Result<()> {
        let mut feed = SyncCustomers {
            text: "Customer ID,Email,Seats\nC-1,ada@example.com,1\nC-2,grace@example.com,1\n",
            progress: Progress::default(),
        };
        let first = redhaven_conveyance::run(&feed).await?;
        feed.text = "Customer ID,Email,Seats\nC-2,grace@example.com,1\n";

        let second = redhaven_conveyance::run(&feed).await?;

        let left: Vec<String> = db::table("customers").pluck("external_id").await?;
        assert_eq!(left, ["C-2"]);
        assert_eq!(
            *feed.progress.0.lock().unwrap(),
            [(first.run, 2, 0), (second.run, 1, 0)]
        );
        Ok(())
    }
}

mod sources {
    use super::*;
    use redhaven_conveyance::{Csv, Source};

    use laravel::http::client;
    use redhaven_conveyance::Rest;

    struct Config {
        sftp_host_key: String,
        sftp_password: String,
        api_token: String,
    }

    fn config() -> Config {
        Config {
            sftp_host_key: "ssh-ed25519 AAAA".to_owned(),
            sftp_password: "the password".to_owned(),
            api_token: "the token".to_owned(),
        }
    }

    #[test]
    fn a_file_on_an_sftp_server() {
        use redhaven_conveyance::{Csv, Sftp};

        let config = config();
        let server = Sftp::server("sftp.example.com", config.sftp_host_key)
            .port(2222)
            .password("imports", config.sftp_password);
        let source = Csv::sftp(&server, "exports/customers.csv");

        let text = format!("{source:?}");
        assert!(text.contains("sftp.example.com"), "{text}");
        assert!(!text.contains("the password"), "{text}");
    }

    #[laravel::test(app = create)]
    async fn a_csv_from_excel() -> laravel::Result<()> {
        let source = Csv::file("customers.csv")
            .delimiter(b';')
            .encoding("windows-1252");

        let read = source.read(None, 10).await?;
        assert_eq!(read.records[0].get("Name"), Some("Zoë"));
        Ok(())
    }

    #[laravel::test(app = create)]
    async fn the_pages_of_an_api() -> laravel::Result<()> {
        let api = client::fake().prevent_stray_requests().with(
            "api.example.com/*",
            |request: &client::Request| {
                let (id, next) = if request.url().ends_with("?cursor=c2") {
                    (2, "")
                } else {
                    (1, "c2")
                };
                client::response().json(json!({
                    "data": [{ "id": id }],
                    "meta": { "next_cursor": next },
                }))
            },
        );
        let config = config();
        let source =
            Rest::new(client::get("https://api.example.com/customers").token(config.api_token))
                .records("/data")
                .page_cursor("cursor", "/meta/next_cursor");

        let first = source.read(None, 1).await?;
        let second = source.read(Some(&first.cursor), 1).await?;

        assert_eq!(second.records[0].get("id"), Some("2"));
        assert!(second.end);
        api.assert_sent(|request| request.has_header("authorization", "Bearer the token"));
        Ok(())
    }
}

mod only_what_changed {
    use super::*;
    use laravel::db::Values;
    use laravel::time::Timestamp;

    use std::time::Duration;

    struct SyncCustomers {
        whole: bool,
    }

    impl Feed for SyncCustomers {
        const NAME: &'static str = "legacy-customers";
        type Source = Table;
        type Input = CustomerInput;

        const SUPERSEDES: bool = true;

        fn source(&self) -> Table {
            let table = Table::on("legacy", "customers");
            if self.whole {
                table.changed_at("updated_at")
            } else {
                table.changed_since_last_run("updated_at", Duration::from_mins(5))
            }
        }

        fn input(&self, record: &Record) -> Value {
            json!({
                "external_id": record.text("external_id"),
                "email": record.text("email"),
                "seats": record.number("seats"),
            })
        }

        async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
            app::feed().write(rows, batch).await
        }
    }

    async fn legacy<T>(work: impl Future<Output = laravel::Result<T>>) -> laravel::Result<T> {
        Box::pin(db::using_connection("legacy", work)).await
    }

    async fn read(whole: bool) -> laravel::Result<u64> {
        let report = redhaven_conveyance::run(&SyncCustomers { whole }).await?;
        Ok(report.read)
    }

    fn customer(id: &str, updated_at: Timestamp) -> Values {
        values! {
            tenant_id: "",
            external_id: id,
            email: "ada@example.com",
            updated_at: updated_at,
        }
    }

    #[laravel::test(app = create)]
    async fn a_run_reads_only_the_rows_that_changed() -> laravel::Result<()> {
        legacy(db::migrate()).await?;
        let now = laravel::now().timestamp();
        let rows = [customer("C-1", now - 1.hours()), customer("C-2", now)];
        legacy(async { db::table("customers").insert(rows).await }).await?;

        assert_eq!(read(false).await?, 2, "the first run reads each row");
        assert_eq!(read(false).await?, 1, "only the row in the overlap");
        assert_eq!(read(true).await?, 2, "the whole table");
        Ok(())
    }
}

mod changing_and_checking_records {
    use super::*;

    use redhaven_conveyance::{Csv, Mapped, Source};

    use laravel::validation::InvalidInput;

    /// The orders of the customers' file: each has a customer's email as the customer's number.
    struct ImportOrders;

    #[laravel::input]
    struct OrderInput {
        number: String,
        customer: String,
        customer_id: Option<i64>,
    }

    impl Feed for ImportOrders {
        const NAME: &'static str = "orders";
        type Source = Mapped<Csv>;
        type Input = OrderInput;

        fn source(&self) -> Mapped<Csv> {
            Csv::file("storage/app/imports/customers.csv").map(|record| {
                let email = record
                    .get("Email")
                    .unwrap_or_default()
                    .trim()
                    .to_lowercase();
                record.with("Email", email)
            })
        }

        fn input(&self, record: &Record) -> Value {
            json!({ "number": record.text("Customer ID"), "customer": record.text("Email") })
        }

        async fn check_batch(
            &self,
            rows: Vec<OrderInput>,
            batch: &Batch,
        ) -> laravel::Result<Vec<Result<OrderInput, InvalidInput>>> {
            let numbers: Vec<_> = rows.iter().map(|row| row.customer.clone()).collect();
            let known: Vec<(String, i64)> = db::table("customers")
                .select(["number", "id"])
                .filter(
                    col("tenant_id").eq(batch.tenant().unwrap_or_default())
                        & col("number").is_in(&numbers),
                )
                .get()
                .await?;
            let known: HashMap<_, _> = known.into_iter().collect();
            Ok(rows
                .into_iter()
                .map(|mut row| match known.get(&row.customer) {
                    Some(id) => {
                        row.customer_id = Some(*id);
                        Ok(row)
                    }
                    None => Err(InvalidInput::new().with("customer", "no customer has the number")),
                })
                .collect())
        }

        async fn write(&self, rows: Vec<OrderInput>, _: &Batch) -> laravel::Result<()> {
            for row in rows {
                db::table("orders")
                    .insert(values! {
                        tenant_id: "",
                        number: row.number,
                        customer_id: row.customer_id,
                    })
                    .await?;
            }
            Ok(())
        }
    }

    #[laravel::test(app = create)]
    async fn an_order_of_an_unknown_customer_is_rejected() -> laravel::Result<()> {
        let ada = values! {
            tenant_id: "",
            external_id: "C-1",
            email: "ada@example.com",
            number: "ada@example.com",
        };
        db::table("customers").insert(ada).await?;

        let report = redhaven_conveyance::run(&ImportOrders).await?;

        assert_eq!((report.written, report.rejected), (1, 2));
        let orders: Vec<String> = db::table("orders").pluck("number").await?;
        assert_eq!(orders, ["C-1"]);
        Ok(())
    }
}

mod the_quarantine {
    use super::*;

    #[laravel::test(app = create)]
    async fn a_retry_tries_the_rejected_records_again() -> laravel::Result<()> {
        let feed = app::feed();
        let run = redhaven_conveyance::run(&feed).await?.run;

        for row in redhaven_conveyance::rejected::<ImportCustomers>(run, 0).await? {
            println!(
                "{}: {:?} {}",
                row.number,
                row.record.get("Email"),
                row.errors
            );
        }

        let report = redhaven_conveyance::retry_rejected(&feed, run).await?;
        println!(
            "{} written, {} still rejected",
            report.written, report.rejected
        );

        assert_eq!((report.written, report.rejected), (2, 1));
        Ok(())
    }
}

mod ending_and_deleting_runs {
    use super::*;

    use redhaven_conveyance::State;

    use std::time::Duration;

    const DAY: Duration = Duration::from_hours(24);

    #[laravel::test(app = create)]
    async fn a_cancelled_run_ends() -> laravel::Result<()> {
        let run = redhaven_conveyance::start(&app::feed()).await?;

        let status = redhaven_conveyance::cancel::<ImportCustomers>(run).await?;
        if status.state == State::Done {
            println!("the run was already done");
        }

        assert_eq!(status.state, State::Cancelled);
        Ok(())
    }

    #[laravel::test(app = create)]
    async fn a_cleanup_deletes_only_old_runs(app: Application) -> laravel::Result<()> {
        let feed = app::feed();
        let run = redhaven_conveyance::run(&feed).await?.run;
        let clean_up = || async {
            redhaven_conveyance::prune(&feed, 7 * DAY).await?;
            redhaven_conveyance::prune_quarantine::<ImportCustomers>(30 * DAY).await?;
            redhaven_conveyance::forget_runs::<ImportCustomers>(365 * DAY).await?;
            redhaven_conveyance::status::<ImportCustomers>(run).await
        };

        assert!(clean_up().await?.is_some());
        app.travel(366 * DAY);
        assert!(clean_up().await?.is_none());
        Ok(())
    }
}

mod watching_a_run {
    use super::*;

    use redhaven_conveyance::State;

    async fn show(run: Uuid) -> laravel::Result<()> {
        let Some(status) = redhaven_conveyance::status::<ImportCustomers>(run).await? else {
            return Err(laravel::abort(404));
        };
        match status.state {
            State::Done => println!(
                "{} written, {} in the quarantine",
                status.report.written, status.report.rejected
            ),
            State::Failed => println!(
                "stopped at {} of {}: {:?}",
                status.report.written + status.report.rejected,
                status.report.read,
                status.error
            ),
            _ => println!("{} records read", status.report.read),
        }
        Ok(())
    }

    #[laravel::test(app = create)]
    async fn an_unknown_run_is_404() -> laravel::Result<()> {
        show(redhaven_conveyance::run(&app::feed()).await?.run).await?;

        let error = show(laravel::str::uuid7())
            .await
            .expect_err("no run has the ID");

        assert_eq!(error.status(), 404);
        Ok(())
    }
}

mod the_list_of_runs {
    use super::*;

    use std::time::Duration;

    use redhaven_conveyance::{RunsQuery, State};

    #[laravel::test(app = create)]
    async fn a_run_that_is_done_is_not_crashed() -> laravel::Result<()> {
        redhaven_conveyance::run(&app::feed()).await?;

        let crashed = RunsQuery::default()
            .state(State::Running)
            .unchanged_for(Duration::from_hours(1));
        let page = redhaven_conveyance::runs::<ImportCustomers>(crashed.clone()).await?;
        if let Some(next) = page.next {
            let second = redhaven_conveyance::runs::<ImportCustomers>(crashed.after(next)).await?;
            println!("{} more", second.runs.len());
        }

        assert_eq!(page.runs.len(), 0);
        Ok(())
    }
}

mod requests {
    use super::*;
    use laravel::http::{Next, StatusCode, middleware};

    redhaven_conveyance::resume_job! {
        #[derive(Clone)]
        struct ResumeImport(ImportCustomers);
    }

    #[laravel::input]
    #[validate(anyone)]
    struct NewImport {
        file: String,
    }

    async fn start(Valid(form): Valid<NewImport>) -> laravel::Result<StatusCode> {
        let feed = ImportCustomers {
            path: format!("storage/app/imports/{}", form.file),
        };
        let run = redhaven_conveyance::start(&feed).await?;
        ResumeImport { feed, run }.dispatch().await?;
        Ok(StatusCode::ACCEPTED)
    }

    #[middleware]
    async fn ensure_admin(request: Request, next: Next) -> laravel::Result<Response> {
        laravel::abort_unless(request.header("x-admin").is_some(), 403)?;
        Ok(next.run(request).await)
    }

    fn configure() -> ApplicationBuilder {
        use redhaven_conveyance::StatusRoute;

        Application::configure().with_providers(|providers| {
            providers.add(StatusRoute::<ImportCustomers>::at("/imports", ensure_admin));
        })
    }

    fn with_routes() -> Application {
        testing(configure().with_routing(|routing, _| {
            routing.api(|route| {
                route.post("/imports", start);
            });
        }))
    }

    #[laravel::test(app = with_routes)]
    async fn a_request_starts_an_import(app: Application) {
        let queue = laravel::queue::fake();
        app.post("/api/imports")
            .json(json!({ "file": "customers.csv" }))
            .await
            .assert_status(202);
        for job in queue.pushed::<ResumeImport>() {
            app.job(job.job().clone()).await.assert_succeeded();
        }

        app.get("/api/imports/runs").await.assert_status(403);
        let runs: Value = app
            .get("/api/imports/runs")
            .header("x-admin", "1")
            .await
            .assert_ok()
            .json();
        assert_eq!(runs["runs"][0]["status"], "done");
    }
}
