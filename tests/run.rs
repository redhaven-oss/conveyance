//! A run of a feed from its start to its end, and from each point where it can stop. The program
//! has no tenancy package, so the work outside a tenant has the runs of no tenant.

mod common;

use common::*;
use laravel::db::{self, col, values};
use laravel::http::StatusCode;
use redhaven_conveyance::{Batch, Csv, Error, Feed, Parquet, Report, Xlsx, resume, run, start};

fn expected_customers(tenant: &str) -> Vec<(String, String, String, i64)> {
    vec![
        customer(tenant, "C-1", "ada@analytical.example", 14),
        customer(tenant, "C-2", "grace@example.com", 3),
    ]
}

fn expected_quarantine(tenant: &str) -> Vec<(String, i64, Vec<String>)> {
    let fields = |field: &str| vec![field.to_owned()];
    vec![
        (tenant.to_owned(), 3, fields("email")),
        (tenant.to_owned(), 4, fields("record")),
        (tenant.to_owned(), 5, fields("seats")),
    ]
}

fn counts(report: &Report) -> (u64, u64, u64) {
    (report.read, report.written, report.rejected)
}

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
        let claimed = errors.len() - usize::from(at == 0) - after_the_end;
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
    outage(4, false);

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
    outage(5, false);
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

/// A workbook with a sheet of notes, then a sheet of the customers of a CSV text. A value that is
/// a number is a number of the sheet.
fn workbook(text: &str) -> Vec<u8> {
    let mut workbook = rust_xlsxwriter::Workbook::new();
    let notes = workbook.add_worksheet().set_name("Notes").unwrap();
    notes.write(0, 0, "Exported from the CRM").unwrap();
    let sheet = workbook.add_worksheet().set_name("Customers").unwrap();
    for (row, line) in (0..).zip(text.lines()) {
        for (column, value) in (0..).zip(line.split(',')) {
            match value.parse::<i64>() {
                Ok(number) => sheet.write(row, column, number).unwrap(),
                Err(_) => sheet.write(row, column, value).unwrap(),
            };
        }
    }
    workbook.save_to_buffer().unwrap()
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
    outage(5, false);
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

/// A Parquet file of the customers of a CSV text, a column of text for each column of the CSV,
/// in row groups of two rows.
fn parquet(text: &str) -> Vec<u8> {
    let mut lines = text.lines().map(|line| line.split(',').collect::<Vec<_>>());
    let headers = lines.next().unwrap();
    let rows: Vec<_> = lines.collect();
    let columns = headers.iter().enumerate().map(|(column, name)| {
        let values: Vec<&str> = rows.iter().map(|row| row[column]).collect();
        let values: arrow_array::ArrayRef =
            std::sync::Arc::new(arrow_array::StringArray::from(values));
        (*name, values)
    });
    let batch = arrow_array::RecordBatch::try_from_iter(columns).unwrap();
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    bytes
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
            checkpoints.insert(cursor);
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
    outage(5, false);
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

async fn rows_of(
    tenant_id: &str,
) -> laravel::Result<(
    Vec<(String, String, String, i64)>,
    Vec<(String, i64, Vec<String>)>,
)> {
    let rows = customers()
        .await?
        .into_iter()
        .filter(|row| row.0 == tenant_id)
        .collect();
    let rejected = quarantine()
        .await?
        .into_iter()
        .filter(|row| row.0 == tenant_id)
        .collect();
    Ok((rows, rejected))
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
async fn a_resume_reads_its_copy_of_a_file_on_a_disk() -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    disk.put("imports/customers.csv", CUSTOMERS).await?;
    let feed = ImportFrom {
        then: Some((
            "imports/customers.csv",
            b"Customer ID,Email,Name,Seats\n".to_vec(),
        )),
        ..ImportFrom::of(Csv::disk("local", "imports/customers.csv"))
    };

    let report = run(&feed).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(
        rows_of("").await?,
        (expected_customers(""), expected_quarantine(""))
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_resume_after_a_file_on_a_disk_changed_stops_the_run() -> laravel::Result<()> {
    let disk = laravel::storage::fake("local")?;
    disk.put("imports/customers.csv", CUSTOMERS).await?;
    let feed = ImportFrom::of(Csv::disk("local", "imports/customers.csv"));
    let id = start(&feed).await?;
    outage(5, false);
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
