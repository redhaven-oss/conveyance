//! A run of a feed whose source is a file on an SFTP server, which runs in the test's own process.
//! The program has no tenancy package.

mod common;

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use common::*;
use laravel::db::{self, col};
use redhaven_conveyance::{
    Batch, Csv, Error, Feed, Parquet, Record, Sftp, Source, Xlsx, resume, run, start,
};
#[cfg(unix)]
use redhaven_conveyance_test_sftp::{AgentKey, SshAgent};
use redhaven_conveyance_test_sftp::{PASSPHRASE, PASSWORD, SftpServer, USER};

/// A server with the customers in a CSV file, a workbook, and a Parquet file, in its directory.
struct Served {
    server: Arc<SftpServer>,
    root: tempfile::TempDir,
}

impl Served {
    async fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("customers.csv"), CUSTOMERS).unwrap();
        std::fs::write(root.path().join("customers.xlsx"), workbook(CUSTOMERS)).unwrap();
        std::fs::write(root.path().join("customers.parquet"), parquet(CUSTOMERS)).unwrap();
        Self {
            server: Arc::new(SftpServer::serve(root.path()).await),
            root,
        }
    }

    fn at(&self) -> redhaven_conveyance::SftpServer {
        Sftp::server("127.0.0.1", self.server.host_key.clone()).port(self.server.port)
    }

    fn sftp(&self) -> Sftp {
        self.at().password(USER, PASSWORD)
    }

    fn write(&self, name: &str, contents: &str, modified: u64) {
        let path = self.root.path().join(name);
        std::fs::write(&path, contents).unwrap();
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(modified))
            .unwrap();
    }
}

/// The customers of any source, in batches of two. Its write runs `then` after the first batch.
struct ImportFrom<S> {
    source: S,
    then: Box<dyn Fn() + Send + Sync>,
    batches: AtomicUsize,
}

impl<S> ImportFrom<S> {
    fn of(source: S) -> Self {
        Self::then(source, || {})
    }

    fn then(source: S, then: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            source,
            then: Box::new(then),
            batches: AtomicUsize::new(0),
        }
    }
}

impl<S: Source + Clone + 'static> Feed for ImportFrom<S> {
    const NAME: &'static str = "customers";
    type Source = S;
    type Input = CustomerInput;

    fn source(&self) -> S {
        self.source.clone()
    }

    fn input(&self, record: &Record) -> serde_json::Value {
        ImportCustomers::of(CUSTOMERS).input(record)
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        write_customers(rows, batch).await?;
        if self.batches.fetch_add(1, Ordering::Relaxed) == 0 {
            (self.then)();
        }
        Ok(())
    }

    fn batch_size(&self) -> usize {
        2
    }
}

#[laravel::test(app = common::create)]
async fn a_run_reads_each_kind_of_file_from_an_sftp_server() -> laravel::Result<()> {
    let served = Served::start().await;
    let by_key = served.at().key(USER, served.server.key.clone());
    let encrypted =
        served
            .at()
            .encrypted_key(USER, served.server.encrypted_key.clone(), PASSPHRASE);

    let csv = within(
        tenant("csv"),
        run(&ImportFrom::of(Csv::sftp(&served.sftp(), "customers.csv"))),
    )
    .await?;
    let xlsx = within(
        tenant("xlsx"),
        run(&ImportFrom::of(
            Xlsx::sftp(&by_key, "/customers.xlsx").sheet("Customers"),
        )),
    )
    .await?;
    let parquet = within(
        tenant("parquet"),
        run(&ImportFrom::of(Parquet::sftp(
            &encrypted,
            "customers.parquet",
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
async fn a_run_logs_in_to_a_known_server_with_the_certificate_of_an_encrypted_key()
-> laravel::Result<()> {
    let served = Served::start().await;
    let known_hosts = served.root.path().join("known_hosts");
    let line = format!(
        "[127.0.0.1]:{} {}\n",
        served.server.port, served.server.host_key
    );
    std::fs::write(&known_hosts, line).unwrap();
    let sftp = Sftp::known_server("127.0.0.1", known_hosts)
        .port(served.server.port)
        .certificate(
            USER,
            served.server.other_encrypted_key.clone(),
            Some(PASSPHRASE.to_owned()),
            served.server.certificate.clone(),
        );

    let report = run(&ImportFrom::of(Csv::sftp(&sftp, "customers.csv"))).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    Ok(())
}

#[cfg(unix)]
#[laravel::test(app = common::create)]
async fn a_run_logs_in_with_a_key_of_an_ssh_agent() -> laravel::Result<()> {
    let served = Served::start().await;
    let key = AgentKey {
        key: served.server.key.clone(),
        certificate: None,
        declines: false,
    };
    let agent = SshAgent::serve(served.root.path(), vec![key]);
    let sftp = served.at().agent(USER, &agent.socket);

    let report = run(&ImportFrom::of(Csv::sftp(&sftp, "customers.csv"))).await?;

    assert_eq!(counts(&report), (6, 3, 3));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_read_asks_the_server_for_the_bytes_from_its_checkpoint() -> laravel::Result<()> {
    let served = Served::start().await;
    let mut text = String::from("Customer ID,Email,Name,Seats\n");
    for row in 0..40_000 {
        writeln!(
            text,
            "C-{row},customer-{row}@example.com,Customer {row},{row}"
        )
        .unwrap();
    }
    served.write("large.csv", &text, 1_700_000_000);
    let source = Csv::sftp(&served.sftp(), "large.csv");
    let near_the_end = text.find("C-39998,").unwrap();
    let cursor = format!("{near_the_end}/{}@1700000000000000000", text.len());
    let before = served.server.sent();

    let read = source.read(Some(&cursor), 2).await?;

    assert_eq!(
        read.records[0].get("Customer ID"),
        Some("C-39998"),
        "{:?}",
        read.records
    );
    let sent = served.server.sent() - before;
    assert!(
        sent * 4 < text.len() as u64,
        "the read of the last records of {} bytes asked the server for {sent} bytes",
        text.len()
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_reads_after_the_first_of_a_csv_file_read_no_header_row() -> laravel::Result<()> {
    let served = Served::start().await;
    let mut text = String::from("Customer ID,Email,Name,Seats\n");
    for row in 0..20_000 {
        writeln!(
            text,
            "C-{row},customer-{row}@example.com,Customer {row},{row}"
        )
        .unwrap();
    }
    served.write("large.csv", &text, 1_700_000_000);
    let source = Csv::sftp(&served.sftp(), "large.csv");
    let first = source.read(None, 1_000).await?;
    let opened = served.server.sent();

    let mut cursor = first.cursor;
    let mut reads = 1;
    loop {
        assert!(reads < 100, "the source never ends: {cursor}");
        let read = source.read(Some(&cursor), 1_000).await?;
        reads += 1;
        if read.end {
            break;
        }
        cursor = read.cursor;
    }

    let sent = served.server.sent() - opened;
    assert_eq!(reads, 20);
    assert!(
        sent < (reads - 1) * 300 * 1024,
        "the {} reads after the first, of a CSV file of {} bytes, asked the server for {sent} \
         bytes",
        reads - 1,
        text.len()
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_reads_after_the_first_of_a_workbook_go_on_from_where_it_stopped() -> laravel::Result<()>
{
    let served = Served::start().await;
    let mut text = String::from("Customer ID,Email,Name,Seats\n");
    for row in 0..20_000 {
        writeln!(
            text,
            "C-{row},customer-{row}@example.com,Customer {row},{row}"
        )
        .unwrap();
    }
    let bytes = workbook(&text);
    std::fs::write(served.root.path().join("large.xlsx"), &bytes).unwrap();
    let source = Xlsx::sftp(&served.sftp(), "large.xlsx").sheet("Customers");
    let first = source.read(None, 1_000).await?;
    let opened = served.server.sent();

    let mut cursor = first.cursor;
    let mut records = first.records.len();
    let mut reads = 1;
    loop {
        assert!(reads < 100, "the source never ends: {cursor}");
        let read = source.read(Some(&cursor), 1_000).await?;
        records += read.records.len();
        reads += 1;
        // After each read, so that a source that opens the file again fails at once.
        let sent = served.server.sent() - opened;
        assert!(
            sent < bytes.len() as u64,
            "the {} reads after the first, of a workbook of {} bytes, asked the server for {sent} \
             bytes",
            reads - 1,
            bytes.len()
        );
        if read.end {
            break;
        }
        cursor = read.cursor;
    }

    assert_eq!((records, reads), (20_000, 20));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn the_reads_after_the_first_of_a_parquet_file_go_on_from_where_it_stopped()
-> laravel::Result<()> {
    let served = Served::start().await;
    let mut text = String::from("Customer ID,Email,Name,Seats\n");
    for row in 0..20_000 {
        writeln!(
            text,
            "C-{row},customer-{row}@example.com,Customer {row},{row}"
        )
        .unwrap();
    }
    let bytes = parquet_in_groups(&text, 20_000);
    std::fs::write(served.root.path().join("large.parquet"), &bytes).unwrap();
    let source = Parquet::sftp(&served.sftp(), "large.parquet");
    let first = source.read(None, 1_000).await?;
    let opened = served.server.sent();

    let mut cursor = first.cursor;
    let mut records = first.records.len();
    let mut reads = 1;
    loop {
        assert!(reads < 100, "the source never ends: {cursor}");
        let read = source.read(Some(&cursor), 1_000).await?;
        records += read.records.len();
        reads += 1;
        // After each read, so that a source that opens the file again fails at once.
        let sent = served.server.sent() - opened;
        assert!(
            sent < bytes.len() as u64,
            "the {} reads after the first, of a Parquet file of {} bytes in one row group, asked the \
             server for {sent} bytes",
            reads - 1,
            bytes.len()
        );
        if read.end {
            break;
        }
        cursor = read.cursor;
    }

    assert_eq!((records, reads), (20_000, 20));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_resume_after_a_file_on_an_sftp_server_changed_stops_the_run() -> laravel::Result<()> {
    let served = Served::start().await;
    served.write("customers.csv", CUSTOMERS, 1_700_000_000);
    let feed = ImportFrom::of(Csv::sftp(&served.sftp(), "customers.csv"));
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
    let marked = format!("/{}@1700000000000000000", CUSTOMERS.len());
    assert!(
        cursor
            .as_deref()
            .is_some_and(|cursor| cursor.ends_with(&marked)),
        "{cursor:?}"
    );
    served.write(
        "customers.csv",
        &CUSTOMERS.replace("Ada", "Eva"),
        1_700_000_060,
    );

    let error = resume(&feed, id)
        .await
        .expect_err("the file changed in place");

    assert!(
        matches!(conveyance(&error), Error::SourceChanged { change } if change == "its time of last change was 1700000000000000000, and is 1700000060000000000, in nanoseconds since 1970"),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_first_read_waits_until_no_change_can_keep_the_time_of_a_file_on_an_sftp_server()
-> laravel::Result<()> {
    let served = Served::start().await;
    let changed = UNIX_EPOCH.elapsed()?.as_secs();
    served.write("customers.csv", CUSTOMERS, changed);
    let source = Csv::sftp(&served.sftp(), "customers.csv");

    let (read, ()) = tokio::join!(source.read(None, 1), async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        served.write("customers.csv", &CUSTOMERS.replace("Ada", "Eva"), changed);
    });

    assert_eq!(read?.records[0].get("Name"), Some("Eva Lovelace"));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_failed_read_on_an_sftp_server_stops_the_run_and_a_resume_reads_on() -> laravel::Result<()>
{
    let served = Served::start().await;
    let refusing = Arc::clone(&served.server);
    let feed = ImportFrom::then(Csv::sftp(&served.sftp(), "customers.csv"), move || {
        refusing.refuse(true);
    });
    let id = start(&feed).await?;

    let stopped = resume(&feed, id)
        .await
        .expect_err("the server fails the read of the second batch");
    served.server.refuse(false);
    let report = resume(&feed, id).await?;

    assert!(
        matches!(conveyance(&stopped), Error::Unreadable { record: 0, message } if message.starts_with(&format!(r#"the SFTP server "127.0.0.1:{}" failed the open of "customers.csv": "#, served.server.port))),
        "{stopped}"
    );
    assert_eq!(counts(&report), (6, 3, 3));
    assert_eq!(
        rows_of("").await?,
        (expected_customers(""), expected_quarantine(""))
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_read_after_the_connection_to_an_sftp_server_dropped_connects_again()
-> laravel::Result<()> {
    let served = Served::start().await;
    let source = Csv::sftp(&served.sftp(), "customers.csv");
    let first = source.read(None, 2).await?;

    served.server.disconnect().await;
    let second = source.read(Some(&first.cursor), 2).await?;

    assert_eq!(second.records[0].get("Customer ID"), Some("C-3"));
    Ok(())
}

#[laravel::test(app = common::create)]
async fn a_missing_file_on_an_sftp_server_stops_the_run_and_names_the_server_and_the_file()
-> laravel::Result<()> {
    let served = Served::start().await;
    let feed = ImportFrom::of(Parquet::sftp(&served.sftp(), "missing.parquet"));

    let error = run(&feed).await.expect_err("the server has no such file");

    let expected = format!(
        r#"the SFTP server "127.0.0.1:{}" has no file "missing.parquet""#,
        served.server.port
    );
    assert!(
        matches!(conveyance(&error), Error::Unreadable { record: 0, message } if *message == expected),
        "{error}"
    );
    Ok(())
}

#[laravel::test(app = common::create)]
async fn each_failed_connection_stops_the_run_and_says_why() -> laravel::Result<()> {
    let served = Served::start().await;
    let other = Served::start().await;
    let port = served.server.port;
    let host_key = &served.server.host_key;
    let named = format!(r#"the SFTP server "127.0.0.1:{port}""#);
    let asking = Served::start().await;
    asking.server.ask(&[&[("One-time code: ", true)]]);
    let known_hosts = served.root.path().join("known_hosts");
    std::fs::write(&known_hosts, format!("127.0.0.1 {host_key}\n")).unwrap();
    let closed = {
        let gone = Served::start().await;
        gone.at().password(USER, PASSWORD)
    };
    let cases = [
        (
            Sftp::server("127.0.0.1", other.server.host_key.clone())
                .port(port)
                .password(USER, PASSWORD),
            format!(
                r#"{named} presented the host key "{host_key}", and the source expects "{}""#,
                other.server.host_key
            ),
        ),
        (
            served.at().password(USER, "wrong"),
            format!(r#"{named} refused the login of the user "{USER}""#),
        ),
        (
            served.at().password("someone", PASSWORD),
            format!(r#"{named} refused the login of the user "someone""#),
        ),
        (
            served.at().key(USER, "not a key"),
            format!(
                r#"the private key of the user "{USER}" of {named} isn't an OpenSSH private key, or its passphrase is wrong: "#
            ),
        ),
        (
            Sftp::server("127.0.0.1", "not a key")
                .port(port)
                .password(USER, PASSWORD),
            format!("the host key of {named} isn't an OpenSSH public key: "),
        ),
        (closed, "can't be reached: ".to_owned()),
        (
            Sftp::known_server("127.0.0.1", &known_hosts)
                .port(port)
                .password(USER, PASSWORD),
            format!(
                r#"the source expects an unrevoked key in the known_hosts file "{}" for {named}, and the file has none for "[127.0.0.1]:{port}""#,
                known_hosts.display()
            ),
        ),
        (
            Sftp::known_server("127.0.0.1", served.root.path())
                .port(port)
                .password(USER, PASSWORD),
            format!(
                r#"the source expects an unrevoked key in the known_hosts file "{}" for {named}, and can't read the file: "#,
                served.root.path().display()
            ),
        ),
        (
            served
                .at()
                .certificate(USER, served.server.key.clone(), None, "not a certificate"),
            format!(
                r#"the certificate of the user "{USER}" of {named} isn't an OpenSSH certificate: "#
            ),
        ),
        (
            served.at().agent(USER, "missing.sock"),
            format!(
                r#"the SSH agent gave the user "{USER}" no login to {named}: "missing.sock": "#
            ),
        ),
        (
            asking.at().password(USER, PASSWORD),
            format!(
                r#"asked the user "{USER}" for more than one password, such as a one-time code"#
            ),
        ),
    ];

    for (sftp, expected) in cases {
        let error = run(&ImportFrom::of(Csv::sftp(&sftp, "customers.csv")))
            .await
            .expect_err("the connection fails");

        assert!(
            matches!(conveyance(&error), Error::Unreadable { record: 0, message } if message.starts_with(&expected) || message.contains(&expected)),
            "{expected}\n{error}"
        );
    }
    assert_eq!(rows_of("").await?, (Vec::new(), Vec::new()));
    Ok(())
}

#[test]
fn the_debug_text_of_a_server_holds_no_secret() {
    let password =
        Sftp::server("sftp.example.com", "ssh-ed25519 AAAA").password("imports", "the password");
    let key = Sftp::server("sftp.example.com", "ssh-ed25519 AAAA").encrypted_key(
        "imports",
        "the key",
        "the passphrase",
    );
    let certificate = Sftp::known_server("sftp.example.com", "known_hosts").certificate(
        "imports",
        "the key",
        Some("the passphrase".to_owned()),
        "the certificate",
    );

    for debug in [password, key, certificate].map(|server| format!("{server:?}")) {
        assert!(debug.contains("sftp.example.com"), "{debug}");
        for secret in ["the password", "the key", "the passphrase"] {
            assert!(!debug.contains(secret), "{debug}");
        }
    }
}
