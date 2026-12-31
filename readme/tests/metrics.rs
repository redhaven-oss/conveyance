//! The README's `main` that exports the metrics, run as a program.

mod app;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, ExitCode};

mod program {
    use std::process::ExitCode;
    use std::sync::OnceLock;

    use opentelemetry_otlp::MetricExporter;
    use opentelemetry_sdk::metrics::SdkMeterProvider;
    use tracing_opentelemetry::MetricsLayer;
    use tracing_subscriber::Layer;
    use tracing_subscriber::filter::{LevelFilter, Targets};

    mod app {
        use laravel::Application;
        use laravel::console::clap;
        use laravel::foundation::ApplicationBuilder;

        /// Imports the customers.
        #[derive(clap::Parser)]
        #[command(name = "import")]
        struct Import;

        #[laravel::console::command]
        impl Import {
            async fn handle(self) -> laravel::Result<()> {
                redhaven_conveyance::run(&crate::app::feed()).await?;
                Ok(())
            }
        }

        pub fn configure() -> ApplicationBuilder {
            crate::app::testing(Application::configure(), "other").with_commands(|commands, _| {
                commands.add::<Import>();
            })
        }
    }

    static METRICS: OnceLock<SdkMeterProvider> = OnceLock::new();

    pub fn main() -> ExitCode {
        let code = app::configure()
            .with_logging(|logging, _| {
                let exporter = MetricExporter::builder().with_http().build();
                let exporter = exporter.expect("the OTEL_* variables are valid");
                let metrics = SdkMeterProvider::builder()
                    .with_periodic_exporter(exporter)
                    .build();
                let conveyance =
                    Targets::new().with_target("redhaven_conveyance", LevelFilter::TRACE);
                logging.layer(MetricsLayer::new(metrics.clone()).with_filter(conveyance));
                let _ = METRICS.set(metrics);
            })
            .run();
        if let Some(metrics) = METRICS.get() {
            let _ = metrics.shutdown();
        }
        code
    }
}

/// The variable that says that this process is the program.
const PROGRAM: &str = "README_PROGRAM";

/// Runs this test again in a process of its own, with a collector. There, the argument `import`
/// picks this test, and is the command that `main` runs.
#[test]
fn import() {
    if std::env::var_os(PROGRAM).is_some() {
        assert_eq!(program::main(), ExitCode::SUCCESS);
        return;
    }
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = collector.local_addr().unwrap();

    let sent = std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut program = Command::new(std::env::current_exe().unwrap());
            let program = program
                .arg("import")
                .env(PROGRAM, "1")
                .env("OTEL_EXPORTER_OTLP_ENDPOINT", format!("http://{address}"));
            let ended = program.output().unwrap();
            // Without a request, `accept` waits for this connection, and not for ever.
            drop(TcpStream::connect(address));
            assert!(ended.status.success(), "{ended:?}");
        });
        let (mut request, _) = collector.accept().unwrap();
        let mut sent = Vec::new();
        let mut part = [0; 4096];
        while !holds(&sent, "conveyance.runs.done") {
            let read = request.read(&mut part).unwrap();
            assert!(
                read > 0,
                "the program sent no count: {}",
                String::from_utf8_lossy(&sent)
            );
            sent.extend(&part[..read]);
        }
        request
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
            .unwrap();
        sent
    });

    assert!(holds(&sent, "/v1/metrics"));
}

fn holds(sent: &[u8], text: &str) -> bool {
    sent.windows(text.len()).any(|part| part == text.as_bytes())
}
