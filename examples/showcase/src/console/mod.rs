//! The application's commands.

use laravel::console::{Console, clap};
use redhaven_conveyance::run;

use crate::feeds;

/// Import the customers of a CSV file, and print what the run did.
#[derive(clap::Parser)]
#[command(name = "customers:import")]
pub struct ImportCustomers {
    /// The path of the CSV file.
    path: String,
}

#[laravel::console::command]
impl ImportCustomers {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let report = run(&feeds::ImportCustomers { path: self.path }).await?;
        console.info(format!(
            "Run {}: {} records, {} written, {} in the quarantine.",
            report.run, report.read, report.written, report.rejected
        ));
        Ok(())
    }
}
