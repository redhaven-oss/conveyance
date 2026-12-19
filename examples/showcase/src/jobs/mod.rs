//! The application's jobs.

use laravel::queue::{Queueable, job};
use laravel::str::Uuid;
use redhaven_conveyance::resume;

use crate::feeds::ImportCustomers;

/// Resumes a run of the customers' import on a worker.
///
/// Conveyance has no job of its own. The application's job holds the feed and the run's ID, and
/// calls `resume`. A job that fails goes back on the queue, and its next attempt resumes the run
/// from its checkpoint. With a tenancy package, the job carries its tenant too, with the
/// package's middleware, such as Tenantry's `in_tenant`.
#[derive(Clone, Queueable)]
pub struct ResumeImport {
    pub feed: ImportCustomers,
    pub run: Uuid,
}

#[job]
impl ResumeImport {
    pub async fn handle(self) -> laravel::Result<()> {
        resume(&self.feed, self.run).await?;
        Ok(())
    }
}
