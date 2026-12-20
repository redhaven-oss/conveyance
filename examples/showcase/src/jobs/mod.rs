//! The application's jobs.

use crate::feeds::ImportCustomers;

redhaven_conveyance::resume_job! {
    /// Resumes a run of the customers' import on a worker.
    ///
    /// `resume_job!` writes the job: it holds the feed and the run's ID, and its `handle` calls
    /// `resume`. A job that fails goes back on the queue, and its next attempt resumes the run
    /// from its checkpoint. With a tenancy package, the job carries its tenant too, in a field of
    /// its own, and its `middleware` is the package's, such as Tenantry's `in_tenant`.
    #[derive(Clone)]
    pub struct ResumeImport(ImportCustomers);
}
