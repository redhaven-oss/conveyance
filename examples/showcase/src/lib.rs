//! An application that imports the customers of a CRM's CSV export with Conveyance. A request
//! starts a run, and a queued job of the application resumes it. Each run keeps its audit trail,
//! and the records that its input rejects go to the quarantine.

mod app;
pub mod console;
pub mod feeds;
pub mod http;
pub mod jobs;
pub mod routes;
pub mod testing;

pub use app::{configure, create};
