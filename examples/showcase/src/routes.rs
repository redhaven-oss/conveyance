//! The application's routes.

use laravel::prelude::*;

use crate::http;

/// The page of the runs, in no group: it has no session and no cookie.
pub fn pages(route: &mut Router) {
    route.get("/imports", http::dashboard);
}

pub fn api(route: &mut Router) {
    route.post("/imports", http::start);
    route.get("/imports/{run}/quarantine", http::quarantine);
}
