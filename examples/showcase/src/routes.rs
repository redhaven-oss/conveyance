//! The application's routes.

use laravel::prelude::*;

use crate::http;

pub fn api(route: &mut Router) {
    route.post("/imports", http::start);
    route.get("/imports/{run}", http::show);
    route.get("/imports/{run}/quarantine", http::quarantine);
}
