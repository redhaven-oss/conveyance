use laravel::Application;
use laravel::foundation::ApplicationBuilder;

use crate::{console, routes};

laravel::db::migrations!(fn migrations = "database/migrations");

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_commands(|commands, _| {
            commands.add::<console::ImportCustomers>();
        })
        .with_routing(|routing, _| {
            routing.api(routes::api).health("/up");
        })
}

pub fn create() -> Application {
    configure().create()
}
