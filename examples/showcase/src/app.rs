use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use redhaven_conveyance::StatusRoute;

use crate::feeds::ImportCustomers;
use crate::{console, http, routes};

laravel::db::migrations!(fn migrations = "database/migrations");

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(migrations())
        .with_providers(|providers| {
            providers.add(StatusRoute::<ImportCustomers>::at(
                "/imports",
                http::ensure_imports_token,
            ));
        })
        .with_commands(|commands, _| {
            commands.add::<console::ImportCustomers>();
        })
        .with_routing(|routing, _| {
            routing.routes(routes::pages).api(routes::api).health("/up");
        })
}

pub fn create() -> Application {
    configure().create()
}
