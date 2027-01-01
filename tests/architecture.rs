//! Rules for the shape of `src/`, read from its syntax. Each failure says how to fix it.

use std::fs;

#[path = "architecture/model.rs"]
mod model;
#[path = "architecture/shape.rs"]
mod shape;

use model::Model;
use shape::{Library, Surface};

/// The modules of `src/`, from the bottom layer up. A module uses only the modules below it.
const LAYERS: [&str; 14] = [
    "csv", "xlsx", "parquet", "sftp", "rest", "record", "error", "source", "input", "feed",
    "tenant", "run", "job", "route",
];

/// The parsers and the SSH client: the modules that know nothing of runs, tenants, or the
/// framework. `src/source.rs` is the way in to each.
const PARSERS: [&str; 5] = ["csv", "xlsx", "parquet", "sftp", "rest"];

/// The framework's surfaces and the parsers, with the only modules that use each one,
/// and what the others do instead. A path is on the longest surface that it starts with.
const SURFACES: [Surface; 18] = [
    (
        "crate::csv",
        &["source"],
        "`src/source.rs` is the one way in to `src/csv.rs`, the CSV parser. Add what you need to its \
         `Csv`, and give the other modules its `Records`.",
    ),
    (
        "crate::parquet",
        &["source"],
        "`src/source.rs` is the one way in to `src/parquet.rs`, the Parquet reader. Add what you need to its \
         `Parquet`, and give the other modules its `Records`.",
    ),
    (
        "crate::rest",
        &["source"],
        "`src/source.rs` is the one way in to `src/rest.rs`, the JSON reader of a page. Add what you need to its \
         `Rest`, and give the other modules its `Records`.",
    ),
    (
        "crate::sftp",
        &["source"],
        "`src/source.rs` is the one way in to `src/sftp.rs`, the SSH client. Add what you need to its \
         `Sftp`, and give the other modules its `Records`.",
    ),
    (
        "crate::xlsx",
        &["source"],
        "`src/source.rs` is the one way in to `src/xlsx.rs`, the XLSX reader. Add what you need to its \
         `Xlsx`, and give the other modules its `Records`.",
    ),
    (
        "laravel::db",
        &["run", "source"],
        "Only `src/run.rs` reaches Conveyance's tables, and only `src/source.rs` reads the table \
         of a `Table` source. Add what you need to them, and give the other modules plain values, \
         such as a `Record` or a `Batch`. A feed's own write is the application's code.",
    ),
    (
        "laravel::http::client",
        &["source"],
        "Only `src/source.rs` sends HTTP requests: for the pages of a `Rest` source, and for the \
         ranges of a file on a disk. Add what you need to `Rest` or `Ranged`, and give the other \
         modules its `Records`.",
    ),
    (
        "laravel::validation",
        &["input"],
        "Only `src/input.rs` runs the rules of an input. Add what you need to `input::check`, and \
         give the other modules its `Checked`.",
    ),
    (
        "laravel::task",
        &["source"],
        "Only `src/source.rs` starts a task: the blocking read of a file, which reads no tenant. \
         Any other task starts outside the tenant, so a run does its work in the caller's task. \
         Read the tenant with `Tenant::of` first, and pass the `Tenant` or plain values in.",
    ),
    (
        "laravel::queue",
        &["job"],
        "Only `src/job.rs` names the queue: `resume_job!` writes the application's job, which \
         calls `resume`. A run itself never queues work, since a queued job starts outside the \
         tenant. The application's job carries the tenant with the tenancy package's middleware.",
    ),
    (
        "redhaven_tenant_contract",
        &["tenant"],
        "Only `src/tenant.rs` reads `redhaven-tenant-contract`: where the work is, and whether the program \
         has a tenancy package. Add what you need to it, and give the other modules its `Tenant`.",
    ),
    (
        "laravel::storage",
        &["source"],
        "Only `src/source.rs` reaches the application's storage: it signs a URL of the file of a \
         source on a disk, or reads it in place, or copies it. Add what you need to its `Stored`, and give the other \
         modules its `Records`.",
    ),
    (
        "laravel::config",
        &[],
        "No module of src/ reads the application's config. Conveyance has no config of its own. \
         Give the modules what they need as plain values.",
    ),
    (
        "laravel::context",
        &[],
        "No module of src/ reads the framework's context. Call helpers of the framework, which \
         find the context themselves.",
    ),
    (
        "laravel::routing",
        &["route"],
        "Only `src/route.rs` registers a route: the routes of a feed's runs, which the \
         application turns on. A run never answers a request. Add what you need to `StatusRoute`, \
         `show_status`, or `show_runs`.",
    ),
    (
        "laravel::http",
        &["route"],
        "Only `src/route.rs` answers a request, with the JSON of a feed's runs. Add what you need \
         to `show_status` or `show_runs`, and give the other modules plain values.",
    ),
    (
        "laravel::foundation",
        &["route"],
        "Only `src/route.rs` plugs into the application, with `StatusRoute`, a provider that the \
         application adds. Conveyance has no provider of its own that the application must add.",
    ),
    (
        "laravel_database",
        &[],
        "`laravel_database` is the framework's own crate, outside its public API, so a release can \
         change it. No module of src/ uses it. Build what you need from the public API of \
         `laravel`.",
    ),
];

/// The library of the crate.
fn library() -> Library {
    Library {
        folder: "src".to_owned(),
        layers: &LAYERS,
        surfaces: SURFACES.to_vec(),
    }
}

#[test]
fn each_module_uses_only_the_modules_below_it() {
    let broken = shape::layers(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn only_its_owners_use_each_framework_surface() {
    let broken = shape::surfaces(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn src_uses_no_item_that_the_framework_hides() {
    let broken = shape::hidden(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn the_library_has_no_comments() {
    let broken = shape::comments(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn private_items_have_no_docs() {
    let broken = shape::private_docs(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn a_function_that_cargo_mutants_skips_holds_no_logic() {
    let broken = shape::unmutated(&[library()]);
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn src_never_enters_a_scope() {
    let mut found = Vec::new();
    for (module, paths) in &library().source().modules {
        for (path, line) in paths {
            let enters = path.windows(2).any(|pair| {
                pair[0] == "redhaven_tenant_contract" && (pair[1] == "enter" || pair[1] == "*")
            });
            if enters {
                found.push(format!(
                    "src/{module}.rs:{line} names `{}`",
                    path.join("::")
                ));
            }
        }
    }
    found.dedup();

    assert!(
        found.is_empty(),
        "\n{}\nOnly a tenancy package enters a scope of `redhaven-tenant-contract`, and a glob `use` of it \
         brings `enter` in. Conveyance reads the scope that the caller is in, with \
         `Tenant::of` in src/tenant.rs. Work that must go on later is a queued job of the \
         application, which the tenancy package's middleware runs in the tenant, such as \
         Tenantry's `in_tenant`.\n",
        found.join("\n"),
    );
}

#[test]
fn the_run_model_names_functions_that_src_has() {
    let broken = Model::read("tests/run_model.rs", &library()).names();
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn the_run_model_has_the_awaits_of_src() {
    let broken = Model::read("tests/run_model.rs", &library()).awaits();
    assert!(broken.is_empty(), "\n{broken}\n");
}

#[test]
fn each_async_call_of_the_run_model_is_in_it_or_outside_it() {
    let broken = Model::read("tests/run_model.rs", &library()).calls();
    assert!(broken.is_empty(), "\n{broken}\n");
}

/// The text of a `Cargo.toml` of the workspace, by its folder: `.` for the root.
fn manifest(folder: &str) -> String {
    let path = format!("{}/{folder}/Cargo.toml", env!("CARGO_MANIFEST_DIR"));
    fs::read_to_string(&path).unwrap_or_else(|_| panic!("{path} is readable"))
}

#[test]
fn the_published_crate_never_depends_on_tenantry() {
    let mut table = String::new();
    let mut broken = Vec::new();
    for (index, line) in manifest(".").lines().enumerate() {
        let line = line.trim();
        if line.starts_with('[') {
            line.clone_into(&mut table);
        }
        let names_tenantry =
            line.contains("redhaven-tenantry") || line.contains("redhaven_tenantry");
        if names_tenantry && !line.starts_with('#') && !table.starts_with("[patch.") {
            broken.push(format!("Cargo.toml:{} in `{table}`", index + 1));
        }
    }

    assert!(
        broken.is_empty(),
        "\nThe manifest of `redhaven-conveyance` names Tenantry:\n{}\nConveyance depends on \
         `redhaven-tenant-contract` alone, in each section, `[dev-dependencies]` too, so an application \
         chooses its tenancy package. Put a test that needs Tenantry in `with-tenantry/`, which \
         is never published, and remove the line.\n",
        broken.join("\n"),
    );
}

#[test]
fn the_parsers_keep_the_framework_out() {
    let mut broken = Vec::new();
    for (module, paths) in library()
        .source()
        .modules
        .iter()
        .filter(|(module, _)| PARSERS.contains(&module.as_str()))
    {
        for (path, line) in paths {
            let [first, _, ..] = path.as_slice() else {
                continue;
            };
            if first == "crate"
                || first.starts_with("laravel")
                || first == "redhaven_tenant_contract"
            {
                broken.push(format!("src/{module}.rs:{line} uses `{}`", path.join("::")));
            }
        }
    }
    broken.dedup();

    assert!(
        broken.is_empty(),
        "\n{}\nThe parsers and the SSH client know nothing of runs, tenants, or the framework. \
         `src/source.rs` passes each what it needs, as plain values, and turns what it returns \
         into `Records`. Move the code that needs the rest of the crate to src/source.rs.\n",
        broken.join("\n"),
    );
}

/// The README's Rust examples compile with the versions of `readme/Cargo.toml`.
#[test]
fn the_readme_names_the_versions_that_its_examples_compile_with() {
    let readme = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/README.md"))
        .expect("README.md is readable");
    let compiled = manifest("readme");
    let named: Vec<_> = readme
        .split("```toml\n")
        .skip(1)
        .filter_map(|block| block.split("```").next())
        .flat_map(str::lines)
        .filter(|line| line.contains(" = ") && !line.starts_with("redhaven-conveyance = "))
        .collect();
    let broken: Vec<_> = named
        .iter()
        .filter(|line| !compiled.lines().any(|other| other == **line))
        .collect();

    assert!(!named.is_empty(), "README.md names no dependency");
    assert!(
        broken.is_empty(),
        "\nREADME.md tells an application to add these dependencies, but `readme/Cargo.toml` has \
         other ones, so the README's examples aren't compiled with them:\n{broken:#?}\nWrite the \
         same line in both.\n",
    );
}

#[test]
fn each_member_of_the_workspace_is_never_published() {
    let root = manifest(".");
    let members = root
        .lines()
        .find_map(|line| line.strip_prefix("members = "))
        .expect("Cargo.toml lists the members of the workspace");
    let mut broken = Vec::new();
    for member in members
        .trim_matches(['[', ']'])
        .split(',')
        .map(|member| member.trim().trim_matches('"'))
    {
        if !manifest(member)
            .lines()
            .any(|line| line.trim() == "publish = false")
        {
            broken.push(format!("{member}/Cargo.toml"));
        }
    }

    assert!(
        broken.is_empty(),
        "\n{} can be published. A member of the workspace holds tests or tools, and \
         `cargo publish --workspace` would publish it beside `redhaven-conveyance`. Give its \
         `[package]` the line `publish = false`. Code of the library goes in a module of src/.\n",
        broken.join(", "),
    );
}

#[test]
fn each_package_outside_the_workspace_is_never_published_and_scripts_check_tests_it() {
    let root = manifest(".");
    let workspace = root
        .split("\n[")
        .find_map(|table| table.strip_prefix("workspace]"))
        .expect("Cargo.toml has a `[workspace]` table");
    let excluded = workspace
        .lines()
        .find_map(|line| line.strip_prefix("exclude = "))
        .unwrap_or_default();
    let check = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/check"))
        .expect("scripts/check is readable");
    let mut broken = Vec::new();
    for package in excluded
        .trim_matches(['[', ']'])
        .split(',')
        .map(|package| package.trim().trim_matches('"'))
        .filter(|package| !package.is_empty())
    {
        if !manifest(package)
            .lines()
            .any(|line| line.trim() == "publish = false")
        {
            broken.push(format!(
                "{package}/Cargo.toml can be published. It holds tests, so give its `[package]` the \
                 line `publish = false`."
            ));
        }
        if !check.contains(&format!("--manifest-path {package}/Cargo.toml")) {
            broken.push(format!(
                "scripts/check doesn't run the tests of {package}. `cargo test` of the workspace \
                 doesn't build a package that the workspace excludes. Run its fmt, clippy, and \
                 tests in scripts/check with `--manifest-path {package}/Cargo.toml`, as for \
                 examples, and in each database step of .github/workflows/tests.yml."
            ));
        }
    }

    assert!(
        broken.is_empty(),
        "\nA package that `exclude` of `[workspace]` in Cargo.toml names:\n{}\n",
        broken.join("\n"),
    );
}
