# redhaven-conveyance

Run `scripts/check` before you finish a change. It runs what CI runs on SQLite. CI also runs the tests on PostgreSQL, MySQL, and MariaDB. To run them on one of those, set `CONVEYANCE_TEST_DATABASE` to its URL, as `.github/workflows/tests.yml` does.

`docs/design.md` says what the crate does and why. `ROADMAP.md` says what it doesn't do yet.

## Rules are checks

Each rule of this crate is a check, and each failure names its fix:

- `Cargo.toml`: the lints for each target. `clippy.toml`: what a test may do that the library may not. A banned function or type goes there, with its fix as the `reason`. Each spawn that loses the tenant is banned there, and so is `redhaven_tenant::enter`.
- The top of `src/lib.rs`: the lints for the library alone.
- `crates/`: code that needs nothing of the framework, so the compiler keeps the framework out. One module of `src/` is the way in to each crate. `crates/csv` is the CSV parser, `crates/xlsx` is the XLSX reader, `crates/parquet` is the Parquet reader, `crates/sftp` is the SSH client, `crates/rest` is the JSON reader of a page of an API, and `src/source.rs` is the way in to each.
- `tests/architecture.rs`: which module uses which, in `LAYERS`, and which modules use each framework surface and each crate of `crates/`, in `SURFACES`. `src/` never enters a scope. The library crates have no `//` comments, and no doc lines on items that aren't `pub`. The manifest of `redhaven-conveyance` never names Tenantry, and each member of the workspace outside `crates/` has `publish = false`. `with-tenantry/` is such a member: it holds the tests of Conveyance with Tenantry, and `with-tenantry/tests/deployments.rs` fails when the name of one deployment starts another, since a deployment drops its tenants' databases by prefix. `with-old-tenantry/` holds the tests with Tenantry 0.12.0, outside the workspace, with its own lock file. Each package that the workspace excludes has `publish = false`, and `scripts/check` runs its tests. Each crate of `crates/` says in its README, its description, and its docs that it is internal.
- `tests/run_model.rs`: a Stateright model of a run, with one to three workers, and a crash or an error at any step. Its `AWAITS` lists the `.await`s of each function of `src/run.rs` that it models, and `tests/architecture.rs` fails when `src/` differs. Then change the model's steps first, and `AWAITS` after them.
- `tests/oracle/`: random imports in five scopes, from a CSV text or a table, with outages, on the test database. After each import, it checks that no record was lost or written twice, that each rejected record is in the quarantine, and that no row crossed tenants. `.github/workflows/oracle.yml` runs it each night with a new seed.
- `scripts/semver`: CI compares the public API of each crate with its version on crates.io. A break needs a new minor version in `Cargo.toml`. A version in `Cargo.toml` that crates.io lacks publishes the crates when it reaches main, from `.github/workflows/release.yml` and `scripts/publish`, which leaves out each crate whose version crates.io has. The workflow then tags the commit, such as `v0.2.0`. No one tags by hand.
- `scripts/mutants-in-diff`: CI runs it on each pull request, on each database. A missed mutant is a changed line that no test checks. cargo-mutants makes no mutant in a function named `new` or in an `impl Default`, so `tests/architecture.rs` fails when one holds logic. Run `scripts/mutants-in-diff --last` to see them on SQLite before you push.

When a review corrects the same mistake twice, add a check instead of a line in this file. Take the first that fits: a type that makes the mistake impossible, a `clippy.toml` entry, a lint, a rule in `tests/architecture.rs`, a behaviour test. Write its message for the next agent, and name the fix in it.

## Tenants

Conveyance holds tenant data, and reads the tenant through `redhaven-tenant = "1"`. Only `with-tenantry/` and `with-old-tenantry/` depend on `redhaven-tenantry`. `start` and `resume` read `redhaven_tenant::current()` before any SQL. Each table of Conveyance is a `tenant_table!`, with the column `tenant_id`. A test that needs a tenancy package uses `tenancy!` in a test binary of its own, as `tests/tenants.rs` does.

## Docs

Write doc comments in short sentences, one fact each, in the crate's own words: feed, source, record, input, run, staging, quarantine, checkpoint. One thing has one name everywhere.
