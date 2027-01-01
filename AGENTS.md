# redhaven-conveyance

Run `scripts/check` before you finish a change. It runs what CI runs on SQLite. CI also runs the tests on PostgreSQL, MySQL, and MariaDB. To run them on one of those, set `CONVEYANCE_TEST_DATABASE` to its URL, as `.github/workflows/tests.yml` does.

`docs/design.md` says what the crate does and why. `ROADMAP.md` says what it doesn't do yet.

## Rules are checks

Each rule of this crate is a check, and each failure names its fix:

- `Cargo.toml`: the lints for each target. `clippy.toml`: what a test may do that the library may not. A banned function or type goes there, with its fix as the `reason`. Each spawn that loses the tenant is banned there, and so is `redhaven_tenant_contract::enter`.
- The top of `src/lib.rs`: the lints for the library alone.
- The parsers: code that needs nothing of the framework. `src/csv.rs` is the CSV parser, `src/xlsx.rs` is the XLSX reader, `src/parquet.rs` is the Parquet reader, `src/sftp.rs` is the SSH client, `src/rest.rs` is the JSON reader of a page of an API, and `src/source.rs` is the way in to each. `tests/architecture.rs` keeps the rest of the crate and the framework out of them. Conveyance is one crate, `redhaven-conveyance`.
- `tests/architecture.rs`: which module uses which, in `LAYERS`, and which modules use each framework surface and each parser, in `SURFACES`. `src/` never enters a scope. The library has no `//` comments, and no doc lines on items that aren't `pub`. The manifest of `redhaven-conveyance` never names Tenantry, and each member of the workspace has `publish = false`. `with-tenantry/` is such a member: it holds the tests of Conveyance with Tenantry, and `with-tenantry/tests/deployments.rs` fails when the name of one deployment starts another, since a deployment drops its tenants' databases by prefix. Each package that the workspace excludes has `publish = false`, and `scripts/check` runs its tests. The rules that the Red Haven repositories share are in `tests/architecture/`, and a test here calls each one.
- `readme/`: the Rust examples of `README.md`, compiled and run. It is never published. `readme/tests/examples.rs` fails when a Rust example of a README isn't code of `readme/` too, token for token. Change both together. An example that doesn't compile or fails a lint there is wrong, so correct it in the README. Give it real code around it, and never an `allow`. An example that needs Tenantry goes in `readme/tests/tenants.rs`.
- `tests/run_model.rs`: a Stateright model of a run, with one to three workers, and a crash or an error at any step. Its `AWAITS` lists the `.await`s of each function of `src/run.rs` that it models, and `tests/architecture.rs` fails when `src/` differs. Then change the model's steps first, and `AWAITS` after them.
- `tests/oracle/`: random imports in five scopes, from a CSV text or a table, with outages, on the test database. After each import, it checks that no record was lost or written twice, that each rejected record is in the quarantine, and that no row crossed tenants. `.github/workflows/oracle.yml` runs it each night with a new seed.
- `scripts/s3-emulator`: CI tests the S3 example on AWS Emulator with it, at one version, which it names with its checksum. The other tests fake S3, so they show only what the fake answers.
- `.github/shared.sha256`: the files that the Red Haven repositories share. Never change one here. Change it in `shared/` of redhaven-oss/redhaven-maintenance. `scripts/shared-files` fails when one changed.
- `scripts/semver`: CI compares the public API of the crate with its version on crates.io. A break needs a new minor version in `Cargo.toml`. A version in `Cargo.toml` that crates.io lacks publishes the crate when it reaches main, from `.github/workflows/release.yml` and `scripts/publish`, which publishes nothing when crates.io has the version. The workflow then tags the commit, such as `v0.2.0`. No one tags by hand.
- `scripts/mutants-in-diff`: CI runs it on each pull request, on each database. A missed mutant is a changed line that no test checks. cargo-mutants makes no mutant in a function named `new` or in an `impl Default`, so `tests/architecture.rs` fails when one holds logic. Run `scripts/mutants-in-diff --last` to see them on SQLite before you push.

When a review corrects the same mistake twice, add a check instead of a line in this file. Take the first that fits: a type that makes the mistake impossible, a `clippy.toml` entry, a lint, a rule in `tests/architecture.rs`, a behaviour test. Write its message for the next agent, and name the fix in it.

## Tenants

Conveyance holds tenant data, and reads the tenant through `redhaven-tenant-contract = "1"`. Only `with-tenantry/` depends on `redhaven-tenantry`. `start` and `resume` read `redhaven_tenant_contract::current()` before any SQL. Each table of Conveyance is a `tenant_table!`, with the column `tenant_id`. A test that needs a tenancy package uses `tenancy!` in a test binary of its own, as `tests/tenants.rs` does.

## Docs

Write doc comments in short sentences, one fact each, in the crate's own words: feed, source, record, input, run, staging, quarantine, checkpoint. One thing has one name everywhere.

## Pull requests and releases

The maintainer gives an agent that works at their request this standing permission, for its own pull requests:

- Commit, push, and open the pull request without asking, when the work is ready and you know of no unresolved blocker.
- Merge it without asking, when each check passes, it has no conflict, and each review comment has an answer. Then go on with the next part of the task.
- Release without asking, on the same terms, also when the merge itself publishes.

Ask the maintainer first about new spending, a deletion of data, the disclosure of a security problem, or the direction of the product. A pull request of another person is theirs to decide. The pull requests of the maintenance bot and of Renovate are the maintainer's alone: never approve or merge one. What they say in a task wins over this section.
