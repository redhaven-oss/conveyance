# Contributing

Each rule of this crate is a check, and each failure names its fix. [`AGENTS.md`](AGENTS.md) lists the checks. It is for people as much as for agents, so read it first.

## Set up

- Rust 1.99 or later. `rust-version` in `Cargo.toml` names it.
- `cargo install cargo-nextest cargo-mutants cargo-semver-checks`. `scripts/mutants-in-diff` needs the first two, and `scripts/semver` needs the third.
- Docker, to run the tests on a database server.

## Before you push

1. Run `scripts/check`. It runs what CI runs on SQLite.
2. If your change reaches a database, run the tests on each server too. Start them as CI does:

   ```sh
   docker run -d --rm --name conveyance-pg -e POSTGRES_PASSWORD=secret -e POSTGRES_DB=conveyance -p 5432:5432 postgres:17
   docker run -d --rm --name conveyance-mysql -e MYSQL_ROOT_PASSWORD=secret -e MYSQL_DATABASE=conveyance -p 3306:3306 mysql:8.4
   docker run -d --rm --name conveyance-mariadb -e MARIADB_ROOT_PASSWORD=secret -e MARIADB_DATABASE=conveyance -p 3307:3306 mariadb:11.7
   ```

   Then `CONVEYANCE_TEST_DATABASE` names the server for `cargo test`:

   ```sh
   CONVEYANCE_TEST_DATABASE=postgres://postgres:secret@127.0.0.1:5432/conveyance cargo test
   CONVEYANCE_TEST_DATABASE=mysql://root:secret@127.0.0.1:3306/conveyance cargo test
   CONVEYANCE_TEST_DATABASE=mariadb://root:secret@127.0.0.1:3307/conveyance cargo test
   ```

   The account must be able to create databases: each test borrows a copy of `conveyance`, and each test of `tests/production.rs` and of `with-tenantry/` makes databases of its own. Without `CONVEYANCE_TEST_DATABASE`, the tests run on SQLite, in memory, and those tests run on SQLite files.

   MariaDB runs as production has it, with `innodb_snapshot_isolation` on, its default from 11.6.2. CI also runs `cargo test --test production --test tenants` and `cargo test -p redhaven-conveyance-with-tenantry` after `SET GLOBAL innodb_snapshot_isolation = OFF`, because writers wait for each other without it.

   `with-tenantry/` holds the tests of Conveyance with Tenantry, its tenancy package. Tenantry's own tests need snapshot isolation off, for the framework's `refresh_database`. These tests need no `refresh_database`: each one runs an application in the `production` environment, on databases of its own. So they run with the setting on, and off.

   `with-old-tenantry/` holds the tests with Tenantry 0.12.0. It is a package outside the workspace, so `cargo test` there needs `--manifest-path with-old-tenantry/Cargo.toml`, with the same `CONVEYANCE_TEST_DATABASE`.
3. Run `scripts/mutants-in-diff --last`. A missed mutant is a changed line that no test checks. Add a test that fails for it. If a line runs only on a server, run the script on that server first, with `CONVEYANCE_TEST_DATABASE` set.

## When a check fails

Read its message. It says what is wrong and how to fix it. Fix the code, not the check.

If you think a check is wrong, change it in a pull request of its own, and say why. A check is a rule of the crate, so its owner reviews the change.

## Pull requests

Branch from `main`, and open the pull request against `main`. A pull request merges when:

- The owner in [`.github/CODEOWNERS`](.github/CODEOWNERS) approves it. The owner's own pull request needs no approval.
- The `rules` job of CI warns on each file that holds rules. `.github/CODEOWNERS` names those files by their path.
- Each CI job passes: `tests`, `semver`, `rules`, and `mutants (0)` to `mutants (3)`. CI runs the tests on SQLite, PostgreSQL, MySQL, and MariaDB.
- Each review conversation is resolved.

A push after an approval cancels the approval.

GitHub enforces none of these while the repository is private on the free plan, which has no rulesets and no code owners. People keep them.

A break of the public API needs a new minor version in `Cargo.toml`. The `semver` job fails until it has one.

## The model of a run

`tests/run_model.rs` is a Stateright model of a run: one to three workers resume one run, and each can crash or fail at any step. It checks each order of the steps. `cargo test --test run_model` runs it in a few seconds.

Its `AWAITS` lists the `.await`s of each function of `src/run.rs` that it models, in their order. `tests/architecture.rs` fails when `src/` differs, and names the function. Change the model's steps first, so that the model checks the new code, and `AWAITS` after them.

## The oracle

`tests/oracle/` runs random imports in five scopes: four tenants and central. Each import has random records, valid and not, a random batch size, and a random outage of the database at some statement. Then it resumes until the run is done. After each import, it checks that no record was lost or written twice, that each rejected record is in the quarantine with its number, and that no row crossed into another scope. `cargo test` runs it with a fixed seed, so each run is the same. To run it with another seed and more steps:

```sh
CONVEYANCE_ORACLE_SEED=7 CONVEYANCE_ORACLE_STEPS=1000 cargo test --test oracle
```

A failure prints the seed, the step, and the smallest case that still fails. `.github/workflows/oracle.yml` runs it each night on each database, with the run's ID as the seed. A failure there prints the seed: run it again with that seed.

## The showcase

`examples/showcase` is an application that imports customers with Conveyance. It is a package outside the workspace, with its own lock file. `scripts/check` runs its clippy and its tests. Its README maps each feature of the crate to the file that shows it.

## The canary

`.github/workflows/canary.yml` runs `scripts/canary` each Monday. It runs the tests on SQLite with the `0.x` branch of the framework, which becomes its next release. A failure is a break that the next framework release brings. It stops no pull request. Run `scripts/canary` to see the break.

## Agents

Claude Code reads [`CLAUDE.md`](CLAUDE.md), which loads `AGENTS.md`. A hook in `.claude/settings.json` runs `scripts/check` before the agent stops. Other agents read `AGENTS.md`.

An agent works with your account. So its pull requests are yours, and you answer for them in review.

## Releases

A pull request releases when it raises the version in `Cargo.toml` and merges. On that push to `main`, `.github/workflows/release.yml` checks the crates, publishes each to crates.io, and tags the commit, such as `v0.2.0`.
