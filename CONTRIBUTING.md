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
3. Run `scripts/mutants-in-diff --last`. A missed mutant is a changed line that no test checks. Add a test that fails for it. If a line runs only on a server, run the script on that server first, with `CONVEYANCE_TEST_DATABASE` set.
4. If your change reaches a read of a disk, run `scripts/s3-emulator` on Linux on x86-64. It tests the S3 example on [AWS Emulator](https://github.com/aws/aws-emulator), which it downloads to `target/`, with no AWS account. The other tests fake S3.

## When a check fails

Read its message. It says what is wrong and how to fix it. Fix the code, not the check.

If you think a check is wrong, change it in a pull request of its own, and say why. A check is a rule of the crate, so its owner reviews the change.

## Pull requests

Branch from `main`, and open the pull request against `main`. A pull request merges when:

- The owner in [`.github/CODEOWNERS`](.github/CODEOWNERS) approves it. The owner's own pull request needs no approval.
- The `rules` job of CI warns on each file that holds rules. `.github/CODEOWNERS` names those files by their path.
- Each CI job passes: `tests`, `s3`, `semver`, `rules`, and `mutants (0)` to `mutants (3)`. CI runs the tests on SQLite, PostgreSQL, MySQL, and MariaDB.
- Each review conversation is resolved.

A push after an approval cancels the approval.

Two rulesets of GitHub enforce these. `Checks` asks for the jobs `passed`, which needs each other job, and `age`. Nobody can bypass it. `Owner` asks for the approval. A pull request that changes only versions of other people's packages, or of Rust, needs no approval when each new version is at least 3 days old. A breaking version of a crate needs one when our public API has its types. The daily run's move to a new `laravel-rust` needs none either, and its merge publishes the new versions of our crates. Both can also hold a repair of our code that Claude made, and need no approval when no test is gone or silenced, and no file that `.github/CODEOWNERS` lists by its path changes. `age` checks this.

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

## The examples

`examples` has an application for each kind of source. They are a workspace outside Conveyance's, with a lock file of their own. `scripts/check` runs their clippy and their tests. `examples/README.md` lists them. The README of `examples/showcase` maps the features of a run to the file that shows each.

## The maintenance

[redhaven-maintenance](https://github.com/redhaven-oss/redhaven-maintenance) looks after this repository. Its daily run opens the pull requests that move the crate to a new `laravel-rust`, and tests it with the framework's next release. Renovate opens the ones for other crates, for Actions, and for Rust. When one breaks our code, the daily run lets Claude repair it there.

`.github/shared.sha256` names the files that are the same in each Red Haven repository. `scripts/check` fails when one of them changes here. Change it in `shared/` of redhaven-maintenance, which then opens a pull request here.

`rust-toolchain.toml` names the version of Rust that CI uses, and `rustup` installs it on the first run of `cargo`.

## Agents

Claude Code reads [`CLAUDE.md`](CLAUDE.md), which loads `AGENTS.md`. A hook in `.claude/settings.json` runs `scripts/check` before the agent stops. Other agents read `AGENTS.md`.

An agent works with your account. So its pull requests are yours, and you answer for them in review.

## Releases

A pull request releases when it raises the version in `Cargo.toml` and merges. On that push to `main`, `.github/workflows/release.yml` checks the crate, publishes it to crates.io, and tags the commit, such as `v0.2.0`.
