# Changelog

## 0.6.3

The changes since 0.6.2. Migrations: none.

### Fixed

- The README says that Conveyance needs `laravel-rust` 0.7. It said 0.5.
- Each Rust example of the README compiles. The `impl` of "Syncing only what changed" didn't.
- "Testing" in the README says that the job of a request needs `#[derive(Clone)]`.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.6.2...v0.6.3

## 0.6.2

The changes since 0.6.1. Migrations: none.

### Fixed

- An empty file in an S3 or Laravel Cloud bucket is a file without records, as a local one is. The run failed with `416 Range Not Satisfiable`.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.6.1...v0.6.2

## 0.6.1

The changes since 0.6.0. Migrations: none.

### Added

- `Table::changed_since_last_run(column, overlap)` syncs only the rows that changed since the feed's last done run. The first run reads the whole table. A feed whose `finish` deletes what the run didn't write must not do so in such a run. "Syncing only what changed" in the README has the rules.
- `Source::continues` and `Source::after_run` let a source of your own do the same.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.6.0...v0.6.1

## 0.6.0

The changes since 0.5.7. Migrations: none.

### Breaking

- Needs `laravel-rust` 0.7. Set it in your application's `Cargo.toml` too.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.7...v0.6.0

## 0.5.7

The changes since 0.5.6. Migrations: none.

### Fixed

- `forget_runs` during a `retry_rejected` of the same run leaves no rejected record without a run. It could on PostgreSQL, when the retry's batch began before the call and the age was shorter than the batch took, such as `Duration::ZERO`. An application that did both can look for rows of `conveyance_quarantine` whose `run_id` is in no row of `conveyance_runs`, and delete them.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.6...v0.5.7

## 0.5.6

The changes since 0.5.5. Migrations: none.

### Fixed

- An application with the feature `s3` of `laravel-rust` compiles a command that awaits `run` or `resume`. It failed with "queries overflow the depth limit", and needed a `recursion_limit` of its own.
- `retry_rejected` returns the run's counts of now when another retry of the run wrote its last records at the same time. It could return the counts from before them. The run's row had the right ones.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.5...v0.5.6

## 0.5.5

The changes since 0.5.4. Migrations: none.

### New

- `rejected` lists the rejected records of a run, with their errors, 50 at a time.
- `retry_rejected` tries the rejected records of a done run again, with the feed's code of now. A valid one is written, and leaves the quarantine. Another one stays, with its new errors. The run's counts change with them.

A retry writes its records last, though they are older. When a source can have a key twice, start a new run instead, as the README says.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.4...v0.5.5

## 0.5.4

The changes since 0.5.3. Migrations: none.

### New

- `Feed::REQUIRES` names the columns that the source must have. A run without one stops with `MissingColumns`, before it stages a record.
- `Feed::tolerates` gets the counts of a run once it rejected a record. When it is `false`, the run stops with `TooManyRejected`, before its next batch and its `finish`. The rejected records are in the quarantine.

Neither stops a run by default. A run that one of them stopped is `failed`, and a resume goes on once the source or the feed is mended.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.3...v0.5.4

## 0.5.3

The changes since 0.5.2. Migrations: none.

### New

- `Csv::delimiter` names the byte between two values, such as `b';'` in an export of Excel in much of Europe, or `b'\t'`.
- `Csv::encoding` names the encoding of a file that isn't UTF-8, such as `windows-1252` or `windows-1250`. It is one with a byte for each character. A file with the byte order mark of UTF-8 is still read as UTF-8.
- The error of a CSV value that isn't UTF-8 names `Csv::encoding`. Name the encoding in the feed, then resume the run.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.2...v0.5.3

## 0.5.2

The changes since 0.5.1. Migrations: none.

### New

- `cancel` ends a run for good. A worker that has the run in progress stops after its current step, and a `resume` of it returns `Cancelled`. The rows that the run wrote stay. Cancel runs once each worker has 0.5.2: an earlier one can resume a cancelled run.
- `prune_quarantine` deletes the rejected records of old ended runs. They hold the values of their source, and nothing else deleted them but `forget_tenant`.
- `forget_runs` deletes old ended runs whole, with their staging and their quarantine.
- `prune` deletes the staging of cancelled runs too.

A run ended when it is done, superseded, or cancelled. A failed run that no one resumes keeps its records until you cancel it.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.1...v0.5.2

## 0.5.1

The changes since 0.5.0. Migrations: none.

### Check your feeds

- **A feed whose `finish` deletes the rows that its run didn't write needs `const SUPERSEDES: bool = true;`.** Without it, an older run that a late retry resumes after a newer run is done deletes the rows of the newer run. The README's example had this fault. Leave it out for a feed that imports many files, each in a run of its own. Set it once each worker has 0.5.1.

### New

- `Feed::SUPERSEDES`: the first `resume` of a run takes over from the older runs of the feed in its tenant. An older run writes nothing more, its status is `superseded`, and a `resume` of it returns `Superseded`.
- `prune` deletes the staging of superseded runs too.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.5.0...v0.5.1

## 0.5.0

The changes since 0.4.1. It needs Laravel for Rust 0.5, as 0.4 does. Migrations: none.

### What can break an import

- **REST: the parameter of `page_number` or `page_cursor` in the request's `query` fails the first read.** The error names the parameter. Before, the request for the next page had it twice, and the API chose one. Move it to the request's URL, then resume the run.
- **REST: a page number in the request's URL is the number of the first page.** After `?page=0`, the next page is 1, where it was `page=0&page=2`. A value that isn't a number fails the read.

### New

- The request's URL can give the first page: `?page=0` for an API that counts its pages from 0, or `?cursor=*` for one that needs a first cursor. The next pages replace it.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.4.1...v0.5.0

## 0.4.1

- `Table::filter` reads only the rows that meet a condition of `laravel::db`, such as `Table::on("legacy", "customers").filter(col("status").eq("active"))`. A change of a feed's filter needs a new `Feed::VERSION`, so that no run goes on with another filter.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.4.0...v0.4.1

## 0.4.0

The changes since 0.3.0.

### Before you upgrade

- **Laravel for Rust: 0.5 alone.** Upgrade the application's `laravel-rust` at the same time. An application on 0.4 stays on Conveyance 0.3.
- **Tenantry: use 0.15.0 or later**, the first version on Laravel for Rust 0.5.
- **Migrations:** none.

### What can change in a run

- **A connection that drops can count an attempt twice.** Laravel for Rust 0.5 runs a statement outside a transaction once more after the connection drops. `start` can also fail with a unique violation, and leave a run that read nothing. No batch is written twice.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.3.0...v0.4.0

## 0.3.0

The changes since 0.2.7.

### Before you upgrade

- **Tenantry: use 0.12.1 or later.** Conveyance no longer looks for an older Tenantry, and `Error::OldTenantry` is gone. With an older one, the tenants share each run, with no error. Conveyance is tested with Tenantry 0.14.0. Remove `Error::OldTenantry` from your code if you match on it.
- **Finish the runs in progress of each feed that reads Parquet, or durations from a workbook.** Some of their texts change, as below. A run that goes on after the upgrade can hold both forms.
- **Don't let workers of 0.2.7 and 0.3.0 share a run.** 0.3.0 resumes the runs of 0.2.7. 0.2.7 refuses the new cursor of a file on S3 or Laravel Cloud, and of a source in memory.
- **Migrations:** none, unless a feed declares the new `Feed::VERSION`. Then add this in a migration after the one of `create_tables!`:

  ```rust
  redhaven_conveyance::add_version!();
  ```

### What can break an import

- **Parquet timestamps in UTC end in `Z`.** Read them as `laravel::time::Timestamp`. A `civil::DateTime` field rejects them now, so its records go to the quarantine. A `String` field stores the `Z` too.
- **Parquet times and timestamps of nanoseconds inside a list, a map, or a struct are text**, not numbers.
- **Workbook durations keep their milliseconds:** `PT1.5S`, where it was `PT1S`.
- **REST: a `Link` URL that changes a parameter of the request's `query` fails the read.** The error names the parameter. Move it to the request's URL, then resume the run.
- **A file on a local disk that changes during a resume stops the run** with `Error::SourceChanged`. Before, the resume read on from its copy.
- **`write`, `check_batch`, and `finish` can run more than once in one attempt.** A transaction that the database cancels, as in a deadlock, runs again, up to 9 times in a row. Send nothing outside the database there.

### `StatusRoute` lists runs too

`StatusRoute` now also serves `GET {prefix}/runs`.

- Whoever passes its middleware can list the feed's runs in their tenant. Before, they needed a run's ID. Check that the middleware is strict enough.
- If your application has its own `GET` route at that path, remove one of the two.

### New

**Watch runs**
- `runs` lists a feed's runs, newest first, by state or by the time since their last change. `show_runs` is its controller.
- `Feed::after_batch` runs after each batch commits, such as to push progress to a websocket.
- `conveyance.count` events give metrics through `tracing-opentelemetry`. The README has the setup.
- The showcase has a dashboard of its runs.

**Sources**
- `Table::new` reads a table of the work's default connection, so of the tenant's own database. `Table::changed_at` also reads the rows that change during the run.
- SFTP logins with a certificate, an SSH agent, or a keyboard-interactive password, and host keys from a `known_hosts` file.
- `Rest::total` stops a run when the API's total changes between two pages.
- A signed URL that expires during a run is signed again.
- `Record::number_in` reads a number in a format that you name, such as `1.200,50 €`.

**Runs**
- `Feed::VERSION` refuses to resume a run that another version of the feed started.
- `forget_tenant` deletes a tenant's runs on another connection, before you delete the tenant.
- `resume_job!` takes `unique_id`, `debounce_id`, and `failed`.

**Speed and memory**
- A resume of a workbook or a Parquet file holds no thread between its reads.
- A Parquet resume passes over the pages before its checkpoint without decoding them.
- A REST run holds less of each page in memory.

**All changes:** https://github.com/redhaven-oss/conveyance/compare/v0.2.7...v0.3.0
