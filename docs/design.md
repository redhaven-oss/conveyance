# Design

This file records the design of Conveyance 0.5: what it does, its types, how it reads the tenant, and why a feed is a struct with a trait, not a builder. `ROADMAP.md` lists what it doesn't do yet.

## Scope

Conveyance moves records from a source into the models of a Laravel for Rust application. One sync is a feed. One pass of a feed over its source is a run.

Conveyance 0.5 does:

- Read a CSV, a sheet of an XLSX workbook, or a Parquet file, from a file, from a disk of `laravel::storage`, such as S3, from an SFTP server, or from memory.
- Read the pages of a REST API, by a `Link` header, a page number, or a cursor.
- Read a table of a named connection or of the work's own, in the order of its key, and then the rows that changed meanwhile.
- Change each record before the run stages it, with `Source::map`.
- Validate each record with a `#[laravel::input]` struct, the same rules that a request's input has, and each batch with the feed's `check_batch`, such as a lookup of related models.
- Hand each batch of valid inputs to the feed's `write`, which writes the application's models.
- Put each rejected record in the quarantine, with its errors.
- Keep each run in the database: its status, its counts, its checkpoint, and its last error.
- Resume a run after any stop, from its last committed batch. Each record is applied once.
- Tell the feed of each committed batch, with its `after_batch`, such as to push the run's progress.
- End a run with the feed's `finish`, which can delete the rows that no batch of the run wrote.
- Let a newer run of a feed take over from the older ones, with `Feed::SUPERSEDES`.
- Stop a run of a bad source, with `Feed::REQUIRES` and `Feed::tolerates`.
- List the rejected records of a run with `rejected`, and try them again with `retry_rejected`.
- Cancel a run, with `cancel`.
- Delete what old ended runs keep: the staging with `prune`, the quarantine with `prune_quarantine`, and the whole run with `forget_runs`.
- Delete a tenant's runs on a connection that its tenancy package doesn't know, with `forget_tenant`.
- Keep each tenant's runs apart, through `redhaven-tenant-contract`.

Conveyance 0.5 doesn't:

- Queue a run of its own. `resume_job!` writes the application's job for one feed, in the application's crate, as the showcase's `ResumeImport` shows. Its `handle` calls `resume`. The framework's public API has no job that a package can give with a generic feed, so there is no `Resume<F>`: the README's framework limits name the items. The job's middleware is the application's, so Conveyance never names a tenancy package.
- Schedule a run or a prune. The application's scheduler starts each.
- Transform across records, such as a join or a sum. A feed's `check_batch` and `write` get a batch, and can do what they like with it.
- Decide which rows a sync deletes. The feed's `finish` names them.

## The words

- A **feed** is a declared sync: a struct that implements `Feed`.
- A **source** gives a feed's records, a page at a time, with a cursor.
- A **record** is one row of a source: its fields by name, as text.
- An **input** is the `#[laravel::input]` struct that a record fills. Its rules validate the record.
- A **run** is one pass of a feed over its source, with an ID.
- **Staging** holds the records that a run read and hasn't applied yet.
- The **quarantine** holds the records that their input or the feed's batch check rejected, with the errors.
- A **checkpoint** is the run's place: the source's cursor, and how many records it read and applied.
- The **audit trail** is the run's row in `conveyance_runs`, its staged records, and its quarantine.

## The types

| Item | What it is |
| --- | --- |
| `trait Feed` | `NAME`, `CENTRAL`, `type Source`, `type Input`, `source()`, `input(&Record) -> Value`, `check_batch(Vec<Input>, &Batch) -> Vec<Result<Input, InvalidInput>>`, `write(Vec<Input>, &Batch)`, `after_batch(&Batch, &BatchCounts)`, `finish(&Run)`, `batch_size()`. |
| `trait Source` | `read(cursor, limit) -> Records`. A source is stateless: the cursor is the whole state, and the run stores it. |
| `Source::map`, `struct Mapped` | A source whose records another source gives, each changed by a function before the run stages it. Its cursor is the other source's. A feed names it as `Mapped<Csv>`, whatever the function. |
| `struct Records` | A page: the records, the next cursor, and whether the source ended. |
| `struct Csv` | The CSV source: `Csv::file(path)` and `Csv::text(text)`. Its cursor is `next/length`, so a file that changed length fails with `SourceChanged`. The cursor of a text adds a hash of it, after `@#`. |
| `struct Xlsx` | The XLSX source: `Xlsx::file(path)` and `Xlsx::bytes(bytes)`, with `.sheet(name)`. Its cursor is `row/length`, so a file that changed length fails with `SourceChanged`. A resume parses the sheet once: the source keeps the reader of the sheet between reads, and a read from the row where it stopped goes on from there. A read from another row starts a new reader. |
| `Csv::delimiter`, `Csv::encoding` | The format of a CSV that isn't in commas and UTF-8. The delimiter is a byte, and the encoding a label of the Encoding Standard. Conveyance guesses neither, since a wrong guess writes wrong values. The reader splits the bytes, then decodes each value, so the cursor stays a position in the file's bytes. That holds for an encoding with one byte for each character, so another one fails the read. The byte order mark of UTF-8 wins over the encoding: one feed takes both CSV exports of Excel. |
| `Csv::disk`, `Xlsx::disk`, `Parquet::disk` | A file on a disk of `laravel::storage`. On S3 and Laravel Cloud, a resume signs a URL once, with `Disk::temporary_url`, and each read asks for a range of bytes through `laravel::http::client`, with the file's `ETag` in `If-Match`. A read whose URL is refused signs a new one once. A local disk has a path, so each read opens the file in place. Only a file that a read-through disk has on its fallback, and doesn't promote, is copied, once per resume. The cursor adds the file's time of last change, after an `@`, and a hash of the `ETag`, or of the copy, after a `#`. |
| `Csv::sftp`, `Xlsx::sftp`, `Parquet::sftp`, `struct Sftp` | A file on an SFTP server, with its host key, or the `known_hosts` file that has it, and a login: a password, a private key, a certificate, or an SSH agent. The host key is checked before the login. A resume connects once, and connects again once when a read's open fails on that connection. Each read asks the server for the bytes from the checkpoint. Its cursor adds the file's time of last change, after an `@`. The SSH client is in `src/sftp.rs`. |
| `struct Parquet` | The Parquet source: `Parquet::file(path)` and `Parquet::bytes(bytes)`. Its cursor is `group/row/length`, and a file that changed length fails with `SourceChanged`. A resume keeps one reader, and each read goes on from where the last stopped. A read from another cursor starts a new reader at its row group. The text of a timestamp ends in `Z` when its type is adjusted to UTC, and has no zone when it isn't. |
| `struct Rest` | The REST source: `Rest::new(request)`, with `.records(pointer)`, `.page_number(query)`, `.page_cursor(query, pointer)`, and `.total(pointer)`. Its cursor is `read page`, the records read of a page and the page, so a resume sends the request for the page of its checkpoint. With `.total`, it is `read/total page`, and a page with another total fails with `SourceChanged`. A cursor without a total passes, and the next cursor holds the total. A resume keeps the records of the last page that no read returned yet, so the reads of one page share it. A `Link` URL that changes a parameter of the request's `query` fails the read, since `PendingRequest` can't drop the parameter and would send both values. For the same reason, a page parameter in the request's `query` fails the first read, before its request. In the request's URL, it is the first page, and the next pages replace it. The JSON reader is in `src/rest.rs`. |
| `struct Table` | The database source: `Table::on(connection, table)`, or `Table::new(table)` for the work's default connection, with `.by(key)`. Its cursor is the last key read, `n42` or `tC-1`, so a read takes the rows after it. |
| `Table::changed_at` | The column of the time of a row's last change. The table then has two passes. The first reads each row in the order of the key, and its cursor is `[mark, key]`. The mark is the latest time at the start. The second reads the rows after the mark, up to the latest time at the end of the first pass, in the order of the time and the key. Its cursor is `[until, time, key]`. A cursor without a mark, from before the feed had `changed_at`, resumes the first pass, with a mark from then. |
| `Table::changed_since_last_run` | The rows that changed since the feed's last done run. A new run starts from the last cursor of that run, whose first time is the latest one that it read up to. The run's first cursor is `[from]`, and it goes on as the second pass of `changed_at` does. The overlap is a parameter without a default, since a change that commits later than it is lost for good, and only the application knows its transactions. It names the column too, so no source has an overlap and no column. |
| `Source::continues`, `Source::after_run` | Whether a new run goes on from the last done run, and the cursor that it then starts from: by default, the last one of that run. The first is apart from the second, so a run of each other source sends no statement for it. The first read asks, and not `start`, so a run that waited long starts from the newest done run. |
| `Table::filter` | A condition on the rows that the source reads. It goes into each statement of the source, so the latest times of `changed_at` are those of the rows in the filter. Each call is a condition of its own, joined with `and`, so an `or` in one can't take the rows before the cursor. The cursor doesn't hold the filter: `Feed::VERSION` marks a change of it. |
| `struct Record` | The fields of one record. `text`, `number`, and `number_in` give the JSON of a field, and `to_json` all of them. `number_in` takes the format of the number, since `1,200` is 1200 in one country and 1.2 in another. It refuses a value of another format with a string that no number decodes from. |
| `trait Input` | A `#[laravel::input]` struct: `Validate + DeserializeOwned`. Each one implements it. |
| `struct Batch` | What `write` knows of its batch: the tenant, the run, and the number of its first record. |
| `Feed::after_batch`, `struct BatchCounts` | A call after each batch commits, outside its transaction and in the run's tenant: the `Batch`, its counts, and the `Run` with its counts so far. It comes at most once for a batch, and a crash after the commit skips it. The run waits for it. Its error stops nothing, and is an event without the error's text. |
| `Feed::finish`, `struct Run` | The end of a run, in the transaction that marks it done: the tenant, the run, and its counts. A sync deletes there the rows that no batch of the run wrote. |
| `struct Report` | What a run did: `read`, `written`, `rejected`, `attempts`. |
| `start`, `resume`, `run` | `start` makes a run in the work's tenant and returns its ID. `resume` runs it to its end. `run` is both. |
| `status`, `struct Status`, `enum State` | `status::<F>(id)` reads a run's row in the work's tenant: its `State`, the `Report` of its committed batches, its last error, and its times. It writes nothing and takes no lock. A run of another tenant or feed is `None`, as an unknown ID is. |
| The spans and events of `tracing` | Each `resume` is a span, `conveyance.run`, with the feed, the run, the tenant, and at its end the attempt, the counts, and the status. Its events are `conveyance.batch`, `conveyance.quarantine`, `conveyance.done`, `conveyance.retry`, `conveyance.resume`, `conveyance.cancelled`, and `conveyance.after_batch_failed`. None holds a value of a record. `claim` reads the run's status before it claims the run, so an event tells a retry from a resume after a crash. |
| The counters on `conveyance.count` | The metrics of runs, for the `MetricsLayer` of an application: `conveyance.records.read`, `.written`, and `.rejected`, `conveyance.runs.done`, `.retried`, and `.resumed`, and `conveyance.attempts.failed`. The layer makes a label of each other field of an event, its message too. So the counters have events of their own, whose only other field is `feed`. The events are at the `trace` level, so an application without the layer sees no new log line. Each follows the commit of what it counts. |
| `runs`, `struct RunsQuery`, `struct RunsPage` | `runs::<F>(query)` lists the feed's runs in the work's tenant, newest first, by pages of 50, each as its `Status`. A `RunsQuery` filters by the `State` and by the time since the last change. A page starts after the start time and the ID of the last run before it, so runs that start at once are listed once each. The position holds only that time and ID, and the tenant and the feed come from the work, so a changed position reaches no other run. |
| `struct StatusRoute`, `show_status`, `show_runs` | `StatusRoute::<F>::at(prefix, middleware)` is a service provider that registers `GET {prefix}/runs/{run}` and `GET {prefix}/runs` in the `api` group, behind the application's middleware. It is off until the application adds it. `show_status::<F>` is the controller of one run: the JSON of `status`, or a 404. `show_runs::<F>` is the controller of the list: the JSON of `runs`, or a 422 for a query that it can't read. The JSON of a `Status` leaves its error out. |
| `prune`, `Feed::KEEPS_STAGING` | `prune` deletes the staged records of the feed's ended runs, which are done, superseded, or cancelled, in the work's tenant, past an age, a batch at a time. A feed whose `KEEPS_STAGING` is `false` has the resume that ends a run delete its staging. |
| `prune_quarantine`, `forget_runs` | `prune_quarantine` deletes the rejected records of the feed's ended runs in the work's tenant, past an age, and `forget_runs` deletes the runs whole. The two are apart, since the counts of a run are no personal data, and an application can keep them longer. `forget_runs` deletes a run's row last, so a call that stops leaves the run to the next one. In the same transaction, it deletes the records that a retry put back since the call emptied the quarantine: a retry locks the row first, so none comes after. For a feed with `SUPERSEDES`, it first marks the older runs of the newest one: the newest run's row is what tells an older run that it is superseded. |
| `rejected`, `struct Rejected` | The records in the quarantine of a run, with their errors, 50 at a time, after a record's number. It has no JSON of its own, since it holds tenant data: the application chooses what its page shows. |
| `retry_rejected`, `struct NotDone` | Tries the rejected records of a done run again, with the feed's code of now. Only a done run, since no worker moves its counts any more. A batch locks the run's row, then the records that it read. When one is gone, another retry took it, and the batch is read again. Then it deletes the records, writes the valid ones, and inserts the others anew, in one transaction. For a feed with `SUPERSEDES`, the last statement checks that the run is still the newest: a newer run that a call resumed before it rolls the batch back, and one that comes after it writes over the batch. |
| `cancel`, `struct Cancelled` | `cancel` marks a run that didn't end as `cancelled`, and returns its `Status`. The mark waits for a step in progress and stops the next one, as that of `SUPERSEDES` does. It undoes nothing, since Conveyance doesn't know what `write` wrote. A `resume` of the run returns `Cancelled`. |
| `forget_tenant`, `struct NoTenant` | `forget_tenant` deletes each run, staged record, and quarantined record of the work's tenant on the work's connection, for a tenant whose runs are on a connection that its tenancy package doesn't know. It deletes the runs first: that waits for a step in progress, and stops the next one. Then it deletes the records, a batch at a time. Work in no tenant is `NoTenant`, before any SQL. |
| `Feed::key` | The key of a valid input. Of the rows of a batch with one key, `write` gets only the last. |
| `Feed::VERSION`, `struct OtherVersion` | The version of the feed's code, which `start` stores on the run. A `resume` by a feed of another version applies nothing, marks the run failed, and returns `OtherVersion`. It reads the version before it claims the run, so the refusal isn't an attempt. A feed without a version, the default, stores and checks nothing. |
| `Feed::REQUIRES`, `struct MissingColumns` | The columns that the source must have. The run checks them on the records of its first read, before it stages them, since `Records` has no header row, and a source such as an API has none. One record with the column is enough. The error names the columns that the feed asks for, and never those of the source: in a file without a header row, those are values of a record. |
| `Feed::tolerates`, `struct TooManyRejected` | Whether a run goes on with the records that it rejected so far. It is a method on the counts, so a feed states a number, a share, or both. The run asks between its steps, so the batch that went too far is committed, and its errors are in the quarantine to read. The answer isn't stored: a resume asks again, and goes on once the feed tolerates the counts. |
| `Feed::SUPERSEDES`, `struct Superseded` | Whether a newer run takes over from the older runs of the feed in its tenant. It is `false` by default, since the runs of one feed can read different files, and Conveyance can't see that from the feed's `NAME`. A `resume` of a superseded run applies nothing and returns `Superseded`. |
| `create_tables!` | Writes the migration of the three tables. |
| `add_version!` | Writes the migration of the column `version` of `conveyance_runs`, for a feed with a `VERSION`. No SQL names the column for a feed without one, so an application that doesn't use versions needs no migration. |
| `resume_job!` | Writes the application's queued job that resumes a run of one feed, with the application's middleware, `unique_id`, `debounce_id`, and `failed`. |
| `enum Error` | Each reason why Conveyance stopped work. Each message names its fix. |

The code lives in one crate, `redhaven-conveyance`, in nine modules, in this order of use: `record`, `error`, `source`, `input`, `feed`, `tenant`, `run`, `job`, `route`. Below them are the parsers: the CSV parser is `src/csv.rs`, the XLSX reader is `src/xlsx.rs`, the Parquet reader is `src/parquet.rs`, the SSH client is `src/sftp.rs`, and the JSON reader of a page is `src/rest.rs`. None uses the framework or another module, and `src/source.rs` is the way in to each. `tests/architecture.rs` holds the order and both rules.

The reader of a sheet or of a row group borrows its open file, so the two can't move apart. `serve` in `src/xlsx.rs` and in `src/parquet.rs` is an `async` function that owns both, and that waits for the next request between two pages. The source keeps its future. Each read moves the future to a thread of the blocking pool, polls it once, and takes it back: the poll reads one page, and ends where the future waits again. So a resume holds no thread between its reads, however long its `write` takes, and no read opens the file again.

## A run

A run has two phases for each batch, and each phase is one transaction:

1. **Fetch.** Read a page from the source at the checkpoint's cursor. Insert its records into staging, and move the checkpoint past them, with the new cursor.
2. **Apply.** Read the staged records past the applied count. Validate each with the input. Move the applied count past them. Call the feed's `check_batch` with the valid ones, then its `write` with the ones that the check accepted, and insert the others into the quarantine.

After the commit, the worker that applied the batch calls the feed's `after_batch`, and waits for it. The call has no record of its own in the database, so a worker that stops before it skips it. A call that must come again would need a table and a second checkpoint, and `status` and `finish` already tell the truth. Conveyance doesn't spawn the call, since a spawned task loses the tenant. It doesn't catch a panic either: a panic ends the attempt, as one in `write` does, and the batch stays committed. Inside a transaction of the caller, there is no call: the batch isn't committed yet, and a failed statement of the call could abort that transaction.

After the last page, one transaction marks the run done and calls the feed's `finish`. A `finish` that fails rolls back, and the run stays undone.

Each transaction moves the checkpoint with a compare-and-set as its first statement: an update of the run's row whose filter names the counts that the worker read. When the update moves no row, another worker moved the checkpoint first. The worker rolls back, reads the checkpoint again, and goes on from there. So two workers of one run never stage or apply a batch twice, and each sees the other's work.

A feed with `SUPERSEDES` has one run that writes at a time: the newest one that a call resumed. `claim` sets the run's row to `running`, and commits. Then `supersede` reads the newest run that a call claimed, and marks each older run that isn't done as `superseded`, its own too when it is older. The mark is an update of the older run's row, which a step of that run locks from its first statement to its commit. So the mark waits for the step, and the next step finds the status changed, as it finds a moved checkpoint. The newer run reads its source only after the mark. The order of the claim and the mark matters: of two runs that start at the same time, either the newer one sees the older row, or the older one sees the newer claim.

The database can cancel a transaction, for a deadlock, for a serialization failure, or, on MariaDB, for a row that changed after the transaction's snapshot. Two runs that write the same rows in another order do that. Then the worker does as when another worker moved the checkpoint first: it reads the checkpoint again, and goes on from there, up to 9 times in a row. `apply` reads the batch from staging again, and checks its inputs again, so no batch is cloned for a retry that rarely comes, and `Input` needs no `Clone`. The retry isn't `laravel::db::transaction_with_attempts`, whose closure must be `Clone`, while a batch's rows move into `write`. The compare-and-set checks the checkpoint in each try, and a cancelled try committed nothing, so no count, no quarantined record, and no `finish` is applied twice. Inside a transaction of the caller, nothing is retried, since the database cancelled that one too.

The compare-and-set is first so that MariaDB's `innodb_snapshot_isolation` never fails the transaction: no read in the transaction comes before its write to the run. So the feed's `check_batch`, whose reads are the feed's own, runs after it. CI runs the tests with it on and off.

A source that changes before the checkpoint is the one case that the checkpoint can't see. `Csv`, `Xlsx`, and `Parquet` store the length of the file in their cursor, and a resume fails with `SourceChanged` when the length differs. The cursor of a file also holds its time of last change, so a change in place that keeps the length fails too: a local file's time, read at each read, or the time that a disk or an SFTP server reports. A file on S3 or Laravel Cloud also has a hash of its `ETag`, and a text in memory a hash of the text. The hash is 64-bit FNV-1a, since the cursor is stored, and the hash must be the same in each build. A change in the same tick of a file's clock as a read would keep the file's time. So the first read of a run waits for one tick, then checks that the time is still the same. From then on, a change gets a later time. The wait needs no clock of the server: it only lets the server's clock go on. A file that didn't change for a day, by the application's clock, needs no wait. A source of another kind needs a mark of its own. A `Rest` page has none: its cursor checks that the page still has the records read before, and, with `.total(pointer)`, that the API still counts as many records. Neither sees a change that keeps the count.

A `Table` with `changed_at` reads by the key first, and not by the time alone. In the order of the time, a row that changes moves ahead of the cursor. So a table that changes faster than the run reads would hold the run, and a run that stopped at a time would leave out rows that it never read. A null time has no place in that order either. The pass by the key reads each row, whatever changes, and the second pass reads a closed span of times, so both end. The second pass takes the rest of the cursor's time in one statement, and the later times in another. An index of the time and the key serves each, also when one statement of the application changed many rows at one time. The cursor holds a time as the text of its clock in UTC, with each digit that the column has, and the database reads it as the column's type.

A run with `changed_since_last_run` rests on one rule: a done run read each change up to the time in its last cursor. A run of the whole table does, and so does a run that starts from the time of a done run. So any done run is a right start, and a run that isn't done never is. The start is a closed bound, and in whole seconds, since a row can get the latest time after the run read it. It is never later than the start of the last done run, less the overlap. So one row with a time in the future moves no later run past the changes of now. An earlier start is always right: it only reads rows again. Conveyance can't tell a `finish` that deletes what the run didn't write from another one, so the docs forbid it for such a run.

`tests/run_model.rs` is a Stateright model of a run, with one to three workers, crashes, and errors at each step. It checks that no record is staged twice, that each is applied once, and that a done run applied each record of its source. It also checks that `after_batch` never comes before its batch is committed, or twice for one batch, and that a run writes nothing once a newer run of a feed with `SUPERSEDES` began to read, or once a `cancel` returned. Its `AWAITS` lists the `.await`s of each function of `src/run.rs` that it models, and `tests/architecture.rs` fails when the code differs. `tests/oracle/` runs random imports, from a CSV text or a table, with crashes on a real database and checks the same rules, across five scopes.

## The tenant

Conveyance holds tenant data. It never depends on a tenancy package. It depends on `redhaven-tenant-contract = "1"`, the agreement between a tenancy package and the packages that hold tenant data. Only `with-tenantry/` names Tenantry, and `tests/architecture.rs` checks that the manifest of `redhaven-conveyance` doesn't.

Conveyance uses three items of `redhaven-tenant-contract`:

1. `current()` before any SQL. `start`, `resume`, `cancel`, `rejected`, `retry_rejected`, `prune`, `prune_quarantine`, and `forget_runs` read it first, in `src/tenant.rs`, and find the run's tenant from it and from the feed's `CENTRAL`. The crate docs give the whole rule. `forget_tenant` reads it first too, and takes a tenant alone. Work outside a tenant is `Error::Outside`, so a queued job that lost its tenant fails before it writes.
2. `tenancy()`, to know whether the program has a tenancy package. Without one, the tenants' work is the work of no tenant.
3. `tenant_table!`, for each of the three tables, with the column `tenant_id`. So the tenancy package deletes a tenant's runs, staging, and quarantine with the tenant.

Conveyance never enters a scope. It never calls `enter`, and `tests/architecture.rs` fails when `src/` names it. The application's tenancy package puts the work in its tenant, and a queued job carries the tenant with the package's middleware, such as Tenantry's `in_tenant`. `resume_job!` takes that middleware from the application, and writes the job's `middleware` method around it.

A spawned task loses the tenant. `clippy.toml` bans each spawn of `laravel::task`, `tokio::task`, and `std::thread` in Conveyance's own code, and each reason names the fix: read the tenant first, with `Tenant::of::<F>()` in `src/tenant.rs`, and pass it into the task, or give a thread only plain values. A run that must go on later is a queued job of the application, with the tenancy package's middleware. `src/source.rs` has the one exception, the blocking read of a file, which gets a path and a cursor, or the reader of a file. `clippy.toml` bans `redhaven_tenant_contract::enter` too.

The rows that `write` writes are the application's. A model's `upsert` runs no hooks, so with one database for all tenants, `write` sets the tenant column from `Batch::tenant`.

## A trait or a builder

The task names two ways to declare a feed:

- A struct and a trait: `struct ImportCustomers { path }` and `impl Feed for ImportCustomers`.
- A builder: `Sync::from(source).map(..).validate::<Input>().upsert_by(..)`.

`prototypes/` has both, on one realistic CSV: a CRM's export of customers, with a bad email, seats that aren't a number, seats out of range, and a customer twice. `prototypes/src/declared.rs` is the trait, and `prototypes/src/pipeline.rs` is the builder. Both run on the same engine, since the builder's `Pipeline` implements `Feed`. `prototypes/tests/compare.rs` runs both, and checks that they leave the same customers and the same quarantine.

### The trait

```rust
impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv { Csv::file(&self.path) }
    fn input(&self, record: &Record) -> Value { json!({ "email": record.text("Email"), .. }) }
    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> { .. }
}
```

### The builder

```rust
struct Customers;
impl Name for Customers { const NAME: &'static str = "customers"; }

let pipeline = Sync::from(Csv::text(CUSTOMERS))
    .map(|record: &Record| json!({ "email": record.text("Email"), .. }))
    .validate::<CustomerInput>()
    .upsert_by::<Customers>("customers", &["tenant_id", "external_id"], &["email", "name", "seats"]);
```

### What the prototypes showed

1. **A queued run needs the feed again.** A run stops and resumes, often in a job on another worker. The job holds the feed. A struct derives `Serialize` and `Deserialize`, and the job holds it. A builder holds a closure, which no job can serialize. So the job's `handle` builds the pipeline again, from the same code, and the builder's parts move into a function of their own: a named feed in all but name.
2. **A run's name is a type's.** Each run stores its feed's name, so that `resume` finds only the runs of its feed. The engine reads it as `F::NAME`, a `const`, before any SQL and with no value. A builder's name would be a value, unless the builder carries a type for it. The prototype carries `Customers: Name`, a struct with one `const`: the half of the trait that the builder meant to save.
3. **`Sync` is taken.** `std::marker::Sync` is in each prelude. The prototype names the trait in full in each bound of the module. An application that imports `Sync` does the same.
4. **The builder's write is generic, and the trait's is the application's.** `upsert_by` turns each input into columns with `serde_json`, and sets each value by its JSON type. A `Decimal`, a date, or a JSON column would each need a case. The trait's `write` is the application's own code, with `values!`, a model, or any other write. A generic upsert of a model would need the framework's hidden `__query::<M>()`, which a package shouldn't use.
5. **The builder hides two choices.** A batch can hold a key twice, and one upsert of both fails on PostgreSQL. The trait's `write` shows the last-row-wins choice. The builder makes it inside `upsert_by`, where a reader doesn't see it. The tenant column is the same: the trait's `write` sets it from `Batch::tenant`, and the builder sets `tenant_id` by its name.
6. **Both read the same.** The builder is 10 lines at the call, and the trait is 40, with the write. The builder's line count is smaller only while the write is a plain upsert.

### The choice

Conveyance ships the trait. A feed is a struct that a job serializes, and the trait is the least code that the engine needs from it. The builder is in `prototypes/` and not in the crate. The builder's steps are parts of the trait: `Source::map`, the input's rules and `Feed::check_batch`, and `write`. A helper that writes the `write` of a plain upsert stays a limit, as `ROADMAP.md` says: the framework's upsert of a model isn't public and generic.
