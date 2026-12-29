# Roadmap

This file records the gaps of Conveyance 0.5, against the crate that the task names: syncs from files (CSV, XLSX, Parquet), S3, SFTP, REST APIs, and other databases, into the models of Laravel for Rust. For each gap, it says what Conveyance has, what stays the application's job, and when the gap is done. `docs/design.md` gives the design that each gap keeps.

Three rules hold for each gap:

1. A source is a `Source`: a stateless `read(cursor, limit)`, whose cursor is its whole state. The run stores the cursor, so each source resumes the same way, and `tests/run_model.rs` holds for it.
2. Code that needs nothing of the framework goes in a module of its own, as `src/csv.rs` does, and in `PARSERS` of `tests/architecture.rs`. One module of `src/` is the way in to it.
3. Conveyance never depends on a tenancy package, and never enters a scope. A gap that needs the tenant reads `redhaven_tenant_contract::current()`.

## The gaps

| Gap | What it is | Conveyance's part |
| --- | --- | --- |
| G-1 | XLSX files. | Done. |
| G-2 | Parquet files. | Done. |
| G-3 | Files on S3. | Done, in ranges. |
| G-4 | Files on SFTP. | Done, with a read from the checkpoint. |
| G-5 | REST APIs, with pages. | Done. |
| G-6 | Another database. | Done. |
| G-7 | A queued job of Conveyance's own. | Closed by the macro: `resume_job!` writes the job for one feed. A generic `Resume<F>` stays a limit. |
| G-8 | The pruning of staged records. | Done. |
| G-9 | The builder of `docs/design.md`. | Closed by decision for 0.1. |
| G-10 | A sync that deletes what its source no longer has. | Done, with the delete in the feed. |
| G-11 | A change mark of a source beyond its length. | Done, with the time of last change, an `ETag`, or a hash. |
| G-12 | A list of a feed's runs. | Done, by pages. |
| G-13 | Metrics of runs. | Done, with counters on events of `tracing`. |
| G-14 | A dashboard of runs. | Done, in the showcase. |
| G-15 | A callback per batch. | Done, at most once for a batch. |
| G-16 | A guard between two runs of a feed. | Done, for a feed that asks for it. |
| G-17 | A cancel of a run. | Done. |
| G-18 | The cleanup of the quarantine and of old runs. | Done. |
| G-19 | A CSV with another delimiter or encoding. | Done. |
| G-20 | A stop of a run on bad input. | Done, for a feed that asks for it. |
| G-21 | A retry of the rejected records. | Done, for a done run. |
| G-22 | A sync of only what changed since the last run. | Done, for a table. |

G-12 to G-15 come from watching a run. They are in the order of their use, the most useful first.

### G-1: XLSX files

- **Before.** A feed reads CSV alone. An application exports an XLSX file to CSV first.
- **What it has now.** `Csv::file` and `Csv::text`. `Source` is the trait that a new source implements.
- **Stays.** Formulas. The source reads each cell's cached value, as the file stores it.
- **Done.** `Xlsx::file`, `Xlsx::bytes`, and `Xlsx::sheet`, in `src/source.rs`, with the reader in `src/xlsx.rs`. `tests/run.rs` runs the customers' import from a workbook, from a file and from memory, with the rows and quarantine of the CSV, and stops it when the file changed.
- **Was done when.** `Xlsx::file(path).sheet("Customers")` reads a sheet's rows by the header row, in `src/xlsx.rs`. Its cursor is the row and the file's length, and a changed file fails with `SourceChanged`. `tests/run.rs` runs the customers' import from an XLSX file, with the same rows and quarantine as the CSV.

### G-2: Parquet files

- **Before.** No Parquet.
- **What it has now.** As G-1.
- **Stays.** Nested columns. A record's values are text, so a list or a struct column is its JSON text.
- **Done.** `Parquet::file` and `Parquet::bytes`, in `src/source.rs`, with the reader in `src/parquet.rs`, on the `parquet` crate without Arrow. `tests/run.rs` runs the customers' import from a Parquet file, from a file and from memory, with the rows and quarantine of the CSV, and stops a run at each statement: it resumes from the start of each row group.
- **Was done when.** `Parquet::file(path)` reads row groups, and its cursor is the row group and the row. A record's values are each column's value as text. A test resumes after each row group.

### G-3: Files on S3

- **Before.** A file is a path on the server.
- **What it has now.** `Csv::file` opens the file at each read, and seeks to the checkpoint.
- **Done.** `Csv::disk`, `Xlsx::disk`, and `Parquet::disk` read a file on any disk of `laravel::storage`: S3, Laravel Cloud, read-through, or local. A resume copies the file once, with `Disk::read_stream`, to a temporary local disk, and reads the copy. The cursor holds the file's length and its time of last change, and a file that changed fails with `SourceChanged`. A resume takes the feed's source once, so its reads share the copy. `tests/run.rs` runs each kind of file from a fake disk, changes the file during a resume, and changes it in place, with the same length, between resumes.
- **Stays.** Credentials: the application's `laravel::storage` disk holds them. The mark is the time of last change. Since 0.2.7, a file on S3 or Laravel Cloud is read in ranges, with a URL from `Disk::temporary_url`, and its `ETag` in `If-Match`: no resume downloads it whole. A read whose URL expired signs a new one. A file on a local disk is read in place. The cursor holds a hash of the `ETag`. A file that only the fallback of a read-through disk has is copied at each resume, when the disk's primary is local and the disk doesn't promote it.
- **Was done when.** A CSV, XLSX, or Parquet source reads from a disk of `laravel::storage`, with a ranged read from the checkpoint. The cursor holds the object's `ETag`, and a changed object fails with `SourceChanged`. A test runs against a fake disk.

### G-4: Files on SFTP

- **Before.** No SFTP.
- **What it has now.** As G-3.
- **Done.** `Csv::sftp`, `Xlsx::sftp`, and `Parquet::sftp` read a file on an SFTP server, which an `Sftp` names, with its host key and a login. The host key is given, or comes from a `known_hosts` file. The login is a password, also by a keyboard-interactive login, a private key, with or without a user certificate, or a key of an SSH agent. The SSH client is in `src/sftp.rs`, on `russh` and `russh-sftp`, without C code. A resume connects once, and checks the host key before the login. Each read asks the server for the bytes from the checkpoint, and for those that the parser needs: the header row of a CSV file, the footer and the row groups of a Parquet file, the sheet of a workbook. The cursor holds the file's length and its time of last change, so a file that changed fails with `SourceChanged`. `tests/sftp.rs` runs each kind of file from an SFTP server in the test's own process, in `test-sftp/`, changes the file between resumes, fails a request mid-run and resumes, and checks each failed connection's message. It also checks that a read near the end of a 2 MB file asks for less than a quarter of it.
- **Stays.** Secrets: the application's config holds them. A login that asks for more than one password, such as a one-time code: a run has no user to ask. An SSH agent on Windows, and a host certificate. A time of last change finer than a second: SFTP version 3 has none, so the mark is the length and the second, and the first read of a run waits until a later change gets another second. A change during a read shows at the next read.
- **Was done when.** A disk or a source reads from SFTP, with a read from the checkpoint's offset, and the cursor holds the file's size and modification time. A test runs against an SFTP server in CI.

### G-5: REST APIs

- **Before.** No HTTP source.
- **Done.** `Rest` reads the pages of an API with `laravel::http::client`. It starts from the application's request, with its URL, its auth, and its headers. The next page is the `Link` header's `rel="next"`, a page number in a query parameter, or a cursor of the body in a query parameter. The request's URL can give the first number or cursor. A record is a JSON object of an array of the body, at a JSON pointer, flattened to its fields. The JSON reader is in `src/rest.rs`. The cursor is the page and the number of its records read, so a resume sends the request for the page of its checkpoint, and a page that lost records read before fails with `SourceChanged`. With `.total(pointer)`, the cursor also holds the API's total count of records, and a page with another total fails with `SourceChanged`. `tests/rest.rs` runs each kind of page from a fake of the HTTP client, fails the request of the second page and resumes, and crashes the run between pages and resumes at the next page.
- **Stays.** Each API's own pages and auth. A feed names how to read the next page. A page number of an API whose records move between pages loses records, or reads them twice: a cursor doesn't. An API has no mark of change but its total, so a change that keeps the total passes.
- **Was done when.** `Rest` reads pages with `laravel::http`, by a cursor, a page number, or a `Link` header. A record is a JSON object, flattened to its fields. A failed request fails the attempt, and the next resume reads the same page. A test runs against a fake server, with a crash between pages.

### G-6: Another database

- **Before.** No database source.
- **Done.** `Table::on(connection, table)` reads the rows of a table of any connection of the application's database config, in the order of its key: `id`, or the column of `.by(key)`, of unique, non-null integers or texts. The cursor is the last key read, as `n42` or `tC-1`, so a read takes the rows after it, and reads each row once. A record names its values by the row's columns, each the text of its column's value. `tests/table.rs` reads a table by an integer key and by a text key, crashes a run and resumes it after the last key, with a row added before the cursor and one after it, and checks the text of each kind of column. `tests/oracle/` reads 40% of its imports from a table of random rows, with outages on the reads too.
- **Done later.** `Table::new(table)` names no connection, and reads the work's default one, such as the tenant's database. `.changed_at(column)` reads the rows that changed during the pass by the key once more, up to the latest time at that pass's end. `tests/table.rs` changes rows between the reads, with ties of a time across them, on each kind of time, and from a fixed random sequence. `with-tenantry/tests/tenantry.rs` reads a table of each tenant's database. `.filter(condition)`, since 0.4.1, reads only the rows that meet a condition.
- **Stays.** A change in the second pass, or one that the row's time doesn't show: it waits for the next run. A column of bytes: a view casts it to text.
- **Was done when.** `Table::on(connection, table).by("id")` reads rows in key order, with the last key as the cursor. `tests/oracle/` runs it against random rows.

### G-7: A queued job of Conveyance's own

Closed by the macro. What it can't do stays a limit of Conveyance.

- **Before.** The application wrote a job by hand, such as the showcase's `ResumeImport`, whose `handle` called `resume`.
- **What it has now.** `resume_job!(ResumeImport, ImportCustomers)` writes the job in the application's crate. The job holds the feed and the run's ID, and its `handle` calls `resume`. Its long form takes the job's attributes, fields of its own, the options of `#[job(..)]`, its middleware, its `unique_id`, its `debounce_id`, and its `failed`. So the job carries its tenant with the tenancy package's middleware, which the application names, and Conveyance never names Tenantry. `tests/job.rs` runs the job with a faked queue, queues a unique job once for each ID, and runs the `failed` of a job that failed for good, and `with-tenantry/tests/tenantry.rs` runs it with Tenantry's `in_tenant`.
- **Stays.** A generic `Resume<F>`: the framework's `#[job]` and `#[derive(Queueable)]` refuse a generic type. The rest of the way is outside its public API: `Queueable`'s methods `__store`, `__assemble`, and `__restore`, and `__Registration`, by which a worker finds a job of one concrete type. The macro writes the job's methods itself, because `#[job]` can't read a method that another crate's `macro_rules!` passes on to it. So none gets the framework's `Attempt` or a service, and a job that needs one is written by hand.

### G-8: The pruning of staged records

- **Before.** Each run's staged records stay in `conveyance_staging`.
- **Done.** `prune(&feed, older_than)` deletes the staged records of each run of the feed in the work's tenant that was done at least `older_than` ago, and returns how many it deleted. It reads the tenant as `start` does, before any SQL. Each delete takes at most the feed's `batch_size` of records. The run's row and its quarantine stay. `tests/run.rs` prunes in one tenant, with a done run that is too young, an undone run with staging, another feed, and another tenant, and stops a prune at its second delete: the first delete took one batch, and the next prune deletes the rest.
- **Stays.** How long to keep them, and when to prune: the application's schedule calls `prune`.
- **Was done when.** `redhaven_conveyance::prune(older_than)` deletes the staged records of done runs, in the work's tenant, in batches. A test checks that it keeps the staging of each run that isn't done.

### G-9: The builder

- **Before.** The task names a builder: `Sync::from(source).map(..).validate::<Input>().upsert_by(..)`.
- **What it has now.** `prototypes/src/pipeline.rs` is the builder, on the same engine. `docs/design.md` weighs it against the trait, and chooses the trait. The builder's steps are parts of the trait: `Source::map` changes each record, the input's rules and `Feed::check_batch` validate, and `write` upserts.
- **Stays.** A feed is a struct, for its job. A helper that writes the `write` of a plain upsert: the framework's upsert of a model isn't public and generic, so a feed's `write` names its table.
- **Closed** by decision for 0.1.

### G-10: A sync that deletes what its source no longer has

- **Before.** A run writes the rows of its source. A row that the source no longer has stays.
- **Done.** `Feed::finish(&Run)` runs in the transaction that marks the run done, once for a run. `Run` gives the tenant, the run's ID, and its counts. A `write` stamps each row with `Batch::run`, and `finish` deletes the feed's rows with another stamp. `tests/run_model.rs` checks that it runs once, and only when the run is done. `tests/run.rs` deletes a stale row, keeps it after a run that rejected a record, and fails a `finish` after its delete: the delete rolls back, the run stays undone, and a resume finishes it.
- **Stays.** Which rows a feed owns, and when a delete is safe. The feed names them. A record in the quarantine wrote no row, so the docs' example skips the delete after a run that rejected a record, or read none.
- **Was done when.** A feed's `finish(&Run)` runs in the transaction that ends the run, and can delete the rows that no batch of the run wrote. `tests/run_model.rs` models it, and a crash before the end deletes nothing.

### G-11: A change mark beyond the length

- **Before.** `Csv`, `Xlsx`, and `Parquet` check the length of their file. A file that changed in place with the same length passes, unless it is on a disk or an SFTP server, whose time of last change is in the cursor.
- **Done.** `Csv::file`, `Xlsx::file`, and `Parquet::file` read the file's time of last change at each read, in nanoseconds, and their cursor holds it after an `@`, as the cursor of a file on a disk does. A read whose file has another time fails with `SourceChanged`. `tests/run.rs` changes one byte of a CSV file in the middle of a run, with the same length and a later time, and the resume stops. The mark of a file on S3 or Laravel Cloud also has a hash of its `ETag`, and the mark of a text or bytes in memory is a hash of the content. The first read of a run waits for one tick of the file's clock, when the file changed in the last day.
- **Stays.** A source that changes while a run reads it fails. The run doesn't restart by itself. A hash of the bytes before the checkpoint: each read would hash them again. A tool that sets the old time again passes, and so does a change in a tick longer than the wait of the first read. A run that a version without the mark started has a cursor without it, and a resume fails with `InvalidCursor`.
- **Was done when.** `Csv` stores a hash of the bytes before the checkpoint in its cursor, or the file's modification time, and a test changes one byte of a file in the middle of a run.

### G-12: A list of a feed's runs

- **Before.** `status::<F>(id)` reads one run by its ID, and `StatusRoute` serves it at `GET {prefix}/runs/{run}`. An application finds a run only by an ID that it stored.
- **Stays.** Filters beyond the state and the time. The application's own query of `conveyance_runs` does them.
- **Done.** `runs::<F>(query)`, in `src/run.rs`, lists the runs by pages of 50, each as its `Status`. A `RunsQuery` filters by `State` and by the time since the last change, and `after` takes the `next` of the page before. `StatusRoute` serves the list at `GET {prefix}/runs`, with `show_runs`. `tests/run.rs` pages over runs that start at the same instant, `tests/tenants.rs` lists the runs of one tenant beside another's, and `tests/route.rs` pins the JSON.
- **Was done when.** A list reads the runs of the feed in the work's tenant, newest first, by pages, with the ID and the `Status` of each. It reads the tenant as `status` does, and writes nothing. A filter by `State` finds the failed runs, and the running runs that no attempt changed since a time, as after a crash. `StatusRoute` serves the list at `GET {prefix}/runs`. A test lists the runs of one tenant, with runs of another tenant and of another feed.

### G-13: Metrics of runs

- **Before.** The span `conveyance.run` holds the run's counts and its status at its end. Its events, such as `conveyance.batch`, `conveyance.retry`, and `conveyance.quarantine`, reach a subscriber of `tracing`. The `opentelemetry` layer of Laravel for Rust exports only the application's own events, so they don't reach an OpenTelemetry collector.
- **Done.** `resume` emits `conveyance.count` events, whose fields are counters and the feed. `tests/traces.rs` checks each counter with a layer of its own: after a run, a failed attempt, an attempt that never ended its run, a cancelled transaction, and a resume of a done run. The check of the metrics layer passed, in a program outside this repository, with Laravel for Rust 0.4.0 and `tracing-opentelemetry` 0.34.0. An application's `logging.layer(..)` takes a `MetricsLayer`, which gets the events of a library at each level of the log channels, with Laravel's own exporter of spans and without it. The showcase's import, with the README's `main`, sent its counts to an OTLP endpoint over HTTP.
- **Stays.** Conveyance depends on no OpenTelemetry crate. The exporter and its backend are the application's. A label for the tenant: it has many values, and is tenant data. An exact count after a crash between a commit and its event, which the run's row gives.
- **Was done when.** Counters of the records read, written, and rejected, of the runs done and failed, and of the retries and resumes, reach a collector from `tracing` alone, through the setup of Laravel for Rust. A test with a subscriber checks each counter. It needs a check first: that the metrics layer of `tracing-opentelemetry`, in that setup, takes the events of a library.

### G-14: A dashboard of runs

- **Before.** `StatusRoute` served the JSON of one run, and no page showed the runs.
- **Done.** The showcase serves a dashboard at `/imports`: `examples/showcase/src/http/dashboard.html`, one file with its own style and script. It reads the list of G-12 with the imports' token, and shows each run's state, counts, attempts, and times, newest first, by pages. A filter shows the runs of one state, or the running runs that nothing changed for 10 minutes. The page itself holds no run, and a test checks it.
- **Stays.** The application's admin pages, their auth, and their look. A page of runs holds tenant data, so the application's middleware guards it, as it guards `StatusRoute`.
- **Was done when.** G-12 is done. The showcase has a page of its feed's runs, from the list's route, with each run's state and counts. Conveyance serves no page of its own.

### G-15: A callback per batch

- **Before.** `Feed::write` runs once for each batch, in the batch's transaction, with its `Batch`: the tenant, the run, and the number of its first record. `status` reads the counts of the committed batches, and `Feed::finish` runs at the end of the run.
- **Done.** `Feed::after_batch(&Batch, &BatchCounts)` runs after each batch commits, outside its transaction and in the run's tenant. `BatchCounts` gives the batch's counts, and the `Run` with its counts so far. By default, it does nothing. Its failure is the event `conveyance.after_batch_failed`, without the error, and the run goes on. `tests/run.rs` checks each call and its counts, a write that fails, a retry, a deadlock, a callback that fails, and the order with `finish`. `tests/run_model.rs` checks that no call comes before its commit, or twice for one batch.
- **Stays.** A second call after a crash. `status` and `finish` are the source of truth. The run waits for the callback, so an application queues slow work. A run inside a transaction of the caller has no call.
- **Was done when.** A callback runs after the batch commits, outside its transaction, with the batch's counts, and its failure doesn't fail the run. A crash between the commit and the callback skips it.

### G-16: A guard between two runs of a feed

- **Before.** Two runs of a feed didn't know of each other. An older run that a late retry resumed after a newer one was done wrote its older rows over the newer ones, and a `finish` that deletes what its run didn't write deleted the rows of the newer run.
- **Done.** A feed with `SUPERSEDES` has the first `resume` of a run mark each older run that isn't done as `superseded`. A step of an older run that is in progress commits first, and no later one does. `resume` of a superseded run returns `Superseded`, and `prune` deletes its staging. `tests/run_model.rs` checks each order of the steps, `tests/run.rs` resumes an older run after a newer one and stops one in progress, and `tests/production.rs` runs eight runs of a feed at once.
- **Stays.** The default, `false`: the runs of one feed can read different files. A guard between two feeds that write the same rows.
- **Was done when.** An older run of a feed that asks for the guard writes nothing once a newer one began to read, and the model of a run checks it.

### G-17: A cancel of a run

- **Before.** Nothing ended a run but its last batch. A run of the wrong file went on, and a failed run that no one resumed kept its staging for good.
- **Done.** `cancel::<F>(run)` marks a run that didn't end as `cancelled`, and returns its `Status`. A step in progress commits first, and no later one does. `resume` of the run returns `Cancelled`. `tests/run_model.rs` cancels a run at any step, and `tests/run.rs` cancels a failed run, one that waits, one in progress, and one that is done.
- **Stays.** The rows that the run wrote: the application deletes them, such as by the run's ID that `write` stamped. Who may cancel a run: `StatusRoute` has no route for it, and the application's own handler calls `cancel`.
- **Was done when.** A cancelled run writes nothing more, at whatever step it was, and the model of a run checks it.

### G-18: The cleanup of the quarantine and of old runs

- **Before.** `prune` deleted the staging alone. The rejected records, with the values of their source, and the rows of the runs stayed until the tenant went.
- **Done.** `prune_quarantine::<F>(older_than)` deletes the rejected records of the feed's ended runs in the work's tenant, and `forget_runs::<F>(older_than)` deletes the runs whole. `tests/run.rs` runs each beside a failed run, a young one, another feed, and another tenant, and stops a `forget_runs` between its deletes.
- **Stays.** How long to keep each, and when to delete: the application's schedule calls them. A failed run: the application cancels it first.
- **Was done when.** Each record that a run keeps has a function that deletes it past an age, and a run that can go on keeps all of them.

### G-19: A CSV with another delimiter or encoding

- **Before.** `Csv` read commas and UTF-8 alone. A file with semicolons had each record rejected, and a file in Windows-1252 stopped the run.
- **Done.** `.delimiter(b';')` and `.encoding("windows-1252")` name the format of a `Csv`, for a file, a disk, or an SFTP server. The encoding is UTF-8 or one with a byte for each character. A file with the byte order mark of UTF-8 is UTF-8 in each case. `tests/run.rs` runs the customers' import from an export of Excel, with the rows and quarantine of the CSV, and resumes a run that the encoding stopped.
- **Stays.** Which format a file has: Conveyance doesn't guess it. An encoding with longer characters, such as UTF-16 or Shift JIS: the application saves the file as UTF-8 first.
- **Was done when.** A run of a CSV with semicolons in Windows-1252 gives the rows of the same CSV in commas and UTF-8, whatever the size of its batches.

### G-20: A stop of a run on bad input

- **Before.** A run rejected each bad record and went to its end. A file with a renamed column, or another delimiter, had each record rejected, and the run was `done`.
- **Done.** A feed's `REQUIRES` names the columns that its source must have, and a run without one stops with `MissingColumns` before it stages a record. A feed's `tolerates` gets the counts of the run, and stops it with `TooManyRejected` before its next batch or its `finish`. `tests/run.rs` stops a run for each, resumes it with a source or a feed that is mended, and checks that no `finish` ran.
- **Stays.** The defaults, which stop nothing. The rows that the run wrote before it stopped. An empty source: `finish` checks `Run::read`, as the docs' example does.
- **Was done when.** A run of a file with a renamed column writes and rejects nothing, and a run that rejects more than its feed tolerates never calls `finish`.

### G-21: A retry of the rejected records

- **Before.** The quarantine kept each rejected record with its errors, and nothing read it. After a rule was mended, the application imported the whole source again, or read the table itself.
- **Done.** `rejected::<F>(run, after)` lists the rejected records of a run. `retry_rejected(&feed, run)` tries those of a done run again, writes the valid ones, and keeps the others with their new errors. `tests/run.rs` retries in each batch size, stops a retry at each statement, and refuses one of a run that isn't done or that a newer run superseded. `tests/production.rs` runs eight retries of one run at once.
- **Stays.** The order of the writes: a retry writes its older records last. A change of a record's values: the feed's `input` maps them. The application's page of the rejected records, and who may retry them.
- **Was done when.** A rule that is mended needs no new run for the records that it rejected, and no record is written twice or lost, at whatever statement a retry stops.

### G-22: A sync of only what changed since the last run

- **Before.** Each run read its whole source. `Table::changed_at` read the changes during a run once more, and the next run read the whole table again.
- **Done.** `.changed_since_last_run(column, overlap)` of a `Table` starts a run at the latest time of the feed's last done run, less the overlap. `Source::continues` and `Source::after_run` let another source do so. `tests/table.rs` changes rows between the runs and between their reads, from a fixed random sequence and on each kind of time, and checks that the copy is the table. It also commits a row late, gives a row a time in the future, and stops a run before its end. `tests/tenants.rs` runs it in two tenants.
- **Stays.** A row that the table deleted: a run of the whole table finds it. The length of the overlap, and how often to read the whole table: the application's. An API that lists what changed since a time: a source of the application's own.
- **Was done when.** A run after a done run reads only the rows that changed since, and no change is lost that commits within the overlap.
