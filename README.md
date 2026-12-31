# Conveyance

Declared, checkpointed syncs into the models of Laravel for Rust.

A feed declares one sync: its source, the `#[laravel::input]` struct that each record fills, and how a batch of valid inputs is written to the application's models. A run is one pass of a feed over its source. Each run commits a checkpoint after each batch. So a run that stops at any step resumes after its last committed batch, and applies each record once. Each run keeps its audit trail, and the records that its input rejects go to the quarantine, with their errors.

Conveyance holds tenant data. It reads the tenant of the running work through `redhaven-tenant-contract`, so each tenant has its own runs, with any tenancy package or none.

[`docs/design.md`](docs/design.md) gives the design, and [`ROADMAP.md`](ROADMAP.md) what is still missing. [`examples`](examples) has an application for each kind of source: CSV, Excel, Parquet, S3, SFTP, a REST API, and a table of another database.

## Installation

```toml
[dependencies]
redhaven-conveyance = "0.6"
```

Conveyance uses the database driver that the application's `laravel-rust` selects. It needs `laravel-rust` 0.7 and Rust 1.99.

Add a migration with Conveyance's three tables:

```rust
// database/migrations/2026_12_19_000000_create_conveyance_tables.rs
redhaven_conveyance::create_tables!();
```

- `conveyance_runs`: each run, its status, its counts, its checkpoint, and its last error.
- `conveyance_staging`: the records that each run read.
- `conveyance_quarantine`: the records that their input rejected, with their errors.

## A feed

A feed is a struct that implements `Feed`. Its fields are what one sync needs, such as the path of a file.

```rust
use laravel::db::{self, values};
use redhaven_conveyance::{Batch, Csv, Feed, Record};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[laravel::input]
pub struct CustomerInput {
    #[validate(required, max_length(64))]
    pub external_id: String,
    #[validate(required, email)]
    pub email: String,
    #[validate(between(1, 10_000))]
    pub seats: i64,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ImportCustomers {
    pub path: String,
}

impl Feed for ImportCustomers {
    const NAME: &'static str = "customers";
    type Source = Csv;
    type Input = CustomerInput;

    fn source(&self) -> Csv {
        Csv::file(&self.path)
    }

    fn input(&self, record: &Record) -> Value {
        json!({
            "external_id": record.text("Customer ID"),
            "email": record.text("Email"),
            "seats": record.number("Seats"),
        })
    }

    fn key(&self, row: &CustomerInput) -> Option<String> {
        Some(row.external_id.clone())
    }

    async fn write(&self, rows: Vec<CustomerInput>, batch: &Batch) -> laravel::Result<()> {
        let tenant = batch.tenant().unwrap_or_default();
        let rows: Vec<_> = rows
            .into_iter()
            .map(|row| {
                values! {
                    tenant_id: tenant,
                    external_id: row.external_id,
                    email: row.email,
                    seats: row.seats,
                }
            })
            .collect();
        db::table("customers")
            .upsert(rows, ["tenant_id", "external_id"], ["email", "seats"])
            .await?;
        Ok(())
    }
}
```

- `NAME` is the feed's stored name. Each run keeps it, so a change of the name hides the feed's runs.
- `input` gives the JSON that the input decodes from. By default, it is each value as a string, by its name. `Record::number` gives a number when the text is one, and the text otherwise, so the input's rules reject it. `Record::number_in("Total", '.', ',', "€")` reads `1.200,50 €`: it takes the separator of the thousands, the separator of the decimals, and the currency. A value in another format rejects the record.
- `key` gives the key of a valid input, such as its customer's ID. Of the rows of a batch with one key, `write` gets only the last, so one upsert writes each key once. By default, a row has no key, and `write` gets each row.
- `write` gets the valid inputs of one batch, in the order of their records. It runs in the transaction that moves the checkpoint. So a batch that fails moves nothing, and a resume writes the same rows again. When the database cancels the transaction for a deadlock, the run gives `write` the batch again in the same attempt. So `write` sends nothing outside the database, such as an email.
- `batch_size` is 500 by default.

## Runs

```rust
// In a command, or anywhere that can wait for the end:
let report = redhaven_conveyance::run(&feed).await?;

// In a request: start the run, and queue the job that resumes it.
let run = redhaven_conveyance::start(&feed).await?;
ResumeImport { feed, run }.dispatch().await?;
```

`start` makes a run and reads nothing yet. `resume` runs it to its end, from its checkpoint, and returns its `Report`: `read`, `written`, `rejected`, and `attempts`. A resume of a done run returns its report and writes nothing.

`resume_job!` writes the queued job, in the application's crate:

```rust
redhaven_conveyance::resume_job!(ResumeImport, ImportCustomers);
```

The job holds the feed and the run's ID, in its fields `feed` and `run`. Its `handle` calls `resume`. The feed is a field of the job, so it derives `Serialize` and `Deserialize`.

A worker runs each job outside each tenant. With a tenancy package, the job carries its tenant in a field of its own, and its middleware is the package's. The long form of the macro takes the job's attributes, its fields, the options of `#[job(..)]`, and its middleware:

```rust
use redhaven_tenantry::{TenantId, in_tenant};

redhaven_conveyance::resume_job! {
    /// Resumes a run of the customers' import on a worker, in its tenant.
    #[derive(Clone)]
    pub struct ResumeImport(ImportCustomers) {
        pub tenant_id: TenantId,
    }
    job(tries = 3);
    middleware = |job| in_tenant(job.tenant_id.clone());
}

ResumeImport { feed, run, tenant_id: redhaven_tenantry::id()? }.dispatch().await?;
```

`middleware` names the job, and gives what its `middleware` method returns. Conveyance never names a tenancy package, and never enters a tenant: the package's middleware puts the job in its tenant, and `resume` reads it there. A job without it fails with `Error::Outside`.

After the middleware, the macro takes the job's `unique_id`, `debounce_id`, and `failed`, in this order, each optional:

```rust
redhaven_conveyance::resume_job! {
    pub struct ResumeImport(ImportCustomers);
    job(tries = 3, unique_for = 1.hours());
    unique_id = |job| job.run;
    failed = |job, error| tell_the_team(job.run, error.to_string()).await;
}
```

`unique_id` needs `unique` or `unique_for` in `job(..)`, and `debounce_id` needs `debounce_for`. `failed` runs once the job failed for good, and gives a `laravel::Result<()>`. The framework runs it outside the job's middleware, so outside each tenant.

A job that fails goes back on the queue, as its `tries` allow, and its next attempt resumes the run. Two workers can resume one run at the same time. Each batch moves the checkpoint with a compare-and-set, so the second worker finds it moved and goes on from there. Neither stages nor applies a batch twice.

A failed attempt keeps its error in the run's `error` column, and the status `failed`. The next resume claims the run again. A done run clears the error.

## A version of a feed

A run in progress can meet new code, as when a deploy comes between two resumes. By default, the resume applies the rest of the source with the new code. A feed that declares a version refuses that:

```rust
const VERSION: Option<u32> = Some(2);
```

`start` stores the version on the run. A `resume` of a run that has another version, or none, applies nothing. It returns `OtherVersion`, whose message says to start a new run. The run is then `failed`, with that error and the attempts it had, and `status` reads it as any other failed run. A queued job fails with the same error at each of its tries. A run that is done returns its report, whatever its version. The refused run keeps the rows that it wrote, and its staging.

Raise the version with each change of `Input`, `input`, `check_batch`, or `write` that must not apply to half a source. The first version that a feed declares refuses the runs that started without one, so declare it when no run is in progress, or when each must start again.

A feed with a version needs one more column. Add a migration after the one of the tables, in the same folder:

```rust
// database/migrations/2026_12_22_000000_add_version_to_conveyance_runs.rs
redhaven_conveyance::add_version!();
```

An application whose feeds declare no version needs no such migration.

## Sources

Conveyance reads CSV, XLSX, Parquet, REST APIs, and tables of a database:

- `Csv::file(path)` opens the file at each read, and seeks to the checkpoint.
- `Csv::text(text)` reads a text in memory.
- `.delimiter(b';')` and `.encoding("windows-1252")` read a CSV that isn't in commas and UTF-8, such as [an export of Excel](#a-csv-from-excel).
- `Xlsx::file(path)` reads the first sheet of a workbook, and `Xlsx::file(path).sheet("Customers")` the sheet of that name. A resume opens the file once, and each read of the resume goes on from where the last one stopped. Each read checks the file's time of last change.
- `Xlsx::bytes(bytes)` reads a workbook in memory.
- `Parquet::file(path)` reads a Parquet file. A resume opens the file once, and each read of the resume goes on from where the last one stopped. Each read checks the file's time of last change.
- `Parquet::bytes(bytes)` reads a Parquet file in memory.
- `Csv::disk("s3", "imports/customers.csv")`, `Xlsx::disk(..)`, and `Parquet::disk(..)` read a file on a disk of `laravel::storage`, such as an S3 bucket, a Laravel Cloud bucket, or a local disk. The disk's config holds the credentials. On S3 and Laravel Cloud, a resume signs a URL of the file once, and each read asks the bucket for the bytes from the checkpoint, and for those that the file's parser needs, such as the footer of a Parquet file. No read downloads the whole file. A read after the file changed during the resume fails with `Error::Unreadable`, since the bucket checks the file's `ETag`. A response that ends early is asked for the rest once. When the bucket refuses the URL, since it or its credentials expired, the read signs a new URL once, and the next reads use it. A file on a local disk is read in place, as `Csv::file` reads it, so a read after the file changed fails with `Error::SourceChanged`. A read-through disk with a local primary copies a file that only its fallback has: to the primary, which the run then reads in place, or, without promotion, to a temporary file at each resume.
- `Csv::sftp(&server, "exports/customers.csv")`, `Xlsx::sftp(..)`, and `Parquet::sftp(..)` read a file on an SFTP server. A resume connects once, and each read asks the server for the bytes from the checkpoint, and for those that the file's parser needs, such as the footer of a Parquet file. A `Csv` reads the header row once. No read downloads the whole file, and nothing is copied to disk. A read whose open of the file fails on the connection of an earlier read connects again, and opens the file once more.
- `Table::on("legacy", "customers")` reads a table of the connection `legacy` of the application's database config, in the order of its key, `id`. `.by("code")` names another key.
- `Table::new("legacy_customers")` reads a table of the work's default connection. A tenancy package that gives each tenant a database, and makes it that connection, has each tenant read its own table.
- `.changed_at("updated_at")` names the column that holds the time of each row's last change. A run then reads the rows that changed while it read the table once more, before it ends.
- `.changed_since_last_run("updated_at", Duration::from_mins(5))` reads only [the rows that changed since the last run](#syncing-only-what-changed).
- `.filter(col("status").eq("active"))` reads only the rows that meet a condition of `laravel::db`. Each call adds its condition with `and`.
- `Rest::new(request)` reads the pages of an API, from a request of `laravel::http::client`, with its URL, its auth, and its headers.

```rust
use redhaven_conveyance::{Csv, Sftp};

let server = Sftp::server("sftp.example.com", config.sftp_host_key)
    .port(2222)
    .password("imports", config.sftp_password);
let source = Csv::sftp(&server, "exports/customers.csv");
```

`Sftp::server` takes the server's host key, its public key in the OpenSSH format, such as `ssh-ed25519 AAAA...`: a line of `known_hosts` without its host names. A connection checks it before the login, and a server with another key stops the run. `Sftp::known_server(host, path)` takes the host keys from the `known_hosts` file at `path` instead. A host without a key in the file stops the run before the connection, and nothing adds it. So does a host whose only keys are on `@revoked` or `@cert-authority` lines.

The login is one of these, with each key and certificate in the OpenSSH format:

- `.password(user, password)`. When the server takes no password by itself, but asks for it by a keyboard-interactive login, the password answers its one hidden prompt.
- `.key(user, private_key)`, or `.encrypted_key(user, private_key, passphrase)`.
- `.certificate(user, private_key, passphrase, certificate)`, with the user certificate of the key. The passphrase is `None` for a key that isn't encrypted.
- `.agent(user, socket)`, with a key or a certificate of the SSH agent at the path in `SSH_AUTH_SOCK`. The server gets the first six, in the agent's order.

The application's config holds the secrets. The `Debug` text of an `Sftp` holds no password and no key.

Each record names its values by the header row. A record with more values than the header names the rest by their place, from `headers + 1`. A `Csv` cursor holds the byte position and the length of the text. An `Xlsx` cursor holds the row and the length of the file. A `Parquet` cursor holds the row group, the row in it, and the length of the file. A file whose length changed fails with `Error::SourceChanged`, which says to start a new run. The cursor of a file also holds the file's time of last change, after an `@`: a local file's, in nanoseconds, or a file on a disk's, as the disk reports it. The cursor of a file on S3 or Laravel Cloud also holds a hash of its `ETag`, after a `#`. The cursor of a text or bytes in memory holds a hash of the content there. So a source that changed in place fails with `Error::SourceChanged` too, even when the length is the same. A read of a local file checks the time before and after it. The first read of a run waits when the file changed in the last day, 20 milliseconds, or 1.1 seconds when the file's time is in whole seconds, as on SFTP. After the wait, a later change of the file gets another time. A file that changes during the wait fails with `Error::SourceChanged`, and the run can resume. A disk without the file fails with `Error::Unreadable`, which names the disk and the file. The cursor of a file on an SFTP server holds the file's time of last change in the same way, as the server reports it at each read. So a read after a change fails with `Error::SourceChanged`, not only a resume. A server that can't be reached, a host key that differs, a refused login, a missing file, and a failed request each fail with `Error::Unreadable`, which names the server and says why. The run keeps its checkpoint, and the next resume connects again.

### A CSV from Excel

Excel's "CSV" is in the format of the computer that writes it. In much of Europe, that is a semicolon between the values, and Windows-1252, or Windows-1250 in Central Europe, in place of UTF-8. Name both on the source:

```rust
let source = Csv::file("customers.csv").delimiter(b';').encoding("windows-1252");
```

- With the wrong delimiter, each line is one value. An input with a required field then rejects each record, and the run is still `done`, with `written` at 0. Conveyance doesn't guess the delimiter, so give the feed [`REQUIRES`](#stopping-on-bad-input), and the run stops instead.
- A file that isn't UTF-8 fails the run at its first such value with `Error::Unreadable`. Name the encoding in the feed, then resume the run: it goes on from its checkpoint.
- The encoding is UTF-8, or one with a byte for each character, by its [label](https://encoding.spec.whatwg.org/#names-and-labels), such as `windows-1250`, `iso-8859-2`, or `latin1`. Save a file in UTF-16 or Shift JIS as UTF-8 first.
- The wrong one of these encodings can give wrong letters without an error. Ask who writes the file.
- A file that starts with the byte order mark of UTF-8, as Excel's "CSV UTF-8" does, is read as UTF-8 in each case. So one feed takes both exports.

A semicolon often comes with numbers such as `1.234,50`. `Record::number_in` reads them.

The header row of a sheet is its first row with a value. A row without a value is no record. Each value of a sheet is the text of its cell: a number as its shortest decimal, such as `12` or `12.5`, `true` or `false`, a date as ISO 8601, such as `2024-02-29` or `2024-02-29T13:05:09`, a duration as its seconds, such as `PT93630S` or `PT1.5S`, and an error as its code, such as `#DIV/0!`. A formula is the value that the file stores for it. A sheet that the workbook lacks fails with `Error::Unreadable`, which names the workbook's sheets.

A Parquet record names its values by the file's columns. Each value is the text of its column's value: a number as its decimal, a decimal with its scale, such as `-1.250`, a date, a time, and a timestamp as ISO 8601, bytes as base64, and a list, a map, or a struct as its JSON text, such as `["vip",null]`. A null is an empty value, so `Record::text` reads it as `null`. A time or a timestamp inside a list, a map, or a struct has the same text as a column's. The keys of a struct's JSON text are in the order of the struct's fields.

A Parquet timestamp that is adjusted to UTC is an instant. Its text ends in `Z`, such as `2024-02-29T13:05:09.123Z`, and an input takes it as a `laravel::time::Timestamp`. A timestamp that isn't adjusted is a local clock. Its text has no zone, such as `2024-02-29T13:05:09.123`, and an input takes it as a `laravel::time::civil::DateTime`. Each of the two types rejects the other's text. A column with only the older type `TIMESTAMP_MILLIS` or `TIMESTAMP_MICROS` is adjusted to UTC, as the Parquet format says. The format doesn't say so of an `INT96` timestamp, so its text has no zone.

```rust
use laravel::http::client;
use redhaven_conveyance::Rest;

let source = Rest::new(client::get("https://api.example.com/customers").token(config.api_token))
    .records("/data")
    .page_cursor("cursor", "/meta/next_cursor");
```

A `Rest` record is a JSON object of an array of the body. `.records("/data")` names the array by its JSON pointer, and the body itself is the array without it. The next page is the `Link` header's `rel="next"`, `.page_number("page")`, or `.page_cursor("cursor", "/meta/next_cursor")`. A page number stops at a page without records, and a cursor at a missing, null, or empty one. The first request has no page parameter, unless the request's URL gives the first page, such as `?page=0` for an API that counts from 0, or `?cursor=*`. The next pages replace it. A nested object's fields are named by their path, such as `address.city`. A string is its text, a number and a boolean their JSON, a null an empty value, and an array or an empty object its JSON text. A next URL of a `Link` header gets the parameters of the request's `query` that it lacks. So give a parameter that a next URL changes, such as an offset, in the request's URL, as in `client::get("https://api.example.com/customers?offset=0")`, and a parameter that a next URL may lack in the request's `query`. A next URL with another value of a parameter of the `query` fails with `Error::Unreadable`, which names the parameter. A resume fetches each page once, and the reads of one page share it. `.total("/meta/total")` names the API's total count of records by its JSON pointer. A page with another total than the page before it fails with `Error::SourceChanged`, and a page without a total fails with `Error::Unreadable`. A `Rest` cursor holds the number of records read of its page, the total if the source names one, and the page: its URL, its number, or its cursor. A failed request stops the run, and the next resume sends the request for the same page. A body that isn't JSON, or has no array of objects at the pointer, fails with `Error::Unreadable`, which names the URL without its query.

A `Table` record names its values by the row's columns. Each value is the text of its column's value: a number as its decimal, a boolean as the database gives it, such as `true` or `1`, a date, a time, and a timestamp as ISO 8601, a UUID as its text, and a JSON value as its JSON text. A null is an empty value. The key is a column of unique, non-null integers or texts, such as the primary key. A `Table` cursor holds the last key read, so a read takes the rows after it in the order of the key. A key of another type, a null key, and a column of bytes fail with `Error::Unreadable`, which names the column.

A `Table` with `.changed_at("updated_at")` has a second pass. The run notes the latest time of the table at its start, and again when it has read each row in the order of the key. Then it reads the rows whose time is after the first and not after the second. So it reads a row again that changed behind the cursor, and a new row with a key before the cursor. A row can be in the run twice, with its later values last, and the run's counts count both. So the feed's `write` must replace the row that it wrote before, as an upsert does. The second pass ends at the second time, so a table that always changes doesn't hold a run. The column holds timestamps, or integers or texts that grow with each change. A row whose time is null is read once. An index of the column and the key serves the second pass.

`Source` is the trait for another source: `read(cursor, limit)` returns a page of records, the next cursor, and whether the source ended. The cursor is the whole state, and the run stores it.

## Syncing only what changed

By default, each run reads its whole source. A `Table` with `.changed_since_last_run(column, overlap)` reads the whole table in the feed's first run, and then only the rows that changed since the last run that is done:

```rust
use std::time::Duration;

struct SyncCustomers {
    whole: bool,
}

// In `impl Feed for SyncCustomers`:
const SUPERSEDES: bool = true;

fn source(&self) -> Table {
    let table = Table::on("legacy", "customers");
    if self.whole {
        table.changed_at("updated_at")
    } else {
        table.changed_since_last_run("updated_at", Duration::from_mins(5))
    }
}
```

A run starts at the latest time that the last done run read up to, less the overlap, and reads up to the table's latest time. A run that failed or was cancelled moves nothing, so the next one reads its changes too. An index of the column and the key serves the reads. It needs no migration: the last done run's row in `conveyance_runs` holds the time.

A change that such a run misses stays missing, until the row changes again. So:

- **Give an overlap longer than the longest transaction that writes the table**, and than the lag of a read replica. A transaction can commit a row with a time that a run already read past. The rows of the overlap are read again in each run, so `write` must replace them, as an upsert does.
- **Never delete in `finish` what such a run didn't write.** Those are the rows that didn't change. Return before the delete when `self.whole` is `false`.
- **Give the feed `SUPERSEDES`.** Without it, an older run that a call resumes late, or a retry of its rejected records, writes its older rows over newer ones, and no later run writes the newer ones again.
- **Run the whole table now and then**, such as once a night, with `whole: true`. Only that sees a row that the table deleted, one that left the `.filter`, a change that doesn't move the time, a new row whose time is null, and a row that an earlier run rejected before its rule was mended. The next run goes on from it.
- **Raise the feed's `VERSION`** with a change of the table, the key, the filter, or `input`. The next run then reads the whole table. It also does when the feed has no done run in the tenant, as after a `forget_runs`.
- **Give each table, and each filter, a feed of its own.** All done runs of the feed's `NAME` in the tenant count, whatever its fields.

A source of your own can do the same. When its `Source::continues` is `true`, a new run starts from the last cursor of the last done run, which suits a source that only grows, such as a log. `Source::after_run` changes that cursor.

## Changing records

A feed changes a record in two places:

- `input(&Record)` turns each record into the JSON of its input. Rename, combine, and clean values there. The staging keeps the record as the source gave it, so the audit trail has the raw record.
- `source.map(|record| ..)` changes each record before the run stages it, so the staging keeps the changed record. The feed's source is then a `Mapped<Csv>`, whatever the function. The cursor stays the source's own, so `map` can't change where a resume starts.

```rust
use redhaven_conveyance::{Csv, Mapped, Source};

fn source(&self) -> Mapped<Csv> {
    Csv::file("storage/app/imports/customers.csv").map(|record| {
        let email = record.get("Email").unwrap_or_default().trim().to_lowercase();
        record.with("Email", email)
    })
}
```

`record.with(name, value)` replaces a value, or adds one, and `record.values()` gives each name and value. Give `map` the same result for the same record: a resume reads the records after its checkpoint again. A record that the feed rejects goes to the quarantine from its input's rules or its `check_batch`, not from `map`.

## Checking a batch

`check_batch` gets the valid inputs of one batch before `write`, so one query can check all of them, such as a lookup of their related models. It returns one result for each row, in order. An `Ok` row goes to `write`, as it is or with a field that the check filled in. An `Err` row goes to the quarantine, with its errors.

```rust
use laravel::validation::InvalidInput;

async fn check_batch(
    &self,
    rows: Vec<OrderInput>,
    batch: &Batch,
) -> laravel::Result<Vec<Result<OrderInput, InvalidInput>>> {
    let numbers: Vec<_> = rows.iter().map(|row| row.customer.clone()).collect();
    let known: Vec<(String, i64)> = db::table("customers")
        .select(["number", "id"])
        .filter(col("tenant_id").eq(batch.tenant().unwrap_or_default()) & col("number").is_in(&numbers))
        .get()
        .await?;
    let known: HashMap<_, _> = known.into_iter().collect();
    Ok(rows
        .into_iter()
        .map(|mut row| match known.get(&row.customer) {
            Some(id) => {
                row.customer_id = Some(*id);
                Ok(row)
            }
            None => Err(InvalidInput::new().with("customer", "no customer has the number")),
        })
        .collect())
}
```

It runs in the transaction of `write`, after the run moves its checkpoint, so a check that fails moves nothing, and a worker that finds the checkpoint moved checks nothing. A check that returns more or fewer results than rows stops the run with `Error::UnevenCheck`. By default, each row is `Ok` as it is.

## Stopping on bad input

By default, a run puts each rejected record in the quarantine and goes to its end, also when it rejects all of them. A feed can stop a run of a bad file instead:

```rust
use redhaven_conveyance::Run;

const REQUIRES: &'static [&'static str] = &["Customer ID", "Email"];

fn tolerates(&self, run: &Run) -> bool {
    run.rejected() <= 10 || run.rejected() * 20 <= run.read()
}
```

`REQUIRES` names the columns that the source must have. A run whose first batch has no record with one of them fails with `MissingColumns`, which names the columns that are missing. Nothing is staged, written, or rejected. So it stops a file with a renamed column, and a CSV with the wrong delimiter. Fix the feed, then resume the run, or start a new run of the right file. A source without records passes.

`tolerates` gets the counts of the run so far, after each batch and before `finish`, once the run rejected a record. This one stops a run that rejected more than 10 records and more than 5% of those it read. The run then fails with `TooManyRejected`, and `finish` doesn't run.

- The batches that the run committed stay, with the valid rows of the last one. Nothing is undone.
- The rejected records are in the quarantine, with their errors.
- A resume, such as a retry of the queued job, asks again first. So it applies nothing until the feed tolerates the counts. Then the run goes on after the last batch.
- Many bad records at the start of a source stop a run that would have had few at its end. Allow a number of them first, as the `10` here does.

Such a run is `failed`, so no cleanup deletes its records. [Cancel](#cancelling-a-run) it once a new run of the right file replaces it.

## Deleting what the source no longer has

`finish` runs once for a run, in the transaction that marks it done. A sync deletes there the rows that no batch of the run wrote: `write` stamps each row with `batch.run()`, and `finish` deletes the feed's rows with another stamp. Give such a feed `SUPERSEDES` too, as [the next section](#one-run-takes-over-from-the-older-ones) says.

```rust
const SUPERSEDES: bool = true;

async fn finish(&self, run: &Run) -> laravel::Result<()> {
    if run.rejected() > 0 || run.read() == 0 {
        return Ok(());
    }
    db::table("customers")
        .filter(col("tenant_id").eq(run.tenant().unwrap_or_default()) & col("run_id").ne(run.id()))
        .delete()
        .await?;
    Ok(())
}
```

A record in the quarantine wrote no row, so the delete would delete its row too. And an empty source would delete each row. So the example skips the delete after a run that rejected a record, or read none. A run that reads [only what changed](#syncing-only-what-changed) must skip it too. A `finish` that fails rolls back, the run stays undone, and a resume runs `finish` again.

## One run takes over from the older ones

By default, each run of a feed goes to its end, whatever other runs of the feed do. So a run that failed, and that a late retry resumes after a newer run is done, writes its older rows over the newer ones. When its `finish` deletes what it didn't write, it deletes the rows of the newer run. A feed whose runs each read the whole of one source refuses that:

```rust
const SUPERSEDES: bool = true;
```

The first `resume` of a run then marks each older run of the feed in its tenant that isn't done as `superseded`. It waits for a step of an older run that is in progress. From then on, the older run writes nothing, and each `resume` of it returns `Superseded`. A run that waits for its first `resume` takes over from none. A run is older when its `start` came first, by the application's clock. The batches that an older run committed stay, until the newer run writes or deletes their rows.

- All runs of the feed's `NAME` in a tenant count, whatever the feed's fields, such as the path of its file. So leave it `false`, the default, for a feed that imports many files, each in a run of its own.
- The newer run takes over for good, also when it then fails. Resume it, or start a new run.
- A queued job of a superseded run fails with `Superseded` at each of its tries.
- Call `resume` outside a transaction. Inside one, the other runs don't see the take-over until it commits.
- While a deploy goes on, a worker with Conveyance 0.5.0 or earlier doesn't know the state, and can resume a superseded run. Set `SUPERSEDES` once each worker has 0.5.1.

## Retrying rejected records

A record that its input or `check_batch` rejected is in the quarantine. `rejected` lists those of a run, with their errors, by pages of 50. Give it 0 first, then the number of the last record of the page before:

```rust
for row in redhaven_conveyance::rejected::<ImportCustomers>(run, 0).await? {
    println!("{}: {:?} {}", row.number, row.record.get("Email"), row.errors);
}
```

Once you mended what rejected them, such as a rule that was too strict or a customer that was missing, `retry_rejected` tries them again with the feed's code of now:

```rust
let report = redhaven_conveyance::retry_rejected(&feed, run).await?;
println!("{} written, {} still rejected", report.written, report.rejected);
```

It reads the quarantine, and not the source, so the file can be gone. Each record goes through `input`, the input's rules, and `check_batch`. A valid one goes to `write`, with the ID of its run, and leaves the quarantine. Another one stays, with its errors of now. Each batch commits with the run's counts, so a retry that stops goes on at the next call, and two at the same time write each record once.

**A retry writes last.** Its records are older than those that the run, or a later run, wrote. When a key is in the source twice, or in a later file, the retry writes the older values over the newer ones. When you still have the source, and it can have a key twice, start a new run instead.

- Only a done run retries. Another one fails with `NotDone`: resume it to its end first. A run that `tolerates` stopped isn't done, so start a new run of its source.
- For a feed with `SUPERSEDES`, only the newest run retries. An older one fails with `Superseded`, and writes nothing.
- It calls no `after_batch`, `tolerates`, or `finish`, and emits no event.
- The values of a record can't be changed. Map a wrong value in the feed's `input`, or mend the source and start a new run.
- A `prune_quarantine` deletes the records, and nothing is left to retry.

## Cancelling a run

`cancel::<F>(run)` ends a run for good, such as an import of the wrong file, or a failed run that no one will resume:

```rust
use redhaven_conveyance::State;

let status = redhaven_conveyance::cancel::<ImportCustomers>(run).await?;
if status.state == State::Done {
    println!("the run was already done");
}
```

It returns the run's `Status`, whose state is `Cancelled`. A run that was done or superseded before the call stays as it was. A worker that has the run in progress commits the step that it is in, which `cancel` waits for, and no later one. Then each `resume` of the run, such as that of its queued job, applies nothing and returns `Cancelled`.

A cancel undoes nothing. The batches that the run committed stay in the application's tables, and the feed's `finish` never runs. The run keeps its row, its staging, and its quarantine, until [a cleanup](#cleaning-up-old-runs). A run of another tenant or feed is `Error::UnknownRun`, a 404.

While a deploy goes on, a worker with Conveyance 0.5.1 or earlier doesn't know the state, and can resume a cancelled run. Cancel runs once each worker has 0.5.2.

## The audit trail and the quarantine

The run's row in `conveyance_runs` is its audit trail: its feed, status, counts, attempts, last error, and the times it started and ended. Its staged records stay in `conveyance_staging`, by their number, until a `prune`, or until the run is done, for a feed whose `KEEPS_STAGING` is `false`. Each rejected record is in `conveyance_quarantine`, with its number, its fields, and the errors of its input or its batch check, by field. A ragged record or a value of the wrong type gets an error of its own, under `record` or its field.

Each table has `tenant_id`, which holds the run's tenant, and is empty for a run of no tenant. Read them with a filter on it.

## Cleaning up old runs

Nothing deletes an old run by itself, and its staging and its quarantine hold the values of its source, such as the emails of customers. Three functions delete them, for the runs of a feed in the work's tenant that ended at least some time ago:

| Function | Deletes | Returns |
| --- | --- | --- |
| `prune(&feed, older_than)` | The staged records. | How many records it deleted. |
| `prune_quarantine::<F>(older_than)` | The rejected records, with their errors. | How many records it deleted. |
| `forget_runs::<F>(older_than)` | The whole run: its row, its staging, and its quarantine. | How many runs it deleted. |

Call them from the application's schedule, in each tenant:

```rust
use std::time::Duration;

const DAY: Duration = Duration::from_hours(24);

redhaven_conveyance::prune(&feed, 7 * DAY).await?;
redhaven_conveyance::prune_quarantine::<ImportCustomers>(30 * DAY).await?;
redhaven_conveyance::forget_runs::<ImportCustomers>(365 * DAY).await?;
```

A run ended when it is done, superseded, or cancelled. Each other run can go on, so it keeps everything. A failed run that no one resumes keeps its records for good, so [cancel](#cancelling-a-run) it. `runs` finds such runs, with `RunsQuery::default().state(State::Failed).unchanged_for(30 * DAY)`.

What they delete is gone for good. They delete in short statements, and a call that stops leaves the rest to the next one. The rows that `write` wrote stay. A `resume` of a forgotten run is `Error::UnknownRun`. A feed that syncs [only what changed](#syncing-only-what-changed) reads its whole table again once its last done run is forgotten.

A feed that needs no audit trail of its records sets `const KEEPS_STAGING: bool = false;`. Then the resume that ends a run deletes the run's staging, a batch at a time. A resume of a done run deletes what is left, as after a stop. The run's row and its quarantine stay. A superseded or cancelled run keeps its staging until a `prune`.

## Watching a run

An application watches a run in eight ways: its status, the list of its feed's runs, the routes of both, its quarantine, its traces, its metrics, its feed's `after_batch`, and its feed's `finish`.

`status::<F>(run)` reads the run's row in the work's tenant, and returns its `Status`, or `None` for a run of another tenant, another feed, or an unknown ID. It reads the tenant as `resume` does, before any SQL. It writes nothing, takes no lock, and never claims or resumes the run, so a request can poll a run that a queued job resumes:

```rust
use redhaven_conveyance::State;

let Some(status) = redhaven_conveyance::status::<ImportCustomers>(run).await? else {
    return Err(laravel::abort(404));
};
match status.state {
    State::Done => println!("{} written, {} in the quarantine", status.report.written, status.report.rejected),
    State::Failed => println!("stopped at {} of {}: {:?}", status.report.written + status.report.rejected, status.report.read, status.error),
    _ => println!("{} records read", status.report.read),
}
```

A `Status` has the run's `state`, the `Report` of its committed batches, its attempts, its last error, and the times it started, last changed, and was done. A done run has the counts of the report that `resume` returned. `State::Running` is a run that an attempt claimed: it still runs, or its worker stopped without an error, as in a crash. `State::Failed` is a run whose last attempt stopped with an error, which `error` holds. `State::Superseded` is a run that a newer one took over from, and `State::Cancelled` one that a `cancel` ended. The error can quote the values of a record, which are tenant data, so show it only to those who may see the tenant's records.

`runs::<F>(query)` lists the runs of the feed in the work's tenant, newest first, by pages of 50. Each run is its `Status`, whose `report.run` is the run's ID. It reads the tenant as `status` does, and writes nothing. A `RunsQuery` filters by the `State`, and by the time since the run last changed. Both together find the runs whose worker crashed:

```rust
use std::time::Duration;

use redhaven_conveyance::{RunsQuery, State};

let crashed = RunsQuery::default().state(State::Running).unchanged_for(Duration::from_hours(1));
let page = redhaven_conveyance::runs::<ImportCustomers>(crashed.clone()).await?;
if let Some(next) = page.next {
    let second = redhaven_conveyance::runs::<ImportCustomers>(crashed.after(next)).await?;
    println!("{} more", second.runs.len());
}
```

`next` is where the next page starts, and `None` on the last page. A run that starts between two pages moves no other run. A text that isn't the `next` of a page is a 422.

The quarantine holds each record that the run rejected, with its errors, in `conveyance_quarantine`, as [the audit trail and the quarantine](#the-audit-trail-and-the-quarantine) says. `rejected::<F>(run, after)` [lists it](#retrying-rejected-records).

Each `resume` is a `tracing` span, `conveyance.run`, with the run's `feed`, `run`, and `tenant`. At its end, the span has the run's `attempt`, `read`, `written`, `rejected`, and `status`: `done`, or `failed` with `otel.status_code` set to `error`. In it, the run emits an event for each committed batch, `conveyance.batch`, with the number of its first record and its counts; one for each record that went to the quarantine, `conveyance.quarantine`, at the `debug` level, with its number and the names of the fields with errors; one for the end of the run, `conveyance.done`; and one when the call goes on after a failed attempt, `conveyance.retry`, or after an attempt that never ended the run, as in a crash, `conveyance.resume`. When the database cancels a transaction of the run, as in a deadlock, and the run does it again, it emits `conveyance.cancelled`, with the checkpoint and the number of the retry. A batch that ran twice still has one `conveyance.batch`. An `after_batch` that fails is `conveyance.after_batch_failed`, at the `warn` level, with the feed, the run, the tenant, and the number of the batch's first record. No span or event holds a value of a record or an error's message, since both can quote tenant data. The doc of `resume` lists each field.

Laravel for Rust sets up `tracing` itself, and its `opentelemetry` feature exports the spans, as its [tracing guide](https://laravel.com/rust/docs/tracing) says. Conveyance depends on no OpenTelemetry crate. The span of a run is a child of the span around it, such as the queued job's, and the framework's spans of the run's queries are its children. Laravel exports each span with its fields, so the totals of a run reach OpenTelemetry on the span. It exports the events of the application's own code, but not those of a crate from crates.io, such as Conveyance's: they go to the application's log channels, and not to OpenTelemetry. A subscriber of the application's own with a `tracing-opentelemetry` layer, in place of Laravel's exporter, gets them too.

The metrics of the runs are counters on events of `tracing`, `conveyance.count`, in the form that the `MetricsLayer` of `tracing-opentelemetry` reads. They are at the `trace` level, so a log channel shows them only at that level. Laravel exports no metrics, so the application adds the layer, with an exporter of its own. The versions are those that `laravel-rust` 0.7 uses:

```toml
opentelemetry-otlp = { version = "0.33", default-features = false, features = ["http-proto", "metrics", "reqwest-blocking-client"] }
opentelemetry_sdk = "0.33"
tracing-opentelemetry = "0.34"
tracing-subscriber = "0.3"
```

```rust
use std::process::ExitCode;
use std::sync::OnceLock;

use opentelemetry_otlp::MetricExporter;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use tracing_opentelemetry::MetricsLayer;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::{LevelFilter, Targets};

static METRICS: OnceLock<SdkMeterProvider> = OnceLock::new();

fn main() -> ExitCode {
    let code = app::configure()
        .with_logging(|logging, _| {
            let exporter = MetricExporter::builder().with_http().build();
            let exporter = exporter.expect("the OTEL_* variables are valid");
            let metrics = SdkMeterProvider::builder().with_periodic_exporter(exporter).build();
            let conveyance = Targets::new().with_target("redhaven_conveyance", LevelFilter::TRACE);
            logging.layer(MetricsLayer::new(metrics.clone()).with_filter(conveyance));
            let _ = METRICS.set(metrics);
        })
        .run();
    if let Some(metrics) = METRICS.get() {
        let _ = metrics.shutdown();
    }
    code
}
```

The filter needs the `trace` level: a higher one drops each count. The `shutdown` sends the last counts, which a command that ends before the next export would lose. The exporter reads the `OTEL_*` variables of the process. Laravel loads `.env` later, so a variable that only `.env` has needs a call of its own, such as `.with_endpoint(..)`.

| Metric | Counts |
| --- | --- |
| `conveyance.records.read` | The records that a run read from its source, and staged. |
| `conveyance.records.written` | The valid records of the committed batches. |
| `conveyance.records.rejected` | The records that the committed batches put in the quarantine. |
| `conveyance.runs.done` | The runs that ended. |
| `conveyance.runs.retried` | The times that a call went on with a run whose last attempt failed. |
| `conveyance.runs.resumed` | The times that a call went on with a run that an attempt never ended, as after a crash. |
| `conveyance.attempts.failed` | The calls of `resume` that failed, not the runs. A run that fails twice and is then done counts twice here, and once in `conveyance.runs.done`. |

Each has one label, `feed`, the feed's `NAME`. None has the run or the tenant, since each run and each tenant would be a series of its own, and a tenant's ID is tenant data. A count follows its commit, so a batch that the database cancelled, or that an earlier attempt committed, counts once, and a resume of a done run counts nothing. A worker that crashes right after a commit leaves that batch out. The counts of `status` are the exact ones.

`StatusRoute` has the routes of the status and of the list, for an application that watches runs from its frontend or another service. It is a service provider, and off until the application adds it, with a prefix and the middleware that authorizes it:

```rust
use redhaven_conveyance::StatusRoute;

Application::configure().with_providers(|providers| {
    providers.add(StatusRoute::<ImportCustomers>::at("/imports", ensure_admin));
})
```

It registers `GET {prefix}/runs/{run}` and `GET {prefix}/runs` in the `api` group, so `/api/imports/runs/{run}` and `/api/imports/runs`. An application can't have a route of its own at the same path: it doesn't start then. Nothing in Conveyance says who may read runs: the tenant says whose runs a request reads, and the application's middleware says whether it may. The controller of one run, `show_status::<F>`, calls `status` and answers with its JSON, or a 404 for no run. An application can register `show_status::<F>` in its own routes instead, with a parameter `{run}`. The JSON leaves the error out, since it can quote a record:

```json
{"status": "failed", "run": "019b4f3e-7a10-7c3e-9d2a-5b6c7d8e9f01", "read": 6, "written": 2, "rejected": 2, "attempts": 1, "started_at": "2026-12-21T09:30:00Z", "updated_at": "2026-12-21T09:30:02Z", "finished_at": null}
```

The controller of the list, `show_runs::<F>`, answers with `{"runs": [...], "next": "..."}`. Each run is the JSON above, and `next` is `null` on the last page. The URL takes `state`, such as `failed`, `unchanged_for`, in whole seconds, and `after`, the `next` of the page before. A value that it can't read is a 422: `GET /api/imports/runs?state=running&unchanged_for=3600`.

`Feed::after_batch` runs after each batch commits, outside its transaction. A feed that pushes its progress, such as to a websocket, does it there. It gets the `Batch` and its `BatchCounts`: the batch's records, written, and rejected, and the `Run` with its counts so far. It gets no record:

```rust
async fn after_batch(&self, batch: &Batch, counts: &BatchCounts) -> laravel::Result<()> {
    let run = counts.run();
    self.progress.push(batch.run(), run.written(), run.rejected()).await
}
```

It runs in the run's tenant, and at most once for a batch. A crash between the commit and the call skips it, and no resume makes up for it, so `status` and `finish` are the source of truth. Its failure stops nothing: the run goes on, and emits an event without the error. A panic isn't caught, and ends the call of `resume`. The run waits for each call, so a slow one slows the run: queue slow work. The call of the last batch comes before the same worker's `finish`. With two workers of one run, calls can come out of order, and after `finish`. A run inside a transaction of the caller calls it for no batch, since none is committed yet.

`Feed::finish` runs once, at the end of the run, in the transaction that marks it done, with the run's counts in its `Run`. A feed that tells the application of the end, such as with an event or a notification, does it there. It runs only when the run is done, so a `finish` that fails rolls the end back, and a resume runs it again.

## Tenants

Conveyance reads where the work is with `redhaven_tenant_contract::current()`, before any SQL. The [crate docs](src/lib.rs) give the whole rule. In short:

- Without a tenancy package, work in a tenant has the tenant's runs, and all other work has the runs of no tenant.
- With a tenancy package, a feed has the tenant's runs in a tenant. A feed with `const CENTRAL: bool = true` belongs to the platform, and runs only in central.
- Work in no tenant and not in central fails with `Error::Outside`. A task from `tokio::spawn` or `laravel::task::spawn` starts there, and so does a queued job on a worker. Give the job its tenant, with the `middleware` of `resume_job!` and Tenantry's `in_tenant`.
- A run of another tenant is `Error::UnknownRun`, a 404.

Conveyance names its three tables with `tenant_table!`, so the tenancy package deletes a tenant's runs, staging, and quarantine with the tenant. Conveyance never enters a scope itself.

A tenancy package doesn't know of the runs on another connection, from `laravel::db::using_connection`. `forget_tenant()` deletes every row that Conveyance holds of the work's tenant on the work's connection: its runs, its staged records, and its quarantine, of each feed. Call it on each such connection, in the tenant, before you delete the tenant:

```rust
redhaven_tenantry::run(tenant, || {
    db::using_connection("warehouse", redhaven_conveyance::forget_tenant())
})
.await?;
redhaven_tenantry::tenants::delete(tenant).await?;
```

The rows are gone for good. The rows of the other tenants, the rows of no tenant, and the rows that `write` wrote stay. A run in progress ends with `Error::UnknownRun`, so stop the tenant's imports first. In central or outside a tenant, it fails with `NoTenant`, before any SQL.

The rows that `write` writes are the application's. A model's `upsert` runs no hooks, so with one database for all tenants, `write` sets the tenant column itself, from `Batch::tenant`.

## Testing

Test a feed as any other code of the application. `run` returns when the run is done, so a test asserts on the rows right after it. A test of a request fakes the queue, then runs a clone of the job. So give the job `#[derive(Clone)]`, in the long form of `resume_job!`:

```rust
let queue = laravel::queue::fake();
app.post("/api/imports").json(json!({ "file": "customers.csv" })).await.assert_status(202);
for job in queue.pushed::<ResumeImport>() {
    app.job(job.job().clone()).await.assert_succeeded();
}
```

A test without the tenancy package passes work that fails in production, such as work outside a tenant. So test a feed's work in tenants in a test that uses the tenancy package.

### Conveyance's own tests

`cargo test` runs them on SQLite. `CONVEYANCE_TEST_DATABASE` names a PostgreSQL, MySQL, or MariaDB database instead. [`CONTRIBUTING.md`](CONTRIBUTING.md) says how to start each server.

- `tests/run.rs`: a run's counts, rows, and quarantine, each batch size, and an outage at each statement.
- `tests/production.rs`: eight workers resume one run at the same time, in the `production` environment.
- `tests/tenants.rs` and `tests/no_tenancy.rs`: each scope, with a tenancy package and without one.
- `tests/run_model.rs`: a Stateright model of a run, with crashes and errors at each step.
- `tests/traces.rs`: the spans, events, and counters of a run, read with a layer of the test's own.
- `tests/route.rs`: the routes of a run's status and of the list of runs, their middleware, and the shape of their JSON.
- `tests/oracle/`: random imports in five scopes, from a CSV text or a table, with outages, on the test database.
- `with-tenantry/`: Conveyance with Tenantry.
- `readme/`: the Rust examples of this README, compiled and run.
- `prototypes/`: the trait and the builder of `docs/design.md`, on one CSV.

## Limits

- A source that changes before the checkpoint passes, if the change keeps what the cursor checks. A tool that writes a local file, or a file on an SFTP server, with the same length, and sets its old time again, passes. So does a change with the same length, in the same tick of the file system's clock as the run's first read, in three cases: the clock's tick is longer than the wait of the first read, such as the 2 seconds of a FAT file system, the clock is more than a day behind the application's, or a network file system shows a time from its cache. A run that Conveyance 0.2.7 started checks what its cursor has: no `ETag`, and only the length of a text or bytes in memory. Its next cursor has the rest. Keep a source unchanged until its run is done.
- The first read of an `Xlsx` resume parses the sheet from its first row up to the checkpoint, since a workbook has no index of its rows. It makes no text of the values that it skips, but it unpacks and parses each cell. So a resume after a crash near the end of a large sheet parses the sheet once before its first batch: about half a second for 200,000 rows of 10 cells, in a release build. A resume of an `Xlsx` holds the open file, and the workbook's shared texts in memory, until it ends. It holds no thread between its reads.
- An `Xlsx` value is the value that the file stores. Conveyance calculates no formula, so a formula's value is what the program that saved the file calculated, or nothing. A formula can name other sheets, other files, and the current time, and only a spreadsheet program has all of its functions. A date, a time, or a duration has whole milliseconds, as Excel does.
- The first read of a `Parquet` resume passes over the pages of its row group before the checkpoint. It decodes none of their values. It reads the header of each page, since it reads no page index. It decompresses the page that holds the checkpoint. In a column with a list or a map, it also decompresses each page before that one, to count the rows, unless the page is a data page of version 2. A resume of a `Parquet` holds the open file until it ends. It holds no thread between its reads.
- A `Parquet` timestamp has no name of a zone, since the type of a Parquet column has none. An `INT96` timestamp loses its digits after the milliseconds.
- A read-through disk with a local primary, and without promotion, copies the whole file at each resume when only its fallback has the file.
- A bucket that sends no `ETag` leaves only the length and the time of last change of its file, in whole seconds, to check. S3 and Laravel Cloud send one.
- A test fakes a disk with `laravel::storage::fake("s3")`, before the application resolves a disk, and puts the file on it.
- A file on an SFTP server that changes in place during a read shows its new time only at the next read. So the records of that one read can mix the two contents, and a change during the last read of a run passes. A server that replaces the file by a rename has no such mix. The first read of a file that changed in the last day waits for 1.1 seconds, since the time of last change is in whole seconds, as SFTP version 3 reports it.
- The client of an SFTP server asks for some bytes ahead of each read, so a read takes up to a few hundred KiB more than its records. The first read of an `Xlsx` resume asks the server for the sheet up to the checkpoint, and opening a workbook asks for its parts more than once: some times the size of the file. The first read of a `Parquet` resume asks for the footer, and for the row group of the checkpoint. Each later read goes on from the last.
- An SFTP login answers one prompt, with the password. A server that asks for more, such as a one-time code, stops the run. An SSH agent needs a Unix socket, so on Windows its login stops the run. Conveyance checks no host certificate: a host with only a `@cert-authority` line in the `known_hosts` file stops the run.
- A `Table` without `changed_at` reads in the order of its key, once. So a row that changes after the run read it, or a new row with a key before the cursor, waits for the next run. A key of texts is in the order of the column's collation, the same in each read.
- A `Table` with `changed_at` sees a change by the row's time. These changes wait for the next run: one in the second pass, one that doesn't move the time, one in the same tick of the column as the latest time at the start or at the end of the first pass, and one of a transaction that commits, or that reaches a read replica, after the run read past its time. A SQLite time is a text, and a text of another format sorts elsewhere, so give each the same format.
- A `Table` with `changed_since_last_run` starts no later than the last run did, on the clock of UTC, so a time in the future, such as `9999-12-31`, doesn't hold the next runs. In a column of a local time behind UTC, such a row hides the changes of the hours between the two. A column of integers, or of texts that aren't timestamps, has no such check. It takes only an overlap of `Duration::ZERO`, so give such a table more whole runs.
- `Table::on` reads its named connection whatever the work's tenant, and `Table::new` reads the work's default connection. With one database for all tenants, it reads the rows of each tenant that the table holds, unless the feed's `source` gives it a `.filter` on the tenant's column. `source` runs in the work's tenant, so it can take the tenant from the tenancy package. Conveyance adds no such filter itself.
- A resume of a `Table` with a `.filter` reads on with the filter that the feed gives then. A row before the checkpoint that only the new filter takes isn't in the run. Change the feed's `VERSION` with its filter, and keep a value such as the start of a period the same for the whole run. A row that leaves the filter isn't read again, so what an earlier run wrote of it stays, unless the feed's `finish` deletes what the run didn't write.
- A `Rest` resume holds one page in memory: the whole response at its fetch, and then the page's records that no batch read yet. Ask the API for smaller pages where a page doesn't fit in memory.
- A `Rest` page number of an API whose records move between pages, such as one that sorts new records first, loses records, or reads them twice. Use a cursor where the API has one. `.total(pointer)` stops the run at a page whose API counts more or fewer records than before, also when the change moved no record between pages. A change that keeps the total passes, such as one record added and one removed between two pages, or a new order. So does each change of an API that gives no total. For such an API, sort by a key that never changes, such as the ID, and run again after records were deleted.
- A `Rest` request can't have a parameter in its `query` that a next page changes, since the client can't remove it from the request. That is the parameter of `.page_number` or `.page_cursor`, which fails the first read, or one that a `Link` URL changes, which fails the read of that page. The error names the parameter. Give it in the request's URL.
- A `Rest` checkpoint holds the next page's URL or cursor, as the API sent it.
- A read of a file on an SFTP server connects again once, when its open of the file fails on the connection of an earlier read. A request that fails after the open, such as when the connection drops in the middle of a read, stops the run. The application's job retries the resume.
- A `Csv` record is text. `Record::number` reads an integer or a decimal, and doesn't guess the format of `1,200` or `$12`. `Record::number_in` reads such a value in the format that you name, with its thousands in groups of three. Map any other value in `input` yourself, such as `1,20,000`, `12%`, or a column of several currencies.
- A batch can hold two records of one key. One upsert of both fails on PostgreSQL with "ON CONFLICT DO UPDATE command cannot affect row a second time". Give the feed a `key`, as the example does, and `write` gets the last record of each key. Across batches, the later batch wins.
- Two runs of a feed without `SUPERSEDES` don't know of each other. An older run that ends last leaves its older rows, and its `finish` can delete the rows of the newer run. Two feeds that write the same rows have no such guard.
- Two runs that write the same rows at the same time can deadlock, except on SQLite. The database cancels the transaction of one, and that run does its batch again, up to 9 times in a row. After that, its attempt fails, and the next resume goes on from its checkpoint. So does a wait for a lock that times out, and a deadlock inside a transaction of the caller of `resume`. A `write` that writes its rows in the order of their key deadlocks less.
- When the connection drops during a statement outside a transaction, the framework runs the statement once more, also when the database had done it. So a run's `attempts` can count one attempt twice, and `start` can fail with a unique violation and leave a run that read nothing. No batch is written twice: a batch is a transaction, and the framework runs no statement of a transaction again.
- Each run's staged records stay in `conveyance_staging` after the run is done, until a `prune`, unless the feed's `KEEPS_STAGING` is `false`. A superseded or cancelled run keeps them until a `prune` in each case. Its records in `conveyance_quarantine` stay until a `prune_quarantine`, and its row until a `forget_runs`.
- `resume` of a run whose feed changed its `Input` or its `write` applies the rest of the source with the new code, unless the feed declares a `VERSION`, and the change raised it. Conveyance can't see a change of the code by itself. The earlier batches keep what the old code wrote. A run that `resume` refused for its version keeps its staging, as each run that isn't done does.
- `laravel::db::using_connection` to another database inside a tenant writes the runs there. The tenancy package deletes a tenant's rows on the application's connection, or with the tenant's database. So the rows on the other database stay until the application calls `forget_tenant` there, in the tenant. Conveyance can't find the connections by itself, and a tenant that is already deleted is no tenant to call it in: delete the rows of its `tenant_id` yourself.

### Limits by design

These limits stay. Each one says why, and what the application does about it.

- **The order of a source.** A source reads each page apart, and the run keeps only its cursor. So a source whose order changes between reads, such as a query without `order_by`, gives some records twice and others never. A run can't see it: a record read twice looks like two records, and a record never read leaves no trace. Order a query by a unique column, and read the rows after the last key, as `Table` does. Test a source of your own as the docs of `Source` show.
- **The locks of a batch.** A run applies one batch in one transaction, so that the batch is written whole or not at all. The rows that `write` wrote stay locked until the transaction commits. So a large `batch_size` holds them longer. The run validates the records before the transaction, which holds only the feed's `check_batch` and `write` and Conveyance's own writes. Return a smaller `batch_size` when other work waits for those rows, and send no request to another service in `check_batch` or `write`.

### Framework limits

Conveyance can't close these gaps. Each one needs a change in the framework.

| What is missing in the framework | Result |
| --- | --- |
| A `database` feature that compiles without a driver. | Conveyance alone builds only with one of its driver features. In an application, the application's `laravel-rust` gives the driver. |
| A public way to write and register a job for any type, and a hook around every job. | No `Resume<F>` job. `#[derive(Queueable)]` and `#[job]` refuse a generic type. An `impl` by hand needs `Queueable`'s methods `__store`, `__assemble`, and `__restore`, and a worker finds only a job that a `laravel::queue::__Registration` names, each of one concrete type. All four are outside the framework's public API. So `resume_job!` writes a job for one feed in the application's crate. Its middleware is the application's, such as the tenancy package's. |
| A `#[job]` that reads a method that another crate's `macro_rules!` passes on to it. The method's local names don't resolve across the two crates' hygiene. | `resume_job!` writes the job's methods itself, and takes what each one gives: `middleware`, `unique_id`, `debounce_id`, and `failed`. None gets the framework's `Attempt` or a service. A job that needs one is written by hand, with `#[job]`, and its `handle` calls `resume`. |
| A context value that belongs to one task. | A spawned task starts outside the tenant. `clippy.toml` bans each spawn in Conveyance's code. |
| Model hooks on `upsert`. | `write` sets the tenant column itself, from `Batch::tenant`. |
| A public, generic upsert of a model. The framework's `__query::<M>()` is outside its public API. | No builder that upserts a model for you. A feed's `write` names its table, as `docs/design.md` says. |
| A way to remove a statement hook from `db::manager().before_executing`. | Conveyance's tests turn their outage hooks off with a flag. No user of the crate sees it. |
