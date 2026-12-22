# The Conveyance showcase

An application that imports the customers of a CRM's CSV export with Conveyance. A request starts a run, and a queued job of the application resumes it. Each run keeps its audit trail, and the records that its input rejects go to the quarantine.

It has no tenancy package, so each run is a run of no tenant. `with-tenantry/` holds the tests of the same feed with Tenantry, in tenants.

## Run it

```sh
cp .env.example .env
cargo run -- migrate
cargo run -- customers:import storage/imports/customers.csv
```

The command prints `Run …: 6 records, 3 written, 3 in the quarantine.`. To start a run over HTTP, run the server and a queue worker. The status of a run needs the token of `IMPORTS_TOKEN` in `.env`:

```sh
cargo run -- serve
cargo run -- queue:work
curl -X POST localhost:8000/api/imports -H 'Content-Type: application/json' -d '{"file":"customers.csv"}'
curl localhost:8000/api/imports/runs/<run> -H 'Authorization: Bearer change-me'
curl localhost:8000/api/imports/<run>/quarantine
```

`http://localhost:8000/imports` is a dashboard of the runs: each run's state, counts, attempts, and times, with a filter by state. The page holds no run, so it needs no token. It asks for the token of `IMPORTS_TOKEN`, keeps it only until the page closes, and reads `GET /api/imports/runs` with it. The filter "Maybe stuck" shows the running runs that nothing changed for 10 minutes, as after a crash.

## Test it

```sh
cargo test
```

The tests run on SQLite. `CONVEYANCE_TEST_DATABASE` names another database, as for Conveyance's own tests.

## The feature map

| Feature of Conveyance | Where it is |
| --- | --- |
| A feed: a struct and `impl Feed` | `src/feeds.rs`, `ImportCustomers` |
| A CSV file as the source, with `Csv::file` | `src/feeds.rs`, `source` |
| The JSON of each record's input, with `Record::text` and `Record::number` | `src/feeds.rs`, `input` |
| A `#[laravel::input]` struct whose rules validate each record | `src/feeds.rs`, `CustomerInput` |
| The write of a batch: an upsert, where the last record of a key wins | `src/feeds.rs`, `write` |
| The tenant column, from `Batch::tenant` | `src/feeds.rs`, `write` |
| The batch size | `src/feeds.rs`, `batch_size` |
| The three tables, from `create_tables!` | `database/migrations/2026_12_19_000000_create_conveyance_tables.rs` |
| The version of the feed, which refuses a run that other code started | `src/feeds.rs`, `VERSION` |
| The column of the version, from `add_version!` | `database/migrations/2026_12_22_000000_add_version_to_conveyance_runs.rs` |
| `start`, then the queued job of `resume_job!`, which calls `resume` | `src/http/mod.rs`, `start`, and `src/jobs/mod.rs`, `ResumeImport` |
| `run` in a command, and its `Report` | `src/console/mod.rs` |
| The status of a run, at the route of `StatusRoute` | `src/app.rs`, `with_providers` |
| The middleware that authorizes the route | `src/http/mod.rs`, `ensure_imports_token` |
| A dashboard of the runs, from the list of `StatusRoute` | `src/http/mod.rs`, `dashboard`, and `src/http/dashboard.html` |
| The quarantine, with each record's errors | `src/http/mod.rs`, `quarantine` |
| A run that a test drives: the faked queue, then the job | `tests/imports.rs` |
