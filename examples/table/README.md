# Customers from a legacy database

Syncs the active customers of the table `kunden` of another database into the table `customers`. `legacy:seed` makes that database, in `database/legacy.sqlite`:

```sh
cp .env.example .env
cargo run -- migrate
cargo run -- legacy:seed
cargo run -- customers:sync
```

It prints `3 customers, 2 written, 1 rejected.`: one has no valid email, and the filter leaves out the inactive one.

For a real database, set `LEGACY_DATABASE_URL` to PostgreSQL, MySQL, MariaDB, or SQLite. Don't run `legacy:seed` there: it replaces the table `kunden`. The sync only reads that database.

The first run reads the whole table. A later one reads only the customers whose `geaendert_am` changed since the last run, and those of the five minutes before it, for a transaction that committed late. `customers:sync --whole` reads the whole table again. Run it once a night: only that sees a change that doesn't move `geaendert_am`.

A customer that became inactive, or that the table deleted, keeps its row. `rest` shows how to delete what a run didn't see. Here, do that only in a run with `--whole`.
