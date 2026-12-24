# Payments from a Parquet file

Imports the export of a data warehouse into the table `payments`, by the payment's ID.

```sh
cp .env.example .env
cargo run -- migrate
cargo run -- payments:import sample/payments.parquet
```

It prints `4 payments, 3 written, 1 rejected.`: a payment has the currency `EURO`, which is longer than 3 letters.
