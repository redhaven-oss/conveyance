# Orders from an S3 bucket

Imports a CSV file as a German Excel writes it into the table `orders`, by the order's number. To try it without a bucket, read the sample from the local disk, `storage/app/private`:

```sh
cp .env.example .env
cargo run -- migrate
cargo run -- orders:import --disk local orders.csv
```

It prints `4 orders, 3 written, 1 rejected.`: the total `12.50 €` isn't in the German format, and the feed doesn't guess it.

For a bucket, set the `AWS_` variables in `.env`, put the file in the bucket, and leave out `--disk`. `AWS_ENDPOINT` names a service that speaks S3, such as MinIO, and `AWS_USE_PATH_STYLE_ENDPOINT=true` is for one without a host for each bucket:

```sh
cargo run -- orders:import exports/orders.csv
```

The test in `tests/import.rs` fakes the disk `s3`, so it asks no bucket. Those in `tests/emulator.rs` read files from [AWS Emulator](https://github.com/aws/aws-emulator), the S3 of AWS on your machine, with no AWS account. `scripts/s3-emulator` starts it and runs them, on Linux on x86-64.
