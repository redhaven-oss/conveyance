# Example applications

One application for each kind of source that Conveyance reads. Each has its own sample data, and runs on SQLite with no account anywhere.

| Application | Reads | Also shows |
| --- | --- | --- |
| [`showcase`](showcase) | Customers from a CSV file | A queued job, the status route, a dashboard, and a feed's version |
| [`xlsx`](xlsx) | Prices from a sheet of an Excel workbook | Required columns, and the list of the rejected rows |
| [`parquet`](parquet) | Payments from a Parquet file | Decimals, timestamps, lists, and a run that keeps no staging |
| [`s3`](s3) | Orders from a CSV file in an S3 bucket | A German Excel's CSV: semicolons, Windows-1252, and `1.234,50 €` |
| [`sftp`](sftp) | A supplier's stock from an SFTP server | The check of the server's host key, and a local server to try it |
| [`rest`](rest) | Contacts from a REST API, page by page | Nested fields, and the delete of the contacts that the API no longer has |
| [`table`](table) | Customers from a table of another database | A filter, and a sync of only what changed since the last run |

In each new application, the feed, the command, and the config are in `src/lib.rs`, and the test is in `tests/`. Each sample has a record that the feed rejects, except that of `rest`. The kind of file and the place of it are apart: `Csv`, `Xlsx`, and `Parquet` each read from a local file, a disk such as S3, and an SFTP server.

The applications are a workspace of their own, with one lock file and one build folder. To test all of them:

```sh
cargo test --manifest-path examples/Cargo.toml
```
