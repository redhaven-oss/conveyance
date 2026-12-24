# Prices from an Excel workbook

Imports the sheet `Prices` of a workbook into the table `prices`, by the SKU.

```sh
cp .env.example .env
cargo run -- migrate
cargo run -- prices:import sample/prices.xlsx
```

It prints `4 rows, 3 written, 1 rejected.`, and the rejected row: the price of the monitor is `on request`. The workbook's first sheet has no prices, so the feed names its sheet.
