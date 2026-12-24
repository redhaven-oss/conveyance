# Stock from an SFTP server

Imports a CSV file on a supplier's SFTP server into the table `stock`, by the SKU. To try it, start a local server that serves `sample/`. It is the one of Conveyance's tests, and no server for production:

```sh
cp .env.example .env
cargo run --example server
```

It prints the `SFTP_` lines for `.env`. Put them there in place of the empty ones, since the port and the keys are new at each start. Then, in a second terminal:

```sh
cargo run -- migrate
cargo run -- stock:import stock.csv
```

It prints `4 products, 3 written, 1 rejected.`: a quantity is `-3`.

For a real server, ask its owner for the host key. `ssh-keyscan` shows the key of whoever answers, so compare it with theirs. `Sftp` also logs in with a key, a certificate, or an SSH agent.
