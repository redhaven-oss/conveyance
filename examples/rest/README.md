# Contacts from a REST API

Syncs the contacts of a CRM into the table `contacts`, and deletes those that the CRM no longer has. The application serves a small demo CRM of its own, at `/demo/contacts`:

```sh
cp .env.example .env
cargo run -- migrate
cargo run -- serve
```

Then, in a second terminal:

```sh
cargo run -- contacts:sync
```

It prints `3 contacts, 3 written, 0 rejected.`, from two pages. Remove a contact from `contacts()` in `src/lib.rs`, start the server again, and sync: its row is gone.

For a real API, set `CRM_URL` and `CRM_TOKEN`, and change `source` to its pages and `input` to its fields. The demo doesn't check the token.
