# redhaven-conveyance-rest

This crate is internal to [`redhaven-conveyance`](https://crates.io/crates/redhaven-conveyance). Don't add it to your `Cargo.toml`.

To use Conveyance, add `redhaven-conveyance`. It brings this crate with it.

This crate reads the records of a page of a REST API, and the next page, so that a run resumes at its checkpoint. Its API changes when `redhaven-conveyance` needs a change, so don't build on it.
