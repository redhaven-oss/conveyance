# redhaven-conveyance-sftp

This crate is internal to [`redhaven-conveyance`](https://crates.io/crates/redhaven-conveyance). Don't add it to your `Cargo.toml`.

To use Conveyance, add `redhaven-conveyance`. It brings this crate with it.

This crate reads a file on an SFTP server from a byte position, so that a run resumes at its checkpoint. Its API changes when `redhaven-conveyance` needs a change, so don't build on it.
