//! The two ways to declare a sync that `docs/design.md` compares, each on the same CSV import of
//! customers. Never published.
//!
//! - [`declared`]: a struct and the trait [`Feed`](redhaven_conveyance::Feed). Conveyance ships
//!   this.
//! - [`pipeline`]: a builder, `Sync::from(source).map(..).validate::<Input>().upsert_by(..)`. It
//!   is built on `Feed`, so both share the engine. The design doc says what it costs.
//!
//! `tests/compare.rs` runs both on one file, and checks that they leave the same rows.

pub mod customers;
pub mod declared;
pub mod pipeline;
