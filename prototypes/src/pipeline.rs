//! The import as a builder: `Sync::from(source).map(..).validate::<Input>().upsert_by(..)`.
//!
//! The builder is a `Feed` underneath, so it runs on the same engine. Three things show what it
//! costs, and `docs/design.md` weighs them:
//!
//! - `Sync` is the name of `std::marker::Sync`. This module names that trait in full.
//! - A run's stored name is a `const` of a type. So the builder needs a type for its name,
//!   [`Name`], and the pipeline is generic over it.
//! - `map` holds a closure, which no job can serialize. A queued run has to build the pipeline
//!   again in its `handle`, from the same code.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use laravel::db::{self, Values};
use redhaven_conveyance::{Batch, Feed, Input, Record, Source};
use serde::Serialize;
use serde_json::Value;

/// The stored name of a pipeline's runs, and whether it is central.
pub trait Name: std::marker::Send + std::marker::Sync + 'static {
    /// The name in `conveyance_runs`.
    const NAME: &'static str;
    /// Whether the pipeline belongs to the platform, and runs in central.
    const CENTRAL: bool = false;
}

/// Where a pipeline starts.
pub struct Sync;

impl Sync {
    /// A pipeline that reads `source`.
    pub fn from<S: Source + Clone + 'static>(source: S) -> From<S> {
        From { source }
    }
}

/// A pipeline with its source.
pub struct From<S> {
    source: S,
}

impl<S> From<S> {
    /// Turns each record into the JSON of its input.
    pub fn map<M>(self, map: M) -> Mapped<S, M>
    where
        M: Fn(&Record) -> Value + std::marker::Send + std::marker::Sync + 'static,
    {
        Mapped {
            source: self.source,
            map,
        }
    }
}

/// A pipeline with its source and its map.
pub struct Mapped<S, M> {
    source: S,
    map: M,
}

impl<S, M> Mapped<S, M> {
    /// Validates each record with the rules of `I`.
    pub fn validate<I: Input + Serialize>(self) -> Validated<S, M, I> {
        Validated {
            source: self.source,
            map: self.map,
            input: PhantomData,
        }
    }
}

/// A pipeline whose records are validated.
pub struct Validated<S, M, I> {
    source: S,
    map: M,
    input: PhantomData<fn() -> I>,
}

impl<S, M, I> Validated<S, M, I> {
    /// Upserts each valid input into `table`, matched on `unique_by`, with the tenant's ID in
    /// `tenant_id`. An existing row gets the values of `update`. The last input of a key in a
    /// batch wins.
    pub fn upsert_by<N: Name>(
        self,
        table: &'static str,
        unique_by: &'static [&'static str],
        update: &'static [&'static str],
    ) -> Pipeline<N, S, M, I> {
        Pipeline {
            source: self.source,
            map: self.map,
            table,
            unique_by,
            update,
            name: PhantomData,
        }
    }
}

/// A whole pipeline: a `Feed` that Conveyance runs.
pub struct Pipeline<N, S, M, I> {
    source: S,
    map: M,
    table: &'static str,
    unique_by: &'static [&'static str],
    update: &'static [&'static str],
    name: PhantomData<fn() -> (N, I)>,
}

impl<N, S, M, I> Feed for Pipeline<N, S, M, I>
where
    N: Name,
    S: Source + Clone + 'static,
    M: Fn(&Record) -> Value + std::marker::Send + std::marker::Sync + 'static,
    I: Input + Serialize,
{
    const NAME: &'static str = N::NAME;
    const CENTRAL: bool = N::CENTRAL;
    type Source = S;
    type Input = I;

    fn source(&self) -> S {
        self.source.clone()
    }

    fn input(&self, record: &Record) -> Value {
        (self.map)(record)
    }

    async fn write(&self, rows: Vec<I>, batch: &Batch) -> laravel::Result<()> {
        let tenant = batch.tenant().unwrap_or_default();
        let mut last = BTreeMap::new();
        for row in rows {
            let Value::Object(fields) = serde_json::to_value(row)? else {
                return Err(laravel::Error::msg("an input serializes as an object"));
            };
            let key: Vec<String> = self
                .unique_by
                .iter()
                .filter(|column| **column != "tenant_id")
                .map(|column| fields.get(*column).map_or_default(ToString::to_string))
                .collect();
            last.insert(key, fields);
        }
        let rows: Vec<Values> = last
            .into_values()
            .map(|fields| {
                let row = Values::new().set("tenant_id", tenant);
                fields
                    .into_iter()
                    .fold(row, |row, (column, value)| set(row, &column, value))
            })
            .collect();
        db::table(self.table)
            .upsert(rows, self.unique_by.to_vec(), self.update.to_vec())
            .await?;
        Ok(())
    }

    fn batch_size(&self) -> usize {
        2
    }
}

/// Sets `column` to a JSON value: a string, a number, a bool, or `NULL`.
fn set(row: Values, column: &str, value: Value) -> Values {
    match value {
        Value::String(text) => row.set(column, text),
        Value::Number(number) => match number.as_i64() {
            Some(integer) => row.set(column, integer),
            None => row.set(column, number.as_f64().unwrap_or_default()),
        },
        Value::Bool(flag) => row.set(column, flag),
        Value::Null | Value::Array(_) | Value::Object(_) => row.set(column, None::<String>),
    }
}
