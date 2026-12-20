pub(crate) use laravel::validation::InvalidInput;
use laravel::validation::{Validate, ValidationError};
use serde::de::DeserializeOwned;
use serde_json::Value;

const DECODE: &str = "record";

/// The input of a feed: a struct that a record fills, and that validates each row.
///
/// Each `#[laravel::input]` struct is one, since it derives `Deserialize` and
/// [`Validate`]. A row whose JSON doesn't decode into the struct, or whose
/// struct fails its rules, goes to the quarantine with its errors.
pub trait Input: Validate + DeserializeOwned + Send + Sync + 'static {}

impl<T: Validate + DeserializeOwned + Send + Sync + 'static> Input for T {}

pub(crate) enum Checked<I> {
    Accepted(I),
    Rejected(Value),
}

pub(crate) async fn check<I: Input>(json: Value) -> laravel::Result<Checked<I>> {
    let input = match serde_json::from_value::<I>(json) {
        Ok(input) => input,
        Err(error) => {
            let errors = InvalidInput::new().with(DECODE, error.to_string());
            return Ok(Checked::Rejected(errors_of(&errors)));
        }
    };
    match input.validate().await {
        Ok(()) => Ok(Checked::Accepted(input)),
        Err(ValidationError::Invalid(errors)) => Ok(Checked::Rejected(errors_of(&errors))),
        Err(ValidationError::Failed(error)) => Err(error),
    }
}

pub(crate) fn checked<I>(result: Result<I, InvalidInput>) -> Checked<I> {
    match result {
        Ok(row) => Checked::Accepted(row),
        Err(errors) => Checked::Rejected(errors_of(&errors)),
    }
}

fn errors_of(errors: &InvalidInput) -> Value {
    serde_json::to_value(errors).unwrap_or_else(
        |error| serde_json::json!({ DECODE: [format!("the errors don't serialize: {error}")] }),
    )
}
