use serde_json::Value;

/// One record of a source: its values by name, in the order of the source's columns.
///
/// A CSV record names each value by its header. A feed's [`input`](crate::Feed::input) turns a
/// record into the JSON that its input decodes from.
///
/// ```
/// use redhaven_conveyance::Record;
/// use serde_json::json;
///
/// let record = Record::new([("Customer ID", "C-7"), ("Seats", "12"), ("Note", "")]);
///
/// assert_eq!(record.get("Customer ID"), Some("C-7"));
/// assert_eq!(record.text("Customer ID"), json!("C-7"));
/// assert_eq!(record.number("Seats"), json!(12));
/// assert_eq!(record.text("Note"), json!(null));
/// assert_eq!(record.text("Plan"), json!(null));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    fields: Vec<(String, String)>,
}

impl Record {
    /// A record of `fields`: each a name and its value, in order.
    pub fn new<N: Into<String>, V: Into<String>>(fields: impl IntoIterator<Item = (N, V)>) -> Self {
        let fields = fields
            .into_iter()
            .map(|(name, value)| (name.into(), value.into()));
        Self {
            fields: fields.collect(),
        }
    }

    /// The value named `name`, or `None` when the record has none. A name that the record holds
    /// twice gives its first value.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }

    /// Each name and its value, in the order of the record.
    pub fn values(&self) -> impl Iterator<Item = (&str, &str)> {
        self.fields
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// The record with `value` as its value named `name`. It replaces the first value of that
    /// name, or comes after the record's values when the record has none.
    ///
    /// ```
    /// use redhaven_conveyance::Record;
    ///
    /// let record = Record::new([("Email", "ADA@EXAMPLE.COM")]);
    /// let email = record.get("Email").unwrap_or_default().to_lowercase();
    /// let record = record.with("Email", email).with("Source", "legacy");
    ///
    /// assert_eq!(record, Record::new([("Email", "ada@example.com"), ("Source", "legacy")]));
    /// ```
    #[must_use]
    pub fn with(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        let name = name.into();
        let value = value.into();
        match self.fields.iter_mut().find(|(field, _)| *field == name) {
            Some((_, old)) => *old = value,
            None => self.fields.push((name, value)),
        }
        self
    }

    /// The value named `name` as a JSON string. An empty value, or no value, is JSON's `null`, as
    /// an empty field of a form is.
    #[must_use]
    pub fn text(&self, name: &str) -> Value {
        match self.get(name) {
            Some(value) if !value.trim().is_empty() => Value::String(value.to_owned()),
            _ => Value::Null,
        }
    }

    /// The value named `name` as a JSON number, when it reads as an integer or a decimal. An
    /// empty value, or no value, is `null`. Any other value stays a string, so the input's decode
    /// rejects the record and names the field.
    #[must_use]
    pub fn number(&self, name: &str) -> Value {
        let Value::String(text) = self.text(name) else {
            return Value::Null;
        };
        let trimmed = text.trim();
        if let Ok(integer) = trimmed.parse::<i64>() {
            return Value::from(integer);
        }
        match trimmed
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
        {
            Some(number) => Value::Number(number),
            None => Value::String(text),
        }
    }

    /// The record as a JSON object of strings, each value by its name. It is the input of a feed
    /// whose input's fields have the record's names.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut object = serde_json::Map::new();
        for (name, _) in &self.fields {
            object
                .entry(name.clone())
                .or_insert_with(|| self.text(name));
        }
        Value::Object(object)
    }

    pub(crate) fn stored(&self) -> Value {
        let pairs = self
            .fields
            .iter()
            .map(|(name, value)| Value::from(vec![name.as_str(), value.as_str()]));
        Value::Array(pairs.collect())
    }

    pub(crate) fn from_stored(stored: &Value) -> Option<Self> {
        let mut fields = Vec::new();
        for pair in stored.as_array()? {
            let [name, value] = pair.as_array()?.as_slice() else {
                return None;
            };
            fields.push((name.as_str()?.to_owned(), value.as_str()?.to_owned()));
        }
        Some(Self { fields })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn with_replaces_the_first_value_of_a_name_or_adds_one() {
        let record = Record::new([("a", "1"), ("b", "2"), ("a", "3")]);

        let record = record.with("a", "x").with("c", "y");

        assert_eq!(
            record.values().collect::<Vec<_>>(),
            [("a", "x"), ("b", "2"), ("a", "3"), ("c", "y")]
        );
    }

    #[test]
    fn a_number_is_an_integer_a_decimal_or_the_text_as_it_was() {
        let record = Record::new([
            ("a", " 12 "),
            ("b", "-3"),
            ("c", "2.5"),
            ("d", "twelve"),
            ("e", "NaN"),
            ("f", " "),
        ]);

        assert_eq!(record.number("a"), json!(12));
        assert_eq!(record.number("b"), json!(-3));
        assert_eq!(record.number("c"), json!(2.5));
        assert_eq!(record.number("d"), json!("twelve"));
        assert_eq!(record.number("e"), json!("NaN"));
        assert_eq!(record.number("f"), json!(null));
        assert_eq!(record.number("g"), json!(null));
    }

    #[test]
    fn the_json_of_a_record_has_its_first_value_of_each_name() {
        let record = Record::new([("a", "1"), ("b", ""), ("a", "2")]);

        assert_eq!(record.to_json(), json!({ "a": "1", "b": null }));
        assert_eq!(record.get("a"), Some("1"));
    }

    #[test]
    fn a_stored_record_reads_back_whole_and_in_order() {
        let record = Record::new([("z", "1"), ("a", ""), ("z", "3")]);

        let stored = record.stored();

        assert_eq!(stored, json!([["z", "1"], ["a", ""], ["z", "3"]]));
        assert_eq!(Record::from_stored(&stored), Some(record));
    }

    #[test]
    fn a_stored_value_of_another_shape_is_no_record() {
        for other in [
            json!({ "a": "1" }),
            json!([["a"]]),
            json!([["a", "1", "2"]]),
            json!([["a", 1]]),
            json!([[1, "a"]]),
            json!(["a"]),
        ] {
            assert_eq!(Record::from_stored(&other), None, "{other}");
        }
        assert_eq!(
            Record::from_stored(&json!([])),
            Some(Record::new::<String, String>([]))
        );
    }
}
