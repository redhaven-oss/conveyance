use serde_json::Value;

const MINUS: [char; 2] = ['-', '\u{2212}'];
const EXACT_DIGITS: usize = 15;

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
    ///
    /// It doesn't guess the format of a value such as `1,200`, which is 1200 in one country and
    /// 1.2 in another. [`number_in`](Record::number_in) reads it in the format that you name.
    #[must_use]
    pub fn number(&self, name: &str) -> Value {
        let Value::String(text) = self.text(name) else {
            return Value::Null;
        };
        json_number(text.trim()).unwrap_or(Value::String(text))
    }

    /// The value named `name` as a JSON number, in a format that you name: the separator of its
    /// thousands, the separator of its decimals, and its currency, or `""` for none.
    ///
    /// ```
    /// use redhaven_conveyance::Record;
    /// use serde_json::json;
    ///
    /// let record = Record::new([
    ///     ("Price", "$1,200.50"),
    ///     ("Refund", "($1,200.50)"),
    ///     ("Preis", "1.200,50- €"),
    ///     ("Prix", "1 200,50"),
    /// ]);
    ///
    /// assert_eq!(record.number_in("Price", ',', '.', "$"), json!(1200.5));
    /// assert_eq!(record.number_in("Refund", ',', '.', "$"), json!(-1200.5));
    /// assert_eq!(record.number_in("Preis", '.', ',', "€"), json!(-1200.5));
    /// assert_eq!(record.number_in("Prix", ' ', ',', ""), json!(1200.5));
    ///
    /// // Another format is refused, not guessed.
    /// assert!(record.number_in("Price", '.', ',', "$").is_string());
    /// assert!(record.number_in("Price", ',', '.', "€").is_string());
    /// ```
    ///
    /// - A value may lack its thousands separators, its decimals, or its currency.
    /// - Thousands are groups of three digits. `1,20,0`, `1,20,000`, and `0,200` are refused.
    /// - A thousands separator of a space is also a no-break space, U+00A0, or a narrow one,
    ///   U+202F, as Excel and European exports write it.
    /// - The currency comes before or after the number. Another currency is refused.
    /// - A negative number has one minus, `-` or U+2212, before or after it, or parentheses
    ///   around it.
    /// - One character can't separate both the thousands and the decimals. Then each value is
    ///   refused.
    ///
    /// An empty value, or no value, is `null`. A refused value becomes a string that says so, and
    /// not its own text: a `Decimal` decodes from a text, and would read `1.2000` in its own
    /// format. So the input's decode rejects the record.
    ///
    /// A decimal of more than 15 digits, or an integer past an `i64`, is a string of its plain
    /// decimal, such as `"12345678901234567.89"`, since an `f64` would round it. A `Decimal`
    /// decodes it exactly, and an `f64` rejects it.
    #[must_use]
    pub fn number_in(&self, name: &str, thousands: char, decimal: char, currency: &str) -> Value {
        let Value::String(text) = self.text(name) else {
            return Value::Null;
        };
        let Some(plain) = plain(text.trim(), thousands, decimal, currency) else {
            return Value::String(format!(
                "`{text}` isn't a number like {currency}1{thousands}234{decimal}56"
            ));
        };
        let digits = plain.trim_start_matches(['-', '0', '.']).bytes();
        if digits.filter(u8::is_ascii_digit).count() > EXACT_DIGITS && plain.parse::<i64>().is_err()
        {
            return Value::String(plain);
        }
        json_number(&plain).unwrap_or(Value::String(plain))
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

fn json_number(text: &str) -> Option<Value> {
    if let Ok(integer) = text.parse::<i64>() {
        return Some(Value::from(integer));
    }
    let number = serde_json::Number::from_f64(text.parse().ok()?)?;
    Some(Value::Number(number))
}

fn plain(text: &str, thousands: char, decimal: char, currency: &str) -> Option<String> {
    if same(thousands, decimal) {
        return None;
    }
    let (amount, negative) = if let Some(amount) = negated(text) {
        (bare(amount, currency), true)
    } else {
        let text = bare(text, currency);
        negated(text).map_or((text, false), |amount| (amount, true))
    };
    let (integer, fraction) = amount.split_once(decimal).unwrap_or((amount, ""));
    let groups: Vec<&str> = integer.split(|at| same(at, thousands)).collect();
    if let [first, rest @ ..] = groups.as_slice()
        && !rest.is_empty()
        && (!(1..=3).contains(&first.len())
            || first.starts_with('0')
            || rest.iter().any(|group| group.len() != 3))
    {
        return None;
    }
    let integer = groups.concat();
    let mut digits = integer.bytes().chain(fraction.bytes()).peekable();
    if digits.peek().is_none() || !digits.all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    let minus = if negative { "-" } else { "" };
    let point = if fraction.is_empty() { "" } else { "." };
    Some(format!("{minus}{integer}{point}{fraction}"))
}

fn same(one: char, other: char) -> bool {
    let space = |at| matches!(at, ' ' | '\u{a0}' | '\u{202f}');
    one == other || (space(one) && space(other))
}

fn negated(text: &str) -> Option<&str> {
    text.strip_prefix(MINUS)
        .or_else(|| text.strip_suffix(MINUS))
        .or_else(|| text.strip_prefix('(')?.strip_suffix(')'))
        .map(str::trim)
}

fn bare<'a>(text: &'a str, currency: &str) -> &'a str {
    text.strip_prefix(currency)
        .or_else(|| text.strip_suffix(currency))
        .unwrap_or(text)
        .trim()
}

#[cfg(test)]
mod tests {
    use laravel::numeric::Decimal;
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

    fn read(text: &str, thousands: char, decimal: char, currency: &str) -> Value {
        Record::new([("a", text)]).number_in("a", thousands, decimal, currency)
    }

    #[test]
    fn a_number_in_a_format_is_the_number_that_the_format_writes() {
        for (text, thousands, decimal, currency, number) in [
            ("1,200", ',', '.', "", json!(1200)),
            ("1,200", '.', ',', "", json!(1.2)),
            ("1.234.567,89", '.', ',', "", json!(1_234_567.89)),
            ("12,345,678", ',', '.', "", json!(12_345_678)),
            ("123.456", '.', ',', "", json!(123_456)),
            ("1200,5", '.', ',', "", json!(1200.5)),
            ("0,05", '.', ',', "", json!(0.05)),
            (".5", ',', '.', "", json!(0.5)),
            ("12.", ',', '.', "", json!(12)),
            ("1 200 000,5", ' ', ',', "", json!(1_200_000.5)),
            ("1\u{a0}200\u{202f}000", ' ', ',', "", json!(1_200_000)),
            ("1 200", '\u{202f}', ',', "", json!(1200)),
            ("1'200.50", '\'', '.', "", json!(1200.5)),
            ("\u{a0}$1,200 ", ',', '.', "$", json!(1200)),
            ("1.200,50\u{a0}€", '.', ',', "€", json!(1200.5)),
            ("CHF 12", ',', '.', "CHF", json!(12)),
            ("12", ',', '.', "$", json!(12)),
        ] {
            assert_eq!(read(text, thousands, decimal, currency), number, "{text}");
        }
        assert_eq!(read(" ", ',', '.', ""), json!(null));
        assert_eq!(
            Record::new([("a", "1")]).number_in("b", ',', '.', ""),
            json!(null)
        );
    }

    #[test]
    fn a_negative_number_in_a_format_has_one_minus_or_parentheses() {
        for text in [
            "-$1,200",
            "$-1,200",
            "- $ 1,200",
            "\u{2212}1,200",
            "1,200-",
            "1,200\u{2212}",
            "1,200- $",
            "1,200 $-",
            "(1,200)",
            "($1,200)",
            "$(1,200)",
            "( 1,200 $ )",
        ] {
            assert_eq!(read(text, ',', '.', "$"), json!(-1200), "{text}");
        }
        for text in [
            "-1,200-", "(-1,200)", "-(1,200)", "--1,200", "(1,200", "1,200)", "-$-1,200",
        ] {
            assert!(read(text, ',', '.', "$").is_string(), "{text}");
        }
    }

    #[test]
    fn a_value_that_is_no_number_in_the_format_is_refused() {
        for text in [
            "1,20,0",
            "1,20,000",
            "1,2000",
            "1200,000",
            "0,200",
            "012,345",
            ",200",
            "1,,200",
            "1,200,",
            "1.200,50",
            "1.2.3",
            "1.20,000",
            "1 200",
            "1\u{a0}200",
            "€12",
            "$$12",
            "12 USD",
            "1e5",
            "+5",
            "5-10",
            "12%",
            "٣",
            "twelve",
            "NaN",
            "-",
            "$",
            "()",
            ".",
        ] {
            assert_eq!(
                read(text, ',', '.', "$"),
                json!(format!("`{text}` isn't a number like $1,234.56")),
            );
        }
        for (thousands, decimal) in [(',', ','), (' ', '\u{a0}'), ('\u{202f}', ' ')] {
            assert!(read("1200", thousands, decimal, "").is_string());
        }
    }

    #[test]
    fn a_decimal_field_never_reads_a_refused_value_in_its_own_format() {
        let decode = |json| serde_json::from_value::<Decimal>(json);

        assert!(decode(json!("1.2000")).is_ok());
        assert!(decode(read("1.2000", '.', ',', "")).is_err());
    }

    #[test]
    fn a_number_in_a_format_that_a_float_would_round_is_its_plain_decimal() {
        for (text, number) in [
            ("0,123456789012345", json!(0.123_456_789_012_345)),
            ("-1.234.567.890.123,45", json!(-1_234_567_890_123.45)),
            ("-12.345.678.901.234,567", json!("-12345678901234.567")),
            ("9223372036854775807", json!(i64::MAX)),
            ("9223372036854775808", json!("9223372036854775808")),
        ] {
            assert_eq!(read(text, '.', ',', ""), number, "{text}");
        }
        let exact = read("12.345.678.901.234.567,89", '.', ',', "");
        assert_eq!(
            serde_json::from_value::<Decimal>(exact).unwrap(),
            "12345678901234567.89".parse().unwrap()
        );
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
