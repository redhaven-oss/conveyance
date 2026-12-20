//! Internal to `redhaven-conveyance`, and not for direct use. An application adds
//! `redhaven-conveyance`, and it brings this crate with it.
//!
//! Reads the records of a page of a REST API: the JSON objects of an array of the page's body,
//! each flattened to its fields. A page also names the next page, by a field of its body or by its
//! `Link` header. So a run that stops resumes at the page of its checkpoint.
//!
//! The crate knows nothing of runs, tenants, the framework, or HTTP. So the compiler keeps the
//! rest of `redhaven-conveyance` out of it.

#![warn(
    missing_docs,
    unreachable_pub,
    clippy::allow_attributes,
    clippy::dbg_macro,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::let_underscore_must_use,
    clippy::panic,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::todo,
    clippy::unimplemented,
    clippy::unwrap_used
)]

use serde_json::{Map, Value};

/// The records of a page, and the next page that a field of its body names.
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    /// The fields of each record, in the order of its object, in the order of the page.
    pub records: Vec<Vec<(String, String)>>,
    /// The text of the field that names the next page, or `None` when the page has no such text.
    pub next: Option<String>,
}

/// Why a page can't be read.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// The body isn't JSON.
    NotJson {
        /// What the parser said.
        message: String,
    },
    /// The body has no array at the pointer of the records.
    NoRecords {
        /// The JSON pointer of the records.
        at: String,
    },
    /// A record of the array isn't a JSON object.
    NotAnObject {
        /// The record's place in the array, from 1.
        record: usize,
    },
}

/// Reads the records of the page `body`: the objects of the array at the JSON pointer `records`,
/// such as `/data`, or of the body itself for `""`. `next` is the JSON pointer of the field that
/// names the next page, such as `/meta/next_cursor`.
///
/// A field of a record is a value of its object. A nested object's fields are named by their
/// path, such as `address.city`. A string is its text, a number and a boolean their JSON, a null
/// an empty text, and an array or an empty object its JSON text.
///
/// ```
/// use redhaven_conveyance_rest::page;
///
/// let body = br#"{"data": [{"id": 1, "address": {"city": "London"}}], "next": "b2"}"#;
/// let page = page(body, "/data", Some("/next")).unwrap();
///
/// assert_eq!(page.records, [[("id".into(), "1".into()), ("address.city".into(), "London".into())]]);
/// assert_eq!(page.next.as_deref(), Some("b2"));
/// ```
///
/// # Errors
///
/// [`Error::NotJson`], [`Error::NoRecords`], and [`Error::NotAnObject`].
pub fn page(body: &[u8], records: &str, next: Option<&str>) -> Result<Page, Error> {
    let body: Value = serde_json::from_slice(body).map_err(|error| Error::NotJson {
        message: error.to_string(),
    })?;
    let array = body
        .pointer(records)
        .and_then(Value::as_array)
        .ok_or_else(|| Error::NoRecords {
            at: records.to_owned(),
        })?;
    let records = array
        .iter()
        .enumerate()
        .map(|(at, record)| {
            let object = record
                .as_object()
                .ok_or(Error::NotAnObject { record: at + 1 })?;
            let mut fields = Vec::new();
            flatten("", object, &mut fields);
            Ok(fields)
        })
        .collect::<Result<_, _>>()?;
    let next = next
        .and_then(|next| body.pointer(next))
        .and_then(|next| match next {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(number.to_string()),
            _ => None,
        })
        .filter(|next| !next.is_empty());

    Ok(Page { records, next })
}

fn flatten(prefix: &str, object: &Map<String, Value>, fields: &mut Vec<(String, String)>) {
    for (name, value) in object {
        let name = format!("{prefix}{name}");
        match value {
            Value::Object(nested) if !nested.is_empty() => {
                flatten(&format!("{name}."), nested, fields);
            }
            Value::String(text) => fields.push((name, text.clone())),
            Value::Null => fields.push((name, String::new())),
            other => fields.push((name, other.to_string())),
        }
    }
}

/// The URL of the link of `rel="next"` in the `Link` header `header`, as the header writes it.
/// A URL with a comma in it isn't read.
///
/// ```
/// use redhaven_conveyance_rest::next_link;
///
/// let header = r#"<https://api.example.com/items?page=3>; rel="next", <https://api.example.com/items?page=9>; rel="last""#;
/// assert_eq!(next_link(header), Some("https://api.example.com/items?page=3"));
/// ```
#[must_use]
pub fn next_link(header: &str) -> Option<&str> {
    header.split(',').find_map(|link| {
        let (url, parameters) = link.trim().strip_prefix('<')?.split_once('>')?;
        parameters
            .split(';')
            .filter_map(|parameter| parameter.trim().strip_prefix("rel="))
            .any(|rel| {
                rel.trim_matches('"')
                    .split_whitespace()
                    .any(|rel| rel.eq_ignore_ascii_case("next"))
            })
            .then_some(url)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn each_value_is_the_text_of_its_json() {
        let body = br#"[{"s": "text", "n": 1.5, "i": 7, "t": true, "z": null, "a": [1, "x"], "e": {}, "o": {"p": {"q": "deep"}}}]"#;

        let page = page(body, "", None).unwrap();

        assert_eq!(
            page.records,
            [fields(&[
                ("s", "text"),
                ("n", "1.5"),
                ("i", "7"),
                ("t", "true"),
                ("z", ""),
                ("a", r#"[1,"x"]"#),
                ("e", "{}"),
                ("o.p.q", "deep"),
            ])]
        );
        assert_eq!(page.next, None);
    }

    #[test]
    fn the_next_page_is_a_text_or_a_number_of_the_body() {
        let next = |body: &[u8]| page(body, "/data", Some("/meta/next")).unwrap().next;

        assert_eq!(
            next(br#"{"data": [], "meta": {"next": "c2"}}"#).as_deref(),
            Some("c2")
        );
        assert_eq!(
            next(br#"{"data": [], "meta": {"next": 3}}"#).as_deref(),
            Some("3")
        );
        for none in [
            &br#"{"data": [], "meta": {"next": null}}"#[..],
            br#"{"data": [], "meta": {"next": ""}}"#,
            br#"{"data": [], "meta": {"next": true}}"#,
            br#"{"data": []}"#,
        ] {
            assert_eq!(next(none), None);
        }
    }

    #[test]
    fn a_body_without_records_is_an_error() {
        assert!(matches!(
            page(b"<html>", "", None),
            Err(Error::NotJson { .. })
        ));
        assert_eq!(
            page(br#"{"items": []}"#, "/data", None),
            Err(Error::NoRecords { at: "/data".into() })
        );
        assert_eq!(
            page(br#"{"data": {"id": 1}}"#, "/data", None),
            Err(Error::NoRecords { at: "/data".into() })
        );
        assert_eq!(
            page(br#"[{"id": 1}, 2]"#, "", None),
            Err(Error::NotAnObject { record: 2 })
        );
    }

    #[test]
    fn the_next_link_is_the_one_whose_rel_names_next() {
        assert_eq!(
            next_link(r#"<https://a.example/1>; rel="prev", <https://a.example/3>; rel="next""#),
            Some("https://a.example/3")
        );
        assert_eq!(
            next_link("</items?page=2>; title=\"x\"; rel=\"last next\""),
            Some("/items?page=2")
        );
        assert_eq!(
            next_link("<https://a.example/3>; rel=NEXT"),
            Some("https://a.example/3")
        );
        for none in [
            "",
            r#"<https://a.example/9>; rel="last""#,
            r#"<https://a.example/9>; rel="nextpage""#,
            r#"https://a.example/3; rel="next""#,
        ] {
            assert_eq!(next_link(none), None, "{none}");
        }
    }
}
