use serde_json::{Map, Value};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Page {
    pub(crate) records: Vec<Vec<(String, String)>>,
    pub(crate) next: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    NotJson { message: String },
    NoRecords { at: String },
    NotAnObject { record: usize },
}

pub(crate) fn page(body: &[u8], records: &str, next: Option<&str>) -> Result<Page, Error> {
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

#[must_use]
pub(crate) fn next_link(header: &str) -> Option<&str> {
    let mut rest = header;
    loop {
        let (url, after) = rest
            .trim_start_matches(|at: char| at == ',' || at.is_whitespace())
            .strip_prefix('<')?
            .split_once('>')?;
        let (parameters, after) = until_the_next_link(after);
        if parameters
            .split(';')
            .filter_map(|parameter| parameter.trim().strip_prefix("rel="))
            .any(|rel| {
                rel.trim_matches('"')
                    .split_whitespace()
                    .any(|rel| rel.eq_ignore_ascii_case("next"))
            })
        {
            return Some(url);
        }
        rest = after;
    }
}

fn until_the_next_link(text: &str) -> (&str, &str) {
    let mut quoted = false;
    let mut escaped = false;
    for (at, character) in text.char_indices() {
        match character {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            ',' if !quoted => return (&text[..at], &text[at..]),
            _ => {}
        }
    }
    (text, "")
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
        assert_eq!(
            next_link(
                r#"<https://a.example/x?ids=1,2>; rel="prev", <https://a.example/y?ids=3,4>; rel="next""#
            ),
            Some("https://a.example/y?ids=3,4")
        );
        assert_eq!(
            next_link(
                r#"<https://a.example/1>; title="a, rel=next", <https://a.example/2>; rel="next""#
            ),
            Some("https://a.example/2")
        );
        assert_eq!(
            next_link(
                r#"<https://a.example/1>; title="a \", rel=next", <https://a.example/2>; rel=next"#
            ),
            Some("https://a.example/2")
        );
        assert_eq!(
            next_link(r"<https://a.example/1>; title=a\, <https://a.example/2>; rel=next"),
            Some("https://a.example/2")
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
