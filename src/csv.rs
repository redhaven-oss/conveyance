use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use encoding_rs::{Encoding, UTF_8};

#[derive(Clone, Debug)]
pub(crate) struct Format {
    pub(crate) delimiter: u8,
    pub(crate) encoding: Arc<str>,
}

impl Default for Format {
    fn default() -> Self {
        Self {
            delimiter: b',',
            encoding: "utf-8".into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Headers {
    pub(crate) names: Vec<String>,
    pub(crate) end: u64,
    pub(crate) encoding: &'static Encoding,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Page {
    pub(crate) headers: Headers,
    pub(crate) records: Vec<Vec<String>>,
    pub(crate) next: u64,
    pub(crate) end: bool,
    pub(crate) length: u64,
}

#[derive(Debug)]
pub(crate) enum Error {
    Unreadable { line: u64, message: String },
    PastTheEnd { position: u64, length: u64 },
}

pub(crate) fn read<R: Read + Seek>(
    mut text: R,
    from: u64,
    limit: usize,
    known: Option<&Headers>,
    format: &Format,
) -> Result<Page, Error> {
    let length = text
        .seek(SeekFrom::End(0))
        .and_then(|_| text.stream_position())
        .map_err(|error| unreadable(0, &error))?;
    if from > length {
        return Err(Error::PastTheEnd {
            position: from,
            length,
        });
    }
    let mut builder = csv::ReaderBuilder::new();
    builder.flexible(true).delimiter(format.delimiter);
    let (mut reader, headers, offset) = if let Some(known) = known.filter(|known| from >= known.end)
    {
        text.seek(SeekFrom::Start(from))
            .map_err(|error| unreadable(0, &error))?;
        let reader = builder.has_headers(false).from_reader(text);
        (reader, known.clone(), from)
    } else {
        let encoding = encoding_of(&mut text, &format.encoding)?;
        text.rewind().map_err(|error| unreadable(0, &error))?;
        let mut reader = builder.has_headers(true).from_reader(text);
        let names = reader
            .byte_headers()
            .map_err(|error| unreadable(1, &error))?;
        let names = decoded(names, encoding, 1)?;
        let mut start = reader.position().clone();
        let end = start.byte();
        start.set_byte(from.max(end));
        reader.seek(start).map_err(|error| unreadable(0, &error))?;
        (
            reader,
            Headers {
                names,
                end,
                encoding,
            },
            0,
        )
    };

    let mut records = Vec::new();
    let mut record = csv::ByteRecord::new();
    let mut next = offset + reader.position().byte();
    while records.len() < limit {
        let more = reader
            .read_byte_record(&mut record)
            .map_err(|error| parse_error(&error))?;
        if !more {
            break;
        }
        let line = record.position().map_or(0, csv::Position::line);
        records.push(decoded(&record, headers.encoding, line)?);
        next = offset + reader.position().byte();
    }
    let end = next >= length || !has_more(&mut reader)?;

    Ok(Page {
        headers,
        records,
        next,
        end,
        length,
    })
}

fn encoding_of<R: Read + Seek>(text: &mut R, name: &str) -> Result<&'static Encoding, Error> {
    let named = Encoding::for_label(name.as_bytes());
    if named == Some(UTF_8) {
        return Ok(UTF_8);
    }
    let named = named
        .filter(|encoding| encoding.is_single_byte())
        .ok_or_else(|| {
            unreadable(
                0,
                &format!(
                    "a `Csv` can't read the encoding `{name}`; name one with one byte for each \
                     character, such as `windows-1252`, or save the file as UTF-8"
                ),
            )
        })?;
    let mut mark = Vec::new();
    text.rewind()
        .and_then(|()| text.by_ref().take(3).read_to_end(&mut mark))
        .map_err(|error| unreadable(0, &error))?;
    let marked = Encoding::for_bom(&mark).is_some_and(|(marked, _)| marked == UTF_8);
    Ok(if marked { UTF_8 } else { named })
}

fn decoded(
    record: &csv::ByteRecord,
    encoding: &'static Encoding,
    line: u64,
) -> Result<Vec<String>, Error> {
    let text = |value| encoding.decode_without_bom_handling_and_without_replacement(value);
    record
        .iter()
        .map(|value| text(value).map(std::borrow::Cow::into_owned))
        .collect::<Option<_>>()
        .ok_or_else(|| {
            unreadable(
                line,
                &format!(
                    "a value isn't {}; name the file's encoding with `Csv::encoding`",
                    encoding.name()
                ),
            )
        })
}

fn has_more<R: Read>(reader: &mut csv::Reader<R>) -> Result<bool, Error> {
    let mut record = csv::ByteRecord::new();
    reader
        .read_byte_record(&mut record)
        .map_err(|error| parse_error(&error))
}

fn parse_error(error: &csv::Error) -> Error {
    let line = error.position().map_or(0, csv::Position::line);
    unreadable(line, &error)
}

fn unreadable(line: u64, error: &impl std::fmt::Display) -> Error {
    Error::Unreadable {
        line,
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    fn read<R: Read + Seek>(
        text: R,
        from: u64,
        limit: usize,
        known: Option<&Headers>,
    ) -> Result<Page, Error> {
        super::read(text, from, limit, known, &Format::default())
    }

    fn format(delimiter: u8, encoding: &str) -> Format {
        Format {
            delimiter,
            encoding: encoding.into(),
        }
    }

    const TEXT: &str = "id,name\n1,Ada\n2,\"Grace, Rear Admiral\"\n3,Edsger\n";

    fn pages(text: &str, limit: usize) -> Vec<Vec<Vec<String>>> {
        let mut pages = Vec::new();
        let mut from = 0;
        while pages.len() < 10 {
            let page = read(Cursor::new(text), from, limit, None).unwrap();
            pages.push(page.records);
            if page.end {
                return pages;
            }
            from = page.next;
        }
        panic!("the text has no end after 10 pages: {pages:?}");
    }

    #[test]
    fn each_record_is_read_once_whatever_the_size_of_a_page() {
        for limit in 1..=4 {
            let records: Vec<_> = pages(TEXT, limit).into_iter().flatten().collect();
            assert_eq!(
                records,
                [["1", "Ada"], ["2", "Grace, Rear Admiral"], ["3", "Edsger"]],
                "a page of {limit}"
            );
        }
    }

    #[test]
    fn a_read_with_the_headers_of_an_earlier_read_gives_the_same_page() {
        for limit in 1..=4 {
            let mut from = 0;
            let mut known = None;
            for reads in 0.. {
                assert!(reads < 10, "the text has no end after 10 pages of {limit}");
                let fresh = read(Cursor::new(TEXT), from, limit, None).unwrap();
                let page = read(Cursor::new(TEXT), from, limit, known.as_ref()).unwrap();
                assert_eq!(page, fresh, "a page of {limit} from {from}");
                if page.end {
                    break;
                }
                from = page.next;
                known = Some(page.headers);
            }
        }
    }

    #[test]
    fn a_read_from_the_header_row_reads_the_header_row_again() {
        let known = Headers {
            names: vec!["other".into()],
            end: 8,
            encoding: UTF_8,
        };

        let page = read(Cursor::new(TEXT), 0, 1, Some(&known)).unwrap();

        assert_eq!(page.headers.names, ["id", "name"]);
        assert_eq!(page.records, [["1", "Ada"]]);
    }

    #[test]
    fn a_page_that_ends_on_the_last_record_ends_the_text() {
        let page = read(Cursor::new(TEXT), 0, 3, None).unwrap();

        assert!(page.end);
        assert_eq!(page.next, page.length);
        assert_eq!(page.headers.names, ["id", "name"]);
        assert_eq!(page.headers.end, 8);
    }

    #[test]
    fn a_page_before_the_last_record_doesn_t_end_the_text() {
        let page = read(Cursor::new(TEXT), 0, 2, None).unwrap();

        assert!(!page.end);
        assert!(page.next < page.length);
    }

    #[test]
    fn a_text_without_a_last_newline_and_a_text_without_records_end() {
        let page = read(Cursor::new("id,name\n1,Ada"), 0, 5, None).unwrap();
        assert_eq!(page.records, [["1", "Ada"]]);
        assert!(page.end);

        let empty = read(Cursor::new("id,name\n"), 0, 5, None).unwrap();
        assert_eq!(empty.records, Vec::<Vec<String>>::new());
        assert!(empty.end);
    }

    #[test]
    fn a_page_before_only_empty_lines_ends_the_text() {
        let page = read(Cursor::new("id\n1\n\n\n"), 0, 1, None).unwrap();

        assert_eq!(page.records, [["1"]]);
        assert!(page.end);
    }

    #[test]
    fn a_record_can_have_fewer_or_more_values_than_the_headers() {
        let page = read(Cursor::new("a,b\n1\n1,2,3\n"), 0, 5, None).unwrap();

        assert_eq!(page.records, [vec!["1"], vec!["1", "2", "3"]]);
    }

    #[test]
    fn a_read_at_the_end_of_the_text_has_no_records_and_ends() {
        let length = TEXT.len() as u64;
        let page = read(Cursor::new(TEXT), length, 1, None).unwrap();

        assert_eq!(page.records, Vec::<Vec<String>>::new());
        assert_eq!((page.next, page.end, page.length), (length, true, length));
    }

    #[test]
    fn a_position_past_the_end_is_refused() {
        let error = read(Cursor::new(TEXT), 1_000, 1, None).unwrap_err();

        assert!(
            matches!(
                error,
                Error::PastTheEnd { position: 1_000, length } if length == TEXT.len() as u64
            ),
            "{error:?}"
        );
    }

    #[test]
    fn a_record_that_isn_t_utf_8_names_its_line() {
        let text: &[u8] = b"id,name\n1,Ada\n2,\xff\n";

        let error = read(Cursor::new(text), 0, 5, None).unwrap_err();

        assert!(
            matches!(error, Error::Unreadable { line: 3, .. }),
            "{error:?}"
        );
    }

    #[test]
    fn each_page_of_a_text_has_its_delimiter_and_its_encoding() {
        let text = b"id;pr\xe9nom\n1;Ren\xe9e, Anne\n2;\"a;b\"\n3;12 \x80\n";
        let format = format(b';', "windows-1252");

        for limit in 1..=4 {
            let mut records = Vec::new();
            let mut from = 0;
            let mut known = None;
            for reads in 0.. {
                assert!(reads < 10, "the text has no end after 10 pages of {limit}");
                let fresh = super::read(Cursor::new(text), from, limit, None, &format).unwrap();
                let page =
                    super::read(Cursor::new(text), from, limit, known.as_ref(), &format).unwrap();
                assert_eq!(page, fresh, "a page of {limit} from {from}");
                assert_eq!(page.headers.names, ["id", "prénom"]);
                records.extend(page.records);
                if page.end {
                    break;
                }
                from = page.next;
                known = Some(page.headers);
            }
            assert_eq!(
                records,
                [["1", "Renée, Anne"], ["2", "a;b"], ["3", "12 €"]],
                "a page of {limit}"
            );
        }
    }

    #[test]
    fn a_text_with_the_mark_of_utf_8_is_utf_8_whatever_its_encoding() {
        let format = format(b',', "windows-1252");

        let page = super::read(
            Cursor::new("\u{feff}id,name\n1,Renée\n"),
            0,
            5,
            None,
            &format,
        )
        .unwrap();

        assert_eq!(page.headers.names, ["id", "name"]);
        assert_eq!(page.records, [["1", "Renée"]]);
    }

    #[test]
    fn a_byte_that_the_encoding_lacks_names_its_line_and_the_encoding() {
        for (encoding, text) in [
            ("utf-8", &b"id,name\n1,Ada\n2,\xe9\n"[..]),
            ("windows-1253", b"id,name\n1,Ada\n2,\xaa\n"),
        ] {
            let error =
                super::read(Cursor::new(text), 0, 5, None, &format(b',', encoding)).unwrap_err();

            let Error::Unreadable { line: 3, message } = error else {
                panic!("{error:?}");
            };
            assert!(
                message
                    .to_lowercase()
                    .starts_with(&format!("a value isn't {encoding};")),
                "{message}"
            );
        }
        let error = read(Cursor::new(b"id,\xe9\n1,Ada\n"), 0, 5, None).unwrap_err();
        assert!(
            matches!(error, Error::Unreadable { line: 1, .. }),
            "{error:?}"
        );
    }

    #[test]
    fn an_encoding_that_is_unknown_or_has_longer_characters_is_refused() {
        for encoding in ["latin-9000", "utf-16le", "shift_jis"] {
            let error =
                super::read(Cursor::new(TEXT), 0, 5, None, &format(b',', encoding)).unwrap_err();

            let Error::Unreadable { line: 0, message } = error else {
                panic!("{error:?}");
            };
            assert!(message.contains(&format!("`{encoding}`")), "{message}");
        }
    }
}
