use std::io::{Read, Seek, SeekFrom};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Headers {
    pub(crate) names: Vec<String>,
    pub(crate) end: u64,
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
    let (mut reader, headers, offset) = if let Some(known) = known.filter(|known| from >= known.end)
    {
        text.seek(SeekFrom::Start(from))
            .map_err(|error| unreadable(0, &error))?;
        let reader = csv::ReaderBuilder::new()
            .flexible(true)
            .has_headers(false)
            .from_reader(text);
        (reader, known.clone(), from)
    } else {
        text.rewind().map_err(|error| unreadable(0, &error))?;
        let mut reader = csv::ReaderBuilder::new()
            .flexible(true)
            .has_headers(true)
            .from_reader(text);
        let names = reader
            .headers()
            .map_err(|error| unreadable(1, &error))?
            .iter()
            .map(str::to_owned)
            .collect();
        let mut start = reader.position().clone();
        let end = start.byte();
        start.set_byte(from.max(end));
        reader.seek(start).map_err(|error| unreadable(0, &error))?;
        (reader, Headers { names, end }, 0)
    };

    let mut records = Vec::new();
    let mut record = csv::StringRecord::new();
    let mut next = offset + reader.position().byte();
    while records.len() < limit {
        let more = reader
            .read_record(&mut record)
            .map_err(|error| parse_error(&error))?;
        if !more {
            break;
        }
        records.push(record.iter().map(str::to_owned).collect());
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

    const TEXT: &str = "id,name\n1,Ada\n2,\"Grace, Rear Admiral\"\n3,Edsger\n";

    fn pages(text: &str, limit: usize) -> Vec<Vec<Vec<String>>> {
        let mut pages = Vec::new();
        let mut from = 0;
        loop {
            let page = read(Cursor::new(text), from, limit, None).unwrap();
            pages.push(page.records);
            if page.end {
                return pages;
            }
            from = page.next;
        }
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
            loop {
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
}
