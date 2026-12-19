//! Internal to `redhaven-conveyance`, and not for direct use. An application adds
//! `redhaven-conveyance`, and it brings this crate with it.
//!
//! Reads the records of a CSV text from a byte position. A page holds the header row, the records
//! after the position, and the position after the last record. So a run that stops resumes at
//! the position of its checkpoint, and reads each record once.
//!
//! The crate knows nothing of runs, tenants, or the framework. So the compiler keeps the rest of
//! `redhaven-conveyance` out of it.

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

use std::io::{Read, Seek, SeekFrom};

/// The records of one read, from [`read`].
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    /// The names of the header row, in order.
    pub headers: Vec<String>,
    /// The records after the position, in order, at most as many as the read asked for. A
    /// record's values follow the order of the headers. A record can have fewer or more values
    /// than the headers.
    pub records: Vec<Vec<String>>,
    /// The byte position after the last record of the page. The next read starts there.
    pub next: u64,
    /// The text ends after the page: a read from `next` has no records.
    pub end: bool,
    /// The length of the whole text, in bytes.
    pub length: u64,
}

/// Why a read stopped.
#[derive(Debug)]
pub enum Error {
    /// A record isn't UTF-8, or the text can't be read.
    Unreadable {
        /// The line of the record, from 1, or 0 when the read failed before a record.
        line: u64,
        /// What the parser said.
        message: String,
    },
    /// The position is past the end of the text, so the text is shorter than when the position
    /// was read.
    PastTheEnd {
        /// The position.
        position: u64,
        /// The length of the text.
        length: u64,
    },
}

/// Reads at most `limit` records of `text` that start at the byte position `from`. A position of 0
/// is the first record after the header row. The header row is read each time.
///
/// ```
/// use std::io::Cursor;
///
/// let text = "id,name\n1,Ada\n2,Grace\n3,Edsger\n";
/// let first = redhaven_conveyance_csv::read(Cursor::new(text), 0, 2).unwrap();
/// assert_eq!(first.records, [["1", "Ada"], ["2", "Grace"]]);
///
/// let rest = redhaven_conveyance_csv::read(Cursor::new(text), first.next, 2).unwrap();
/// assert_eq!(rest.records, [["3", "Edsger"]]);
/// assert!(rest.end);
/// ```
///
/// # Errors
///
/// [`Error::Unreadable`] when a record isn't UTF-8 or the text can't be read, and
/// [`Error::PastTheEnd`] when `from` is past the end of the text.
pub fn read<R: Read + Seek>(mut text: R, from: u64, limit: usize) -> Result<Page, Error> {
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
    text.rewind().map_err(|error| unreadable(0, &error))?;
    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .has_headers(true)
        .from_reader(text);
    let headers = reader
        .headers()
        .map_err(|error| unreadable(1, &error))?
        .iter()
        .map(str::to_owned)
        .collect();
    let mut start = reader.position().clone();
    start.set_byte(from.max(start.byte()));
    reader.seek(start).map_err(|error| unreadable(0, &error))?;

    let mut records = Vec::new();
    let mut record = csv::StringRecord::new();
    let mut next = reader.position().byte();
    while records.len() < limit {
        let more = reader
            .read_record(&mut record)
            .map_err(|error| parse_error(&error))?;
        if !more {
            break;
        }
        records.push(record.iter().map(str::to_owned).collect());
        next = reader.position().byte();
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
            let page = read(Cursor::new(text), from, limit).unwrap();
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
    fn a_page_that_ends_on_the_last_record_ends_the_text() {
        let page = read(Cursor::new(TEXT), 0, 3).unwrap();

        assert!(page.end);
        assert_eq!(page.next, page.length);
        assert_eq!(page.headers, ["id", "name"]);
    }

    #[test]
    fn a_page_before_the_last_record_doesn_t_end_the_text() {
        let page = read(Cursor::new(TEXT), 0, 2).unwrap();

        assert!(!page.end);
        assert!(page.next < page.length);
    }

    #[test]
    fn a_text_without_a_last_newline_and_a_text_without_records_end() {
        let page = read(Cursor::new("id,name\n1,Ada"), 0, 5).unwrap();
        assert_eq!(page.records, [["1", "Ada"]]);
        assert!(page.end);

        let empty = read(Cursor::new("id,name\n"), 0, 5).unwrap();
        assert_eq!(empty.records, Vec::<Vec<String>>::new());
        assert!(empty.end);
    }

    #[test]
    fn a_record_can_have_fewer_or_more_values_than_the_headers() {
        let page = read(Cursor::new("a,b\n1\n1,2,3\n"), 0, 5).unwrap();

        assert_eq!(page.records, [vec!["1"], vec!["1", "2", "3"]]);
    }

    #[test]
    fn a_read_at_the_end_of_the_text_has_no_records_and_ends() {
        let length = TEXT.len() as u64;
        let page = read(Cursor::new(TEXT), length, 1).unwrap();

        assert_eq!(page.records, Vec::<Vec<String>>::new());
        assert_eq!((page.next, page.end, page.length), (length, true, length));
    }

    #[test]
    fn a_position_past_the_end_is_refused() {
        let error = read(Cursor::new(TEXT), 1_000, 1).unwrap_err();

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

        let error = read(Cursor::new(text), 0, 5).unwrap_err();

        assert!(
            matches!(error, Error::Unreadable { line: 3, .. }),
            "{error:?}"
        );
    }
}
