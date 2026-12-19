use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;

use redhaven_conveyance_csv::{Error as CsvError, Page};

use crate::error::Error;
use crate::record::Record;

/// Where the records of a feed come from.
///
/// A read takes the cursor that the last read returned, or `None` at the start, and returns the
/// next records. A run keeps the cursor in its checkpoint, so a run that stops resumes at the
/// next record. Conveyance stages the records of a read before it applies any of them. So a
/// source's records may come from a file that goes away, or from a page of an API that expires,
/// once they are staged.
///
/// A source gives the same records from a cursor until a run stages them. A record that changes
/// before that is lost, or read twice. [`Csv`] fails a read with [`Error::SourceChanged`] when the
/// length of its file changed.
pub trait Source: Send + Sync {
    /// Reads at most `limit` records after `cursor`.
    ///
    /// # Errors
    ///
    /// The source's own error. The run stops, and keeps its checkpoint, so a later resume reads
    /// from the same cursor again.
    fn read(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> impl Future<Output = laravel::Result<Records>> + Send;
}

/// The records of one read of a [`Source`].
#[derive(Debug)]
#[non_exhaustive]
pub struct Records {
    /// The records, in the order of the source.
    pub records: Vec<Record>,
    /// The cursor after the last record. The next read starts there.
    pub cursor: String,
    /// The source has no records after these.
    pub end: bool,
}

impl Records {
    /// The records of a read, with the cursor after them, and whether the source ends after them.
    #[must_use]
    pub fn new(records: Vec<Record>, cursor: String, end: bool) -> Self {
        Self {
            records,
            cursor,
            end,
        }
    }
}

/// A CSV text with a header row: a file, or a text in memory.
///
/// Each record names its values by the header row. Its cursor is the byte position after the
/// last record read, and the length of the text. A file whose length differs from the cursor's
/// fails the read with [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Csv;
///
/// let file = Csv::file("storage/app/imports/customers.csv");
/// let text = Csv::text("Customer ID,Email\nC-1,ada@example.com\n");
/// ```
#[derive(Clone, Debug)]
pub struct Csv {
    text: Text,
}

#[derive(Clone, Debug)]
enum Text {
    File(PathBuf),
    Memory(Arc<str>),
}

impl Csv {
    /// The CSV file at `path`. Each read opens the file again.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            text: Text::File(path.into()),
        }
    }

    /// A CSV text in memory.
    pub fn text(text: impl Into<Arc<str>>) -> Self {
        Self {
            text: Text::Memory(text.into()),
        }
    }
}

impl Source for Csv {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let from = cursor.map(position).transpose()?;
        let page = match &self.text {
            Text::Memory(text) => {
                redhaven_conveyance_csv::read(Cursor::new(text.as_bytes()), start(from), limit)
            }
            Text::File(path) => {
                let path = path.clone();
                let from = start(from);
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the read needs no tenant: the run read it before, and the thread gets \
                              only the path and the position"
                )]
                let read = laravel::task::spawn_blocking(move || {
                    let file =
                        std::fs::File::open(&path).map_err(|error| CsvError::Unreadable {
                            line: 0,
                            message: format!("{}: {error}", path.display()),
                        })?;
                    redhaven_conveyance_csv::read(file, from, limit)
                });
                read.await?
            }
        };
        let page = page.map_err(refused)?;
        if let Some((_, length)) = from
            && length != page.length
        {
            return Err(Error::SourceChanged {
                change: format!(
                    "its length was {length} bytes, and is {} bytes",
                    page.length
                ),
            }
            .into());
        }

        Ok(records(page))
    }
}

fn start(from: Option<(u64, u64)>) -> u64 {
    from.map_or(0, |(position, _)| position)
}

fn position(cursor: &str) -> Result<(u64, u64), Error> {
    let invalid = || Error::InvalidCursor {
        cursor: cursor.to_owned(),
    };
    let (position, length) = cursor.split_once('/').ok_or_else(invalid)?;
    let position = position.parse().map_err(|_| invalid())?;
    let length = length.parse().map_err(|_| invalid())?;
    if position > length {
        return Err(invalid());
    }
    Ok((position, length))
}

fn records(page: Page) -> Records {
    let Page {
        headers,
        records,
        next,
        end,
        length,
    } = page;
    let records = records.into_iter().map(|values| {
        let names = headers
            .iter()
            .cloned()
            .chain((headers.len() + 1..).map(|at| at.to_string()));
        Record::new(names.zip(values))
    });

    Records {
        records: records.collect(),
        cursor: format!("{next}/{length}"),
        end,
    }
}

fn refused(error: CsvError) -> Error {
    match error {
        CsvError::Unreadable { line, message } => Error::Unreadable {
            record: line.saturating_sub(1),
            message,
        },
        CsvError::PastTheEnd { position, length } => Error::SourceChanged {
            change: format!(
                "the run read up to byte {position}, and the source has {length} bytes now"
            ),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_is_a_position_and_the_length_of_the_text() {
        assert_eq!(position("12/40").ok(), Some((12, 40)));
        assert_eq!(position("40/40").ok(), Some((40, 40)));
        for other in ["", "12", "12/", "/40", "a/40", "41/40", "12/40/1", "-1/40"] {
            assert!(
                matches!(position(other), Err(Error::InvalidCursor { cursor }) if cursor == other),
                "{other}"
            );
        }
    }

    #[test]
    fn a_value_past_the_headers_is_named_by_its_column() {
        let page = Page {
            headers: vec!["a".into()],
            records: vec![vec!["1".into(), "2".into(), "3".into()]],
            next: 9,
            end: true,
            length: 9,
        };

        let read = records(page);

        assert_eq!(
            read.records,
            [Record::new([("a", "1"), ("2", "2"), ("3", "3")])]
        );
        assert_eq!(read.cursor, "9/9");
    }

    #[test]
    fn a_line_of_the_text_is_the_number_of_its_record_after_the_headers() {
        let error = refused(CsvError::Unreadable {
            line: 3,
            message: "bad".into(),
        });

        assert!(
            matches!(error, Error::Unreadable { record: 2, .. }),
            "{error:?}"
        );
    }
}
