use std::io::Cursor;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use laravel::config::filesystems::LocalDisk;
use laravel::storage::NotFound;

use redhaven_conveyance_csv::{Error as CsvError, Page};
use redhaven_conveyance_parquet::{Error as ParquetError, Page as Groups, Position};
use redhaven_conveyance_xlsx::{Error as XlsxError, Page as Sheet};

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
/// before that is lost, or read twice. [`Csv`], [`Xlsx`], and [`Parquet`] fail a read with
/// [`Error::SourceChanged`] when the length of their file changed, or, on a disk, its time of last
/// change.
///
/// A resume takes the feed's source once, and reads it for each batch.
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

/// A CSV text with a header row: a file, a file on a disk of the application's storage, or a text
/// in memory.
///
/// Each record names its values by the header row. Its cursor is the byte position after the
/// last record read, and the length of the text. A file whose length differs from the cursor's
/// fails the read with [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Csv;
///
/// let file = Csv::file("storage/app/imports/customers.csv");
/// let stored = Csv::disk("s3", "imports/customers.csv");
/// let text = Csv::text("Customer ID,Email\nC-1,ada@example.com\n");
/// ```
#[derive(Clone, Debug)]
pub struct Csv {
    text: Place<Arc<str>>,
}

impl Csv {
    /// The CSV file at `path`. Each read opens the file again.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            text: Place::File(path.into()),
        }
    }

    /// The CSV file at `path` on the disk `disk` of `laravel::storage`, such as an S3 bucket.
    ///
    /// A resume copies the file to a temporary file once, and reads the copy. A clone of the
    /// source has no copy yet. The cursor holds the file's time of last change, as the disk
    /// reports it.
    pub fn disk(disk: impl Into<Arc<str>>, path: impl Into<Arc<str>>) -> Self {
        Self {
            text: Place::Disk(Stored::on(disk.into(), path.into())),
        }
    }

    /// A CSV text in memory.
    pub fn text(text: impl Into<Arc<str>>) -> Self {
        Self {
            text: Place::Memory(text.into()),
        }
    }
}

impl Source for Csv {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (text, cursor, mark) = self.text.local(cursor).await?;
        let from = cursor.map(position).transpose()?;
        let page = match text {
            Local::Memory(text) => {
                redhaven_conveyance_csv::read(Cursor::new(text.as_bytes()), start(from), limit)
            }
            Local::File(path) => {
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

        Ok(marked(records(page), mark))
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

    Records {
        records: named(&headers, records),
        cursor: format!("{next}/{length}"),
        end,
    }
}

fn named(headers: &[String], records: Vec<Vec<String>>) -> Vec<Record> {
    records
        .into_iter()
        .map(|values| {
            let names = headers
                .iter()
                .cloned()
                .chain((headers.len() + 1..).map(|at| at.to_string()));
            Record::new(names.zip(values))
        })
        .collect()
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

/// A sheet of an XLSX workbook with a header row: a file, a file on a disk of the application's
/// storage, or a workbook in memory.
///
/// Each record names its values by the header row: the first row of the sheet with a value. A row
/// without a value is no record. Each value is the text of its cell: a number as its shortest
/// decimal, a date as ISO 8601, a formula as the value that the file stores for it. Its cursor is
/// the row after the last record read, and the length of the file. A file whose length differs
/// from the cursor's fails the read with [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Xlsx;
///
/// let first = Xlsx::file("storage/app/imports/customers.xlsx");
/// let named = Xlsx::file("storage/app/imports/crm.xlsx").sheet("Customers");
/// let stored = Xlsx::disk("s3", "imports/crm.xlsx").sheet("Customers");
/// ```
#[derive(Clone, Debug)]
pub struct Xlsx {
    workbook: Place<Arc<[u8]>>,
    sheet: Option<Arc<str>>,
}

impl Xlsx {
    /// The first sheet of the XLSX file at `path`. Each read opens the file again.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            workbook: Place::File(path.into()),
            sheet: None,
        }
    }

    /// The first sheet of the XLSX file at `path` on the disk `disk` of `laravel::storage`, such
    /// as an S3 bucket.
    ///
    /// A resume copies the file to a temporary file once, and reads the copy. A clone of the
    /// source has no copy yet. The cursor holds the file's time of last change, as the disk
    /// reports it.
    pub fn disk(disk: impl Into<Arc<str>>, path: impl Into<Arc<str>>) -> Self {
        Self {
            workbook: Place::Disk(Stored::on(disk.into(), path.into())),
            sheet: None,
        }
    }

    /// The first sheet of an XLSX workbook in memory.
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            workbook: Place::Memory(bytes.into()),
            sheet: None,
        }
    }

    /// The sheet of the name, in place of the first one. A workbook without it fails the read
    /// with [`Error::Unreadable`], which names the workbook's sheets.
    #[must_use]
    pub fn sheet(self, name: impl Into<Arc<str>>) -> Self {
        Self {
            workbook: self.workbook,
            sheet: Some(name.into()),
        }
    }
}

impl Source for Xlsx {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (workbook, cursor, mark) = self.workbook.local(cursor).await?;
        let from = cursor.map(row).transpose()?;
        let sheet = self.sheet.clone();
        let next = from.map_or(0, |(row, _)| row);
        #[expect(
            clippy::disallowed_methods,
            reason = "the read needs no tenant: the run read it before, and the thread gets only \
                      the workbook, the sheet and the row"
        )]
        let read = laravel::task::spawn_blocking(move || {
            let sheet = sheet.as_deref();
            match workbook {
                Local::Memory(bytes) => {
                    redhaven_conveyance_xlsx::read(Cursor::new(bytes), sheet, next, limit)
                }
                Local::File(path) => {
                    let file =
                        std::fs::File::open(&path).map_err(|error| XlsxError::Unreadable {
                            message: format!("{}: {error}", path.display()),
                        })?;
                    redhaven_conveyance_xlsx::read(file, sheet, next, limit)
                }
            }
        });
        let page = read.await?.map_err(unreadable)?;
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

        Ok(marked(sheet_records(page), mark))
    }
}

fn row(cursor: &str) -> Result<(u32, u64), Error> {
    let invalid = || Error::InvalidCursor {
        cursor: cursor.to_owned(),
    };
    let (row, length) = cursor.split_once('/').ok_or_else(invalid)?;
    let row = row.parse().map_err(|_| invalid())?;
    let length = length.parse().map_err(|_| invalid())?;
    Ok((row, length))
}

fn sheet_records(page: Sheet) -> Records {
    let Sheet {
        headers,
        records,
        next,
        end,
        length,
    } = page;

    Records {
        records: named(&headers, records),
        cursor: format!("{next}/{length}"),
        end,
    }
}

fn unreadable(error: XlsxError) -> Error {
    let message = match error {
        XlsxError::Unreadable { message } => message,
        XlsxError::NoSheet { sheet, sheets } => {
            let sheets = sheets
                .iter()
                .map(|name| format!("\"{name}\""))
                .collect::<Vec<_>>()
                .join(", ");
            match sheet {
                Some(sheet) => {
                    format!("the workbook has no sheet \"{sheet}\"; its sheets are {sheets}")
                }
                None => "the workbook has no sheet".to_owned(),
            }
        }
    };
    Error::Unreadable { record: 0, message }
}

/// A Parquet file: a file, a file on a disk of the application's storage, or a file in memory.
///
/// Each record names its values by the file's columns. Each value is the text of its column's
/// value: a number as its decimal, a decimal with its scale, a date, a time, and a timestamp as
/// ISO 8601, bytes as base64, a list, a map, or a struct as its JSON text, and a null as an empty
/// value. Its cursor is the row group and the row after the last record read, and the length of
/// the file. A read decodes only the row groups of its records. A file whose length differs from
/// the cursor's fails the read with [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Parquet;
///
/// let file = Parquet::file("storage/app/imports/customers.parquet");
/// let stored = Parquet::disk("s3", "imports/customers.parquet");
/// ```
#[derive(Clone, Debug)]
pub struct Parquet {
    file: Place<Arc<[u8]>>,
}

impl Parquet {
    /// The Parquet file at `path`. Each read opens the file again.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            file: Place::File(path.into()),
        }
    }

    /// The Parquet file at `path` on the disk `disk` of `laravel::storage`, such as an S3 bucket.
    ///
    /// A resume copies the file to a temporary file once, and reads the copy. A clone of the
    /// source has no copy yet. The cursor holds the file's time of last change, as the disk
    /// reports it.
    pub fn disk(disk: impl Into<Arc<str>>, path: impl Into<Arc<str>>) -> Self {
        Self {
            file: Place::Disk(Stored::on(disk.into(), path.into())),
        }
    }

    /// A Parquet file in memory.
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            file: Place::Memory(bytes.into()),
        }
    }
}

impl Source for Parquet {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (file, cursor, mark) = self.file.local(cursor).await?;
        let from = cursor.map(group).transpose()?;
        let position = from.map_or_else(Position::default, |(position, _)| position);
        #[expect(
            clippy::disallowed_methods,
            reason = "the read needs no tenant: the run read it before, and the thread gets only \
                      the file and the position"
        )]
        let read = laravel::task::spawn_blocking(move || match file {
            Local::Memory(bytes) => redhaven_conveyance_parquet::read_bytes(bytes, position, limit),
            Local::File(path) => {
                let file =
                    std::fs::File::open(&path).map_err(|error| ParquetError::Unreadable {
                        message: format!("{}: {error}", path.display()),
                    })?;
                redhaven_conveyance_parquet::read(file, position, limit)
            }
        });
        let page = read.await?.map_err(not_parquet)?;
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

        Ok(marked(group_records(page), mark))
    }
}

fn group(cursor: &str) -> Result<(Position, u64), Error> {
    let invalid = || Error::InvalidCursor {
        cursor: cursor.to_owned(),
    };
    let mut parts = cursor.split('/');
    let (Some(group), Some(row), Some(length), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid());
    };
    let group = group.parse().map_err(|_| invalid())?;
    let row = row.parse().map_err(|_| invalid())?;
    let length = length.parse().map_err(|_| invalid())?;
    Ok((Position { group, row }, length))
}

fn group_records(page: Groups) -> Records {
    let Groups {
        headers,
        records,
        next,
        end,
        length,
    } = page;

    Records {
        records: named(&headers, records),
        cursor: format!("{}/{}/{length}", next.group, next.row),
        end,
    }
}

fn not_parquet(error: ParquetError) -> Error {
    match error {
        ParquetError::Unreadable { message } => Error::Unreadable { record: 0, message },
        ParquetError::PastTheEnd { position, groups } => Error::SourceChanged {
            change: format!(
                "the run read up to row {} of row group {}, and the source has {groups} row groups \
                 now",
                position.row, position.group
            ),
        },
    }
}

#[derive(Clone, Debug)]
enum Place<M> {
    File(PathBuf),
    Memory(M),
    Disk(Stored),
}

enum Local<M> {
    File(PathBuf),
    Memory(M),
}

impl<M: Clone> Place<M> {
    async fn local<'a>(
        &self,
        cursor: Option<&'a str>,
    ) -> laravel::Result<(Local<M>, Option<&'a str>, Option<Arc<str>>)> {
        match self {
            Self::File(path) => Ok((Local::File(path.clone()), cursor, None)),
            Self::Memory(memory) => Ok((Local::Memory(memory.clone()), cursor, None)),
            Self::Disk(stored) => {
                let copy = stored.copy().await?;
                let cursor = cursor.map(|cursor| copy.unmarked(cursor)).transpose()?;
                Ok((
                    Local::File(copy.path.clone()),
                    cursor,
                    Some(Arc::clone(&copy.mark)),
                ))
            }
        }
    }
}

#[derive(Debug)]
struct Stored {
    disk: Arc<str>,
    path: Arc<str>,
    copy: Arc<Mutex<Option<Arc<Copy>>>>,
}

#[derive(Debug)]
struct Copy {
    path: PathBuf,
    mark: Arc<str>,
    _directory: tempfile::TempDir,
}

impl Clone for Stored {
    fn clone(&self) -> Self {
        Self::on(Arc::clone(&self.disk), Arc::clone(&self.path))
    }
}

impl Stored {
    fn on(disk: Arc<str>, path: Arc<str>) -> Self {
        Self {
            disk,
            path,
            copy: Arc::default(),
        }
    }

    async fn copy(&self) -> laravel::Result<Arc<Copy>> {
        let copied = self.copy.lock().ok().and_then(|copy| copy.clone());
        if let Some(copy) = copied {
            return Ok(copy);
        }
        let file = laravel::storage::disk(&self.disk)?
            .read_stream(&self.path)
            .await
            .map_err(|error| match error.downcast_ref::<NotFound>() {
                Some(_) => Error::Unreadable {
                    record: 0,
                    message: format!("the disk \"{}\" has no file \"{}\"", self.disk, self.path),
                }
                .into(),
                None => error,
            })?;
        let mark = file
            .metadata
            .last_modified
            .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
            .map_or_else(|| "-".to_owned(), |since| since.as_nanos().to_string());
        let directory = tempfile::tempdir()?;
        laravel::storage::build(LocalDisk::new(directory.path()))?
            .write_stream("copy", file.stream)
            .await?;
        let copy = Arc::new(Copy {
            path: directory.path().join("copy"),
            mark: mark.into(),
            _directory: directory,
        });
        if let Ok(mut slot) = self.copy.lock() {
            *slot = Some(Arc::clone(&copy));
        }
        Ok(copy)
    }
}

impl Copy {
    fn unmarked<'a>(&self, cursor: &'a str) -> Result<&'a str, Error> {
        let (cursor, mark) = cursor
            .rsplit_once('@')
            .ok_or_else(|| Error::InvalidCursor {
                cursor: cursor.to_owned(),
            })?;
        if mark != &*self.mark {
            return Err(Error::SourceChanged {
                change: format!(
                    "its time of last change was {mark}, and is {}, in nanoseconds since 1970",
                    self.mark
                ),
            });
        }
        Ok(cursor)
    }
}

fn marked(records: Records, mark: Option<Arc<str>>) -> Records {
    match mark {
        Some(mark) => Records {
            records: records.records,
            cursor: format!("{}@{mark}", records.cursor),
            end: records.end,
        },
        None => records,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy(mark: &str) -> Copy {
        let directory = tempfile::tempdir().unwrap();
        Copy {
            path: directory.path().join("copy"),
            mark: mark.into(),
            _directory: directory,
        }
    }

    #[test]
    fn the_cursor_of_a_copy_ends_with_its_mark() {
        let read = marked(
            Records::new(vec![Record::new([("a", "1")])], "12/40".into(), true),
            Some("1734630000123456789".into()),
        );

        assert_eq!(read.cursor, "12/40@1734630000123456789");
        assert_eq!(read.records, [Record::new([("a", "1")])]);
        assert!(read.end);
        assert_eq!(
            copy("1734630000123456789").unmarked(&read.cursor).ok(),
            Some("12/40")
        );
        assert_eq!(copy("-").unmarked("12/40@-").ok(), Some("12/40"));
        assert_eq!(copy("5").unmarked("a@b@5").ok(), Some("a@b"));
    }

    #[test]
    fn a_cursor_without_a_mark_is_kept_as_it_is() {
        let read = marked(Records::new(Vec::new(), "12/40".into(), false), None);

        assert_eq!(read.cursor, "12/40");
        assert!(!read.end);
    }

    #[test]
    fn a_copy_of_another_mark_is_a_change_of_the_source() {
        let error = copy("6").unmarked("12/40@5").unwrap_err();

        assert!(
            matches!(&error, Error::SourceChanged { change } if change == "its time of last change was 5, and is 6, in nanoseconds since 1970"),
            "{error:?}"
        );
        assert!(
            matches!(copy("6").unmarked("12/40"), Err(Error::InvalidCursor { cursor }) if cursor == "12/40"),
        );
    }

    #[test]
    fn a_cursor_of_a_parquet_file_is_a_row_group_a_row_and_the_length_of_the_file() {
        assert_eq!(
            group("2/1/40").ok(),
            Some((Position { group: 2, row: 1 }, 40))
        );
        for other in [
            "", "2", "2/1", "2/1/", "/1/40", "2//40", "a/1/40", "2/a/40", "2/1/a", "2/1/40/1",
            "-1/1/40",
        ] {
            assert!(
                matches!(group(other), Err(Error::InvalidCursor { cursor }) if cursor == other),
                "{other}"
            );
        }
    }

    #[test]
    fn a_position_past_the_end_of_a_parquet_file_is_a_change_of_the_source() {
        let error = not_parquet(ParquetError::PastTheEnd {
            position: Position { group: 3, row: 1 },
            groups: 2,
        });

        assert!(
            matches!(&error, Error::SourceChanged { change } if change == "the run read up to row 1 of row group 3, and the source has 2 row groups now"),
            "{error:?}"
        );
    }

    #[test]
    fn a_cursor_of_a_sheet_is_a_row_and_the_length_of_the_file() {
        assert_eq!(row("12/40").ok(), Some((12, 40)));
        assert_eq!(row("41/40").ok(), Some((41, 40)));
        for other in [
            "",
            "12",
            "12/",
            "/40",
            "a/40",
            "12/40/1",
            "-1/40",
            "4294967296/40",
        ] {
            assert!(
                matches!(row(other), Err(Error::InvalidCursor { cursor }) if cursor == other),
                "{other}"
            );
        }
    }

    #[test]
    fn a_missing_sheet_names_the_sheets_of_the_workbook() {
        let error = unreadable(XlsxError::NoSheet {
            sheet: Some("Orders".into()),
            sheets: vec!["Customers".into(), "Plans".into()],
        });

        assert!(
            matches!(&error, Error::Unreadable { record: 0, message } if message == "the workbook has no sheet \"Orders\"; its sheets are \"Customers\", \"Plans\""),
            "{error:?}"
        );
    }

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
