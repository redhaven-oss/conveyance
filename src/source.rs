use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laravel::config::filesystems::LocalDisk;
use laravel::db::{self, Decode, FromRow, Row, col};
use laravel::http::client::reqwest::Url;
use laravel::http::client::{self, Error as ClientError, PendingRequest};
use laravel::numeric::Decimal;
use laravel::storage::{Disk, NotFound};
use laravel::str::Uuid;
use laravel::stream::{BoxStream, StreamExt};
use laravel::time::Timestamp;
use laravel::time::civil::{Date, DateTime, Time};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::csv::{Error as CsvError, Headers, Page};
use crate::error::Error;
use crate::parquet::{Error as ParquetError, Page as Groups, Position};
use crate::record::Record;
use crate::rest::{Error as RestError, Page as RestPage};
use crate::sftp::{Connection, Error as SftpError, File as RemoteFile, Login, Server as SftpLogin};
use crate::xlsx::{Error as XlsxError, Page as Sheet};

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
/// [`Error::SourceChanged`] when the length of their file changed, or its time of last change.
///
/// A resume takes the feed's source once, and reads it for each batch.
///
/// [`map`](Source::map) changes each record of a source before the run stages it.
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

    /// The source whose records are this source's, each changed by `map` before the run stages
    /// it. The cursor is this source's.
    ///
    /// A record changes only by `map`, and the staging keeps the changed record. Give `map` the
    /// same result for the same record, as a resume reads the records after its checkpoint again.
    /// A record that a feed rejects goes to the quarantine from its `input`, not from `map`.
    ///
    /// ```
    /// use redhaven_conveyance::{Csv, Mapped, Source};
    ///
    /// let source: Mapped<Csv> = Csv::file("customers.csv").map(|record| {
    ///     let email = record.get("Email").unwrap_or_default().trim().to_lowercase();
    ///     record.with("Email", email)
    /// });
    /// ```
    fn map(self, map: impl Fn(Record) -> Record + Send + Sync + 'static) -> Mapped<Self>
    where
        Self: Sized,
    {
        Mapped {
            source: self,
            map: Arc::new(map),
        }
    }
}

/// A source whose records another source gives, each changed by a function, from
/// [`Source::map`].
///
/// A feed names it as `Mapped<Csv>`, whatever the function.
#[derive(Clone)]
pub struct Mapped<S> {
    source: S,
    map: Arc<dyn Fn(Record) -> Record + Send + Sync>,
}

impl<S: Source> Source for Mapped<S> {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let read = self.source.read(cursor, limit).await?;
        let records = read.records.into_iter().map(|record| (self.map)(record));

        Ok(Records::new(records.collect(), read.cursor, read.end))
    }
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

/// A CSV text with a header row: a file, a file on a disk of the application's storage, a file on
/// an SFTP server, or a text in memory.
///
/// Each record names its values by the header row. Its cursor is the byte position after the
/// last record read, and the length of the text. The cursor of a file also holds its time of last
/// change. A file whose length or time differs from the cursor's fails the read with
/// [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Csv;
///
/// let file = Csv::file("storage/app/imports/customers.csv");
/// let stored = Csv::disk("s3", "imports/customers.csv");
/// # let server = redhaven_conveyance::Sftp::server("sftp.example.com", "ssh-ed25519 AAAA").password("imports", "");
/// let remote = Csv::sftp(&server, "exports/customers.csv");
/// let text = Csv::text("Customer ID,Email\nC-1,ada@example.com\n");
/// ```
#[derive(Debug)]
pub struct Csv {
    text: Place<Arc<str>>,
    headers: Mutex<Option<Arc<Headers>>>,
}

impl Clone for Csv {
    fn clone(&self) -> Self {
        Self::at(self.text.clone())
    }
}

impl Csv {
    /// The CSV file at `path`. Each read opens the file again, and checks its time of last change.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self::at(Place::File(path.into()))
    }

    /// The CSV file at `path` on the disk `disk` of `laravel::storage`, such as an S3 bucket.
    ///
    /// A resume of a file on an S3 or Laravel Cloud disk signs a URL of the file once, for a day,
    /// and each read asks for the bytes from the checkpoint, and for those that the file's parser
    /// needs. A read after the file changed during the resume fails with [`Error::Unreadable`]. A
    /// resume of a file on a local disk copies it to a temporary file once, and reads the copy. A
    /// clone of the source has neither yet. The cursor holds the file's time of last change, as
    /// the disk reports it.
    pub fn disk(disk: impl Into<Arc<str>>, path: impl Into<Arc<str>>) -> Self {
        Self::at(Place::Disk(Stored::on(disk.into(), path.into())))
    }

    /// The CSV file at `path` on the SFTP server `server`.
    ///
    /// A resume connects once, and reads the file from the checkpoint for each batch. It reads
    /// the header row once. The cursor holds the file's time of last change, as the server
    /// reports it.
    pub fn sftp(server: &Sftp, path: impl Into<Arc<str>>) -> Self {
        Self::at(Place::Sftp(Remote::on(server.clone(), path.into())))
    }

    /// A CSV text in memory.
    pub fn text(text: impl Into<Arc<str>>) -> Self {
        Self::at(Place::Memory(text.into()))
    }

    fn at(text: Place<Arc<str>>) -> Self {
        Self {
            text,
            headers: Mutex::default(),
        }
    }
}

impl Source for Csv {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (text, cursor, mark) = self.text.local(cursor).await?;
        let from = cursor.map(position).transpose()?;
        let next = start(from);
        let known = self.headers.lock().ok().and_then(|headers| headers.clone());
        #[expect(
            clippy::disallowed_methods,
            reason = "the read needs no tenant: the run read it before, and the thread gets only \
                      the text and the position"
        )]
        let read = laravel::task::spawn_blocking(move || {
            let known = known.as_deref();
            match text {
                Local::Memory(text) => {
                    crate::csv::read(Cursor::new(text.as_bytes()), next, limit, known)
                }
                Local::File(path) => {
                    let file =
                        std::fs::File::open(&path).map_err(|error| CsvError::Unreadable {
                            line: 0,
                            message: format!("{}: {error}", path.display()),
                        })?;
                    crate::csv::read(file, next, limit, known)
                }
                Local::Remote(file) => crate::csv::read(buffered(file), next, limit, known),
            }
        });
        let page = read.await?.map_err(refused)?;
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
        if let Ok(mut headers) = self.headers.lock() {
            *headers = Some(Arc::new(page.headers.clone()));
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
        records: named(&headers.names, records),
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
/// storage, a file on an SFTP server, or a workbook in memory.
///
/// Each record names its values by the header row: the first row of the sheet with a value. A row
/// without a value is no record. Each value is the text of its cell: a number as its shortest
/// decimal, a date as ISO 8601, a formula as the value that the file stores for it. Its cursor is
/// the row after the last record read, the length of the file, and its time of last change. A
/// file whose length or time differs from the cursor's fails the read with
/// [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Xlsx;
///
/// let first = Xlsx::file("storage/app/imports/customers.xlsx");
/// let named = Xlsx::file("storage/app/imports/crm.xlsx").sheet("Customers");
/// let stored = Xlsx::disk("s3", "imports/crm.xlsx").sheet("Customers");
/// ```
#[derive(Debug)]
pub struct Xlsx {
    workbook: Place<Arc<[u8]>>,
    sheet: Option<Arc<str>>,
    parked: Parked<u32, Sheet, XlsxError>,
}

impl Clone for Xlsx {
    fn clone(&self) -> Self {
        Self {
            workbook: self.workbook.clone(),
            sheet: self.sheet.clone(),
            parked: Parked::default(),
        }
    }
}

impl Xlsx {
    /// The first sheet of the XLSX file at `path`. A resume opens the file once, and each read
    /// goes on from where the last read stopped. Each read checks the file's time of last change.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            workbook: Place::File(path.into()),
            sheet: None,
            parked: Parked::default(),
        }
    }

    /// The first sheet of the XLSX file at `path` on the disk `disk` of `laravel::storage`, such
    /// as an S3 bucket.
    ///
    /// A resume of a file on an S3 or Laravel Cloud disk signs a URL of the file once, for a day,
    /// and each read asks for the bytes from the checkpoint, and for those that the file's parser
    /// needs. A read after the file changed during the resume fails with [`Error::Unreadable`]. A
    /// resume of a file on a local disk copies it to a temporary file once, and reads the copy. A
    /// clone of the source has neither yet. The cursor holds the file's time of last change, as
    /// the disk reports it.
    pub fn disk(disk: impl Into<Arc<str>>, path: impl Into<Arc<str>>) -> Self {
        Self {
            workbook: Place::Disk(Stored::on(disk.into(), path.into())),
            sheet: None,
            parked: Parked::default(),
        }
    }

    /// The first sheet of the XLSX file at `path` on the SFTP server `server`.
    ///
    /// A resume connects once, and opens the file once. The cursor holds the file's time
    /// of last change, as the server reports it.
    pub fn sftp(server: &Sftp, path: impl Into<Arc<str>>) -> Self {
        Self {
            workbook: Place::Sftp(Remote::on(server.clone(), path.into())),
            sheet: None,
            parked: Parked::default(),
        }
    }

    /// The first sheet of an XLSX workbook in memory.
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            workbook: Place::Memory(bytes.into()),
            sheet: None,
            parked: Parked::default(),
        }
    }

    /// The sheet of the name, in place of the first one. A workbook without it fails the read
    /// with [`Error::Unreadable`], which names the workbook's sheets.
    #[must_use]
    pub fn sheet(self, name: impl Into<Arc<str>>) -> Self {
        Self {
            workbook: self.workbook,
            sheet: Some(name.into()),
            parked: Parked::default(),
        }
    }
}

impl Source for Xlsx {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (workbook, cursor, mark) = self.workbook.local(cursor).await?;
        let from = cursor.map(row).transpose()?;
        let next = from.map_or(0, |(row, _)| row);
        let (page, requests) = self
            .parked
            .ask(
                next,
                limit,
                || self.serve(workbook, next),
                || XlsxError::Unreadable {
                    message: STOPPED.to_owned(),
                },
            )
            .await;
        let page = page.map_err(unreadable)?;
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
        if !page.end {
            self.parked.park(page.next, requests);
        }

        Ok(marked(sheet_records(page), mark))
    }
}

impl Xlsx {
    fn serve(
        &self,
        workbook: Local<Arc<[u8]>>,
        from: u32,
    ) -> mpsc::Sender<Asked<Sheet, XlsxError>> {
        let (requests, served) = mpsc::channel();
        let sheet = self.sheet.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "the reader needs no tenant: the run read it before, and the thread gets only \
                      the workbook, the sheet and the row"
        )]
        let _reader = laravel::task::spawn_blocking(move || {
            let sheet = sheet.as_deref();
            match workbook {
                Local::Memory(bytes) => {
                    crate::xlsx::serve(Ok(Cursor::new(bytes)), sheet, from, &served);
                }
                Local::File(path) => {
                    let file = std::fs::File::open(&path).map_err(|error| XlsxError::Unreadable {
                        message: format!("{}: {error}", path.display()),
                    });
                    crate::xlsx::serve(file, sheet, from, &served);
                }
                Local::Remote(file) => crate::xlsx::serve(Ok(buffered(file)), sheet, from, &served),
            }
        });
        requests
    }
}

const STOPPED: &str = "the reader of the file stopped";

type Asked<P, E> = (usize, oneshot::Sender<Result<P, E>>);

type Reader<K, P, E> = Option<(K, mpsc::Sender<Asked<P, E>>)>;

#[derive(Debug)]
struct Parked<K, P, E>(Mutex<Reader<K, P, E>>);

impl<K, P, E> Default for Parked<K, P, E> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<K: std::marker::Copy + PartialEq, P, E> Parked<K, P, E> {
    async fn ask(
        &self,
        from: K,
        limit: usize,
        start: impl FnOnce() -> mpsc::Sender<Asked<P, E>>,
        stopped: impl Fn() -> E,
    ) -> (Result<P, E>, mpsc::Sender<Asked<P, E>>) {
        let requests = self.take(from).unwrap_or_else(start);
        let (reply, page) = oneshot::channel();
        let page = match requests.send((limit, reply)) {
            Ok(()) => page.await.unwrap_or_else(|_| Err(stopped())),
            Err(_) => Err(stopped()),
        };
        (page, requests)
    }

    fn take(&self, from: K) -> Option<mpsc::Sender<Asked<P, E>>> {
        let mut parked = self.0.lock().ok()?;
        match parked.take() {
            Some((next, requests)) if next == from => Some(requests),
            _ => None,
        }
    }

    fn park(&self, next: K, requests: mpsc::Sender<Asked<P, E>>) {
        if let Ok(mut parked) = self.0.lock() {
            *parked = Some((next, requests));
        }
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

/// A Parquet file: a file, a file on a disk of the application's storage, a file on an SFTP server,
/// or a file in memory.
///
/// Each record names its values by the file's columns. Each value is the text of its column's
/// value: a number as its decimal, a decimal with its scale, a date, a time, and a timestamp as
/// ISO 8601, bytes as base64, a list, a map, or a struct as its JSON text, and a null as an empty
/// value. Its cursor is the row group and the row after the last record read, and the length of
/// the file, and its time of last change. A read decodes only the row groups of its records. A file
/// whose length or time differs from the cursor's fails the read with [`Error::SourceChanged`].
///
/// ```
/// use redhaven_conveyance::Parquet;
///
/// let file = Parquet::file("storage/app/imports/customers.parquet");
/// let stored = Parquet::disk("s3", "imports/customers.parquet");
/// ```
#[derive(Debug)]
pub struct Parquet {
    file: Place<Arc<[u8]>>,
    parked: Parked<Position, Groups, ParquetError>,
}

impl Clone for Parquet {
    fn clone(&self) -> Self {
        Self {
            file: self.file.clone(),
            parked: Parked::default(),
        }
    }
}

impl Parquet {
    /// The Parquet file at `path`. A resume opens the file once, and each read goes on from where
    /// the last read stopped. Each read checks the file's time of last change.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self {
            file: Place::File(path.into()),
            parked: Parked::default(),
        }
    }

    /// The Parquet file at `path` on the disk `disk` of `laravel::storage`, such as an S3 bucket.
    ///
    /// A resume of a file on an S3 or Laravel Cloud disk signs a URL of the file once, for a day,
    /// and each read asks for the bytes from the checkpoint, and for those that the file's parser
    /// needs. A read after the file changed during the resume fails with [`Error::Unreadable`]. A
    /// resume of a file on a local disk copies it to a temporary file once, and reads the copy. A
    /// clone of the source has neither yet. The cursor holds the file's time of last change, as
    /// the disk reports it.
    pub fn disk(disk: impl Into<Arc<str>>, path: impl Into<Arc<str>>) -> Self {
        Self {
            file: Place::Disk(Stored::on(disk.into(), path.into())),
            parked: Parked::default(),
        }
    }

    /// The Parquet file at `path` on the SFTP server `server`.
    ///
    /// A resume connects once, and opens the file once: it reads the footer once, and each row
    /// group once. The cursor holds the file's time of last change, as the server reports it.
    pub fn sftp(server: &Sftp, path: impl Into<Arc<str>>) -> Self {
        Self {
            file: Place::Sftp(Remote::on(server.clone(), path.into())),
            parked: Parked::default(),
        }
    }

    /// A Parquet file in memory.
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            file: Place::Memory(bytes.into()),
            parked: Parked::default(),
        }
    }
}

impl Source for Parquet {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (file, cursor, mark) = self.file.local(cursor).await?;
        let from = cursor.map(group).transpose()?;
        let position = from.map_or_else(Position::default, |(position, _)| position);
        let (page, requests) = self
            .parked
            .ask(
                position,
                limit,
                || serve_parquet(file, position),
                || ParquetError::Unreadable {
                    message: STOPPED.to_owned(),
                },
            )
            .await;
        let page = page.map_err(not_parquet)?;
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

        if !page.end {
            self.parked.park(page.next, requests);
        }

        Ok(marked(group_records(page), mark))
    }
}

fn serve_parquet(
    file: Local<Arc<[u8]>>,
    from: Position,
) -> mpsc::Sender<Asked<Groups, ParquetError>> {
    let (requests, served) = mpsc::channel();
    #[expect(
        clippy::disallowed_methods,
        reason = "the reader needs no tenant: the run read it before, and the thread gets only \
                  the file and the position"
    )]
    let _reader = laravel::task::spawn_blocking(move || match file {
        Local::Memory(bytes) => crate::parquet::serve_bytes(bytes, from, &served),
        Local::File(path) => {
            let file = std::fs::File::open(&path).map_err(|error| ParquetError::Unreadable {
                message: format!("{}: {error}", path.display()),
            });
            crate::parquet::serve_file(file, from, &served);
        }
        Local::Remote(file) => crate::parquet::serve_seekable(buffered(file), from, &served),
    });
    requests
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

/// The pages of a REST API: each JSON object of a page is a record, flattened to its fields.
///
/// A source starts from a request of `laravel::http::client`, with its URL, its auth, and its
/// headers. Each read sends the request for a page. A page names the next page by its `Link`
/// header, by a page number, or by a cursor of its body. A nested object's fields are named by
/// their path, such as `address.city`. Its cursor is the page, and the number of its records
/// read. A failed request fails the read, so a resume sends the request for the same page again.
///
/// A resume fetches each page once: the reads of one page share it. A read from another page
/// fetches that page. A page that loses a record read before fails the read with
/// [`Error::SourceChanged`]. A record that moves to another page is lost, or read twice. The
/// checkpoint holds the next page's URL or cursor, as the API sent it.
///
/// ```
/// use laravel::http::client;
/// use redhaven_conveyance::Rest;
///
/// let linked = Rest::new(client::get("https://api.example.com/customers").token("secret"));
/// let numbered = Rest::new(client::get("https://api.example.com/customers"))
///     .records("/data")
///     .page_number("page");
/// let cursored = Rest::new(client::get("https://api.example.com/customers"))
///     .records("/data")
///     .page_cursor("cursor", "/meta/next_cursor");
/// ```
#[derive(Debug)]
pub struct Rest {
    request: PendingRequest,
    records: Arc<str>,
    pages: Pages,
    fetched: Mutex<Option<Arc<Fetched>>>,
}

impl Clone for Rest {
    fn clone(&self) -> Self {
        Self {
            request: self.request.clone(),
            records: Arc::clone(&self.records),
            pages: self.pages.clone(),
            fetched: Mutex::default(),
        }
    }
}

#[derive(Debug)]
struct Fetched {
    page: String,
    records: Vec<Vec<(String, String)>>,
    next: Option<String>,
}

#[derive(Clone, Debug)]
enum Pages {
    Link,
    Number { query: Arc<str> },
    Cursor { query: Arc<str>, next: Arc<str> },
}

impl Rest {
    /// The API that `request` reads. Its body is the array of records, and its `Link` header
    /// names the next page by `rel="next"`. A next URL keeps the request's options, and its
    /// query parameters too, but those that the next URL already has.
    pub fn new(request: PendingRequest) -> Self {
        Self {
            request,
            records: Arc::from(""),
            pages: Pages::Link,
            fetched: Mutex::default(),
        }
    }

    /// The records are the array at the JSON pointer `pointer` of the body, such as `/data`.
    #[must_use]
    pub fn records(mut self, pointer: impl Into<Arc<str>>) -> Self {
        self.records = pointer.into();
        self
    }

    /// The next page is the query parameter `query`, such as `page`, with the next number. The
    /// first request has no such parameter, and reads page 1. A page without records is the
    /// last.
    #[must_use]
    pub fn page_number(mut self, query: impl Into<Arc<str>>) -> Self {
        self.pages = Pages::Number {
            query: query.into(),
        };
        self
    }

    /// The next page is the query parameter `query`, such as `cursor`, with the text at the JSON
    /// pointer `next` of the body, such as `/meta/next_cursor`. A page whose `next` is missing,
    /// null, or empty is the last.
    #[must_use]
    pub fn page_cursor(mut self, query: impl Into<Arc<str>>, next: impl Into<Arc<str>>) -> Self {
        self.pages = Pages::Cursor {
            query: query.into(),
            next: next.into(),
        };
        self
    }
}

impl Source for Rest {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (read, page) = cursor.map_or(Ok((0, "")), on_page)?;
        let kept = self
            .fetched
            .lock()
            .ok()
            .and_then(|fetched| fetched.clone())
            .filter(|fetched| fetched.page == page);
        let fetched = if let Some(fetched) = kept {
            fetched
        } else {
            let fetched = Arc::new(self.fetch(cursor, page).await?);
            if let Ok(mut slot) = self.fetched.lock() {
                *slot = Some(Arc::clone(&fetched));
            }
            fetched
        };
        let Fetched { records, next, .. } = &*fetched;
        if read > records.len() {
            return Err(Error::SourceChanged {
                change: format!(
                    "its page had {read} records or more, and has {} records",
                    records.len()
                ),
            }
            .into());
        }
        let length = records.len();
        let records: Vec<Record> = records
            .iter()
            .skip(read)
            .take(limit)
            .cloned()
            .map(Record::new)
            .collect();
        let read = read + records.len();

        Ok(match next {
            Some(next) if read == length => Records::new(records, format!("0 {next}"), false),
            _ => Records::new(records, format!("{read} {page}"), read == length),
        })
    }
}

impl Rest {
    async fn fetch(&self, cursor: Option<&str>, page: &str) -> laravel::Result<Fetched> {
        let request = match (&self.pages, page) {
            (_, "") => self.request.clone(),
            (Pages::Link, url) => self.request.request(
                self.request.method().clone(),
                unrepeated(&self.request, url),
            ),
            (Pages::Number { query } | Pages::Cursor { query, .. }, page) => {
                self.request.clone().query([(&**query, page)])
            }
        };
        let response = request.ensure_successful().send().await?;
        let url = response.url();
        let next_at = match &self.pages {
            Pages::Cursor { next, .. } => Some(&**next),
            Pages::Link | Pages::Number { .. } => None,
        };
        let RestPage { records, next } =
            crate::rest::page(response.bytes(), &self.records, next_at)
                .map_err(|error| not_records(&error, url))?;
        let next = match &self.pages {
            Pages::Link => response
                .header("link")
                .and_then(crate::rest::next_link)
                .map(|link| linked(url, link))
                .transpose()?,
            Pages::Number { .. } if records.is_empty() => None,
            Pages::Number { .. } => Some(next_number(cursor, page)?),
            Pages::Cursor { .. } => next,
        };
        Ok(Fetched {
            page: page.to_owned(),
            records,
            next,
        })
    }
}

fn unrepeated(request: &PendingRequest, next: &str) -> String {
    let own = request
        .request(request.method().clone(), "http://localhost/")
        .url()
        .ok();
    let (Some(own), Ok(mut next)) = (own, Url::parse(next)) else {
        return next.to_owned();
    };
    let mut own: Vec<&str> = own.query().unwrap_or_default().split('&').collect();
    let kept: Vec<&str> = next
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|pair| {
            own.iter()
                .position(|own| own == pair)
                .map(|at| own.swap_remove(at))
                .is_none()
        })
        .collect();
    let kept = kept.join("&");
    next.set_query(
        Some(&kept)
            .filter(|kept| !kept.is_empty())
            .map(String::as_str),
    );
    next.into()
}

fn on_page(cursor: &str) -> Result<(usize, &str), Error> {
    cursor
        .split_once(' ')
        .and_then(|(read, page)| Some((read.parse().ok()?, page)))
        .ok_or_else(|| Error::InvalidCursor {
            cursor: cursor.to_owned(),
        })
}

fn next_number(cursor: Option<&str>, page: &str) -> Result<String, Error> {
    if page.is_empty() {
        return Ok("2".to_owned());
    }
    page.parse::<u64>()
        .ok()
        .and_then(|page| page.checked_add(1))
        .map(|next| next.to_string())
        .ok_or_else(|| Error::InvalidCursor {
            cursor: cursor.unwrap_or_default().to_owned(),
        })
}

fn linked(url: &str, link: &str) -> Result<String, Error> {
    Url::parse(url)
        .and_then(|url| url.join(link))
        .map(String::from)
        .map_err(|error| Error::Unreadable {
            record: 0,
            message: format!(
                "the `Link` header of {} names the next page \"{link}\", which isn't a URL: {error}",
                without_query(url)
            ),
        })
}

fn not_records(error: &RestError, url: &str) -> Error {
    let url = without_query(url);
    let message = match error {
        RestError::NotJson { message } => format!("the response of {url} isn't JSON: {message}"),
        RestError::NoRecords { at } => {
            format!("the response of {url} has no array of records at \"{at}\"")
        }
        RestError::NotAnObject { record } => {
            format!("the record {record} of the response of {url} isn't a JSON object")
        }
    };
    Error::Unreadable { record: 0, message }
}

fn without_query(url: &str) -> &str {
    url.split_once('?').map_or(url, |(url, _)| url)
}

/// A table of a database of the application, read in the order of its key.
///
/// [`Table::new`] reads the default connection of the work, and [`Table::on`] a named one.
///
/// Each record is a row, and names its values by the row's columns. Each value is the text of its
/// column's value: a number as its decimal, a boolean as `true` or `false`, a date, a time, and a
/// timestamp as ISO 8601, a UUID as its text, and a JSON value as its JSON text. A null is an
/// empty value. Its cursor is the key of the last row read. So a read takes the rows whose key is
/// after the cursor, in the order of the key, and reads each row once.
///
/// The key is a column of unique, non-null integers or texts, such as the table's primary key. A
/// row whose key is before the cursor waits for the next run: a row that changes, or a new row
/// with a key before the cursor. [`changed_at`](Table::changed_at) reads such a row in the same
/// run.
///
/// ```
/// use redhaven_conveyance::Table;
///
/// let table = Table::new("legacy_customers");
/// let legacy = Table::on("legacy", "customers");
/// let by_code = Table::on("legacy", "customers").by("code");
/// let live = Table::on("legacy", "customers").changed_at("updated_at");
/// ```
#[derive(Clone, Debug)]
pub struct Table {
    connection: Option<Arc<str>>,
    name: Arc<str>,
    key: Arc<str>,
    changed_at: Option<Arc<str>>,
}

impl Table {
    /// The table `table` of the default connection of the work, read in the order of its column
    /// `id`.
    ///
    /// Each read finds the connection again, as `laravel::db::table` does. Inside
    /// `laravel::db::using_connection`, it is the connection that the call names. So a tenancy
    /// package that gives each tenant a database, and makes it the default connection of the
    /// tenant's work, has each tenant read its own table.
    pub fn new(table: impl Into<Arc<str>>) -> Self {
        Self {
            connection: None,
            name: table.into(),
            key: Arc::from("id"),
            changed_at: None,
        }
    }

    /// The table `table` of the connection `connection` of the application's database config,
    /// read in the order of its column `id`.
    ///
    /// It reads that connection whatever the default connection of the work is.
    pub fn on(connection: impl Into<Arc<str>>, table: impl Into<Arc<str>>) -> Self {
        Self {
            connection: Some(connection.into()),
            name: table.into(),
            key: Arc::from("id"),
            changed_at: None,
        }
    }

    /// The key is the column `key`, of unique, non-null integers or texts.
    #[must_use]
    pub fn by(mut self, key: impl Into<Arc<str>>) -> Self {
        self.key = key.into();
        self
    }

    /// The column `column` holds the time of each row's last change, such as `updated_at`. A run
    /// then reads the rows that changed while it read the table once more, before it ends.
    ///
    /// The run notes the latest time of the table at its start. It reads each row in the order of
    /// the key. Then it notes the latest time again, and reads the rows whose time is after the
    /// first and not after the second, in the order of the time, then of the key. So a row that
    /// changed behind the cursor, and a new row with a key before the cursor, are in the run.
    ///
    /// - A run can read a row twice. The later record has the later values, so the feed's
    ///   [`write`](crate::Feed::write) must replace the row that it wrote before, as an upsert
    ///   does. The counts of the run's [`Report`](crate::Report) count both records.
    /// - The second pass ends at the second time, so a table that always changes doesn't hold a
    ///   run. A row that changes in the second pass waits for the next run.
    /// - A change moves the row's time after each time that the table had. A row that changes
    ///   without that waits for the next run: a change in the same tick of the column as the
    ///   latest time, or a transaction that commits after the run read past its time.
    /// - A row whose time is null is read once, in the order of the key.
    ///
    /// The column holds timestamps, or integers or texts that grow with each change, such as a
    /// version. A SQLite time is a text, so give each the same format. An index of the column
    /// and the key serves the second pass.
    ///
    /// ```
    /// use redhaven_conveyance::Table;
    ///
    /// let live = Table::on("legacy", "customers").changed_at("updated_at");
    /// ```
    #[must_use]
    pub fn changed_at(mut self, column: impl Into<Arc<str>>) -> Self {
        self.changed_at = Some(column.into());
        self
    }
}

impl Source for Table {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let Some(time) = self.changed_at.as_deref() else {
            let after = cursor.map(key_of).transpose()?;
            let (rows, last) = self.after(after, limit).await?;
            let end = rows.len() < limit;
            let cursor = last.map_or_default(|key| key.to_string());
            return Ok(records_of(rows, cursor, end));
        };
        let (rows, pass, end) = match self.pass(time, cursor).await? {
            Pass::Keys { mark, after } => {
                let (rows, after) = self.after(after, limit).await?;
                if rows.len() == limit {
                    (rows, Pass::Keys { mark, after }, false)
                } else {
                    match self.latest(time).await? {
                        Some(until) if mark.as_ref() != Some(&until) => {
                            let changes = Pass::Changes {
                                until,
                                time: mark,
                                after: None,
                            };
                            (rows, changes, false)
                        }
                        _ => (rows, Pass::Keys { mark, after }, true),
                    }
                }
            }
            Pass::Changes {
                until,
                time: at,
                after,
            } => {
                let rows = self.changes(time, &until, at.as_ref(), after.as_ref(), limit);
                let rows = rows.await?;
                let end = rows.len() < limit;
                let (at, after) = match rows.last() {
                    Some(row) => (Some(self.time_in(row, time)?), Some(self.key_in(row)?)),
                    None => (at, after),
                };
                let changes = Pass::Changes {
                    until,
                    time: at,
                    after,
                };
                (rows, changes, end)
            }
        };
        Ok(records_of(rows, pass.cursor(), end))
    }
}

impl Table {
    fn rows(&self) -> db::Builder {
        db::table(&*self.name).when_some(self.connection.as_deref(), |rows, connection| {
            rows.connection(connection)
        })
    }

    async fn after(
        &self,
        after: Option<Key>,
        limit: usize,
    ) -> laravel::Result<(Vec<Fields>, Option<Key>)> {
        let rows: Vec<Fields> = self
            .rows()
            .when_some(after.as_ref(), |rows, after| {
                rows.filter(col(&*self.key).gt(after.value()))
            })
            .order_by(&*self.key)
            .limit(rows_of(limit))
            .get()
            .await?;
        let last = rows.last().map(|row| self.key_in(row)).transpose()?;

        Ok((rows, last.or(after)))
    }

    async fn latest(&self, time: &str) -> laravel::Result<Option<Key>> {
        let latest: Option<Fields> = self
            .rows()
            .select([col(time).max().alias(time)])
            .first()
            .await?;
        match latest.and_then(|row| row.0.into_iter().next()) {
            Some((_, value)) if !matches!(value.kind, Kind::Null) => {
                Ok(Some(value.time().ok_or_else(|| self.no_time(time))?))
            }
            _ => Ok(None),
        }
    }

    async fn changes(
        &self,
        time: &str,
        until: &Key,
        at: Option<&Key>,
        after: Option<&Key>,
        limit: usize,
    ) -> laravel::Result<Vec<Fields>> {
        let mut rows: Vec<Fields> = Vec::new();
        if let (Some(at), Some(after)) = (at, after) {
            rows = self
                .rows()
                .filter(col(time).eq(at.value()) & col(&*self.key).gt(after.value()))
                .order_by(&*self.key)
                .limit(rows_of(limit))
                .get()
                .await?;
        }
        if rows.len() < limit {
            let later: Vec<Fields> = self
                .rows()
                .filter(col(time).le(until.value()))
                .when_some(at, |rows, at| rows.filter(col(time).gt(at.value())))
                .order_by(time)
                .order_by(&*self.key)
                .limit(rows_of(limit - rows.len()))
                .get()
                .await?;
            rows.extend(later);
        }
        Ok(rows)
    }

    async fn pass(&self, time: &str, cursor: Option<&str>) -> laravel::Result<Pass> {
        let Some(cursor) = cursor.filter(|cursor| cursor.starts_with('[')) else {
            let after = cursor.map(key_of).transpose()?;
            let mark = self.latest(time).await?;
            return Ok(Pass::Keys { mark, after });
        };
        Ok(Pass::of(cursor).ok_or_else(|| Error::InvalidCursor {
            cursor: cursor.to_owned(),
        })?)
    }

    fn key_in(&self, row: &Fields) -> Result<Key, Error> {
        row.named(&self.key)
            .and_then(Value::key)
            .ok_or_else(|| Error::Unreadable {
                record: 0,
                message: format!(
                    "the key \"{}\" of {} is a column of neither integers nor texts, or a row's \
                     key is null; give the source a key of unique, non-null integers or texts \
                     with `by`",
                    self.key,
                    self.shown()
                ),
            })
    }

    fn time_in(&self, row: &Fields, time: &str) -> Result<Key, Error> {
        row.named(time)
            .and_then(Value::time)
            .ok_or_else(|| self.no_time(time))
    }

    fn no_time(&self, time: &str) -> Error {
        Error::Unreadable {
            record: 0,
            message: format!(
                "the column \"{time}\" of {} holds a value that is no timestamp, integer, or \
                 text; name a column that holds the time of each row's last change with \
                 `changed_at`",
                self.shown()
            ),
        }
    }

    fn shown(&self) -> String {
        match &self.connection {
            Some(connection) => {
                format!(
                    "the table \"{}\" of the connection \"{connection}\"",
                    self.name
                )
            }
            None => format!("the table \"{}\" of the default connection", self.name),
        }
    }
}

fn rows_of(limit: usize) -> u64 {
    u64::try_from(limit).unwrap_or(u64::MAX)
}

fn records_of(rows: Vec<Fields>, cursor: String, end: bool) -> Records {
    let records = rows
        .into_iter()
        .map(|row| Record::new(row.0.into_iter().map(|(name, value)| (name, value.text))))
        .collect();
    Records::new(records, cursor, end)
}

enum Pass {
    Keys {
        mark: Option<Key>,
        after: Option<Key>,
    },
    Changes {
        until: Key,
        time: Option<Key>,
        after: Option<Key>,
    },
}

impl Pass {
    fn cursor(&self) -> String {
        let shown = |key: &Option<Key>| key.as_ref().map(Key::to_string);
        match self {
            Self::Keys { mark, after } => serde_json::json!([shown(mark), shown(after)]),
            Self::Changes { until, time, after } => {
                serde_json::json!([until.to_string(), shown(time), shown(after)])
            }
        }
        .to_string()
    }

    fn of(cursor: &str) -> Option<Self> {
        let parts: Vec<Option<String>> = serde_json::from_str(cursor).ok()?;
        let keys: Result<Vec<Option<Key>>, Error> = parts
            .iter()
            .map(|part| part.as_deref().map(key_of).transpose())
            .collect();
        let mut keys = keys.ok()?.into_iter();
        match (keys.next()?, keys.next()?, keys.next(), keys.next()) {
            (mark, after, None, None) => Some(Self::Keys { mark, after }),
            (Some(until), time, Some(after), None) => Some(Self::Changes { until, time, after }),
            _ => None,
        }
    }
}

#[derive(PartialEq)]
enum Key {
    Number(i64),
    Text(String),
}

impl Key {
    fn value(&self) -> db::Value<'_> {
        match self {
            Self::Number(key) => key.into(),
            Self::Text(key) => key.into(),
        }
    }
}

impl std::fmt::Display for Key {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(key) => write!(formatter, "n{key}"),
            Self::Text(key) => write!(formatter, "t{key}"),
        }
    }
}

fn key_of(cursor: &str) -> Result<Key, Error> {
    let invalid = || Error::InvalidCursor {
        cursor: cursor.to_owned(),
    };
    if let Some(key) = cursor.strip_prefix('n') {
        return key.parse().map(Key::Number).map_err(|_| invalid());
    }
    cursor
        .strip_prefix('t')
        .map(|key| Key::Text(key.to_owned()))
        .ok_or_else(invalid)
}

struct Fields(Vec<(String, Value)>);

impl Fields {
    fn named(&self, column: &str) -> Option<&Value> {
        let mut fields = self.0.iter();
        fields
            .find(|(name, _)| name == column)
            .map(|(_, value)| value)
    }
}

struct Value {
    kind: Kind,
    text: String,
}

impl Value {
    fn key(&self) -> Option<Key> {
        match self.kind {
            Kind::Number => self.text.parse().ok().map(Key::Number),
            Kind::Text => Some(Key::Text(self.text.clone())),
            Kind::Time | Kind::Other | Kind::Null => None,
        }
    }

    fn time(&self) -> Option<Key> {
        match self.kind {
            Kind::Time => Some(Key::Text(self.text.trim_end_matches('Z').to_owned())),
            _ => self.key(),
        }
    }
}

enum Kind {
    Text,
    Number,
    Time,
    Other,
    Null,
}

impl FromRow for Fields {
    fn from_row(row: &Row) -> laravel::Result<Self> {
        row.column_names()
            .into_iter()
            .enumerate()
            .map(|(at, name)| Ok((name.to_owned(), value(row, at, name)?)))
            .collect::<laravel::Result<_>>()
            .map(Self)
    }
}

fn value(row: &Row, at: usize, name: &str) -> laravel::Result<Value> {
    let Ok(text) = row.try_get::<Option<String>>(at) else {
        let value = shown::<i64>(row, at, Kind::Number)
            .or_else(|| shown::<f64>(row, at, Kind::Other))
            .or_else(|| shown::<bool>(row, at, Kind::Other))
            .or_else(|| shown::<Decimal>(row, at, Kind::Other))
            .or_else(|| shown::<Timestamp>(row, at, Kind::Time))
            .or_else(|| shown::<DateTime>(row, at, Kind::Other))
            .or_else(|| shown::<Date>(row, at, Kind::Other))
            .or_else(|| shown::<Time>(row, at, Kind::Other))
            .or_else(|| shown::<Uuid>(row, at, Kind::Other))
            .or_else(|| shown::<serde_json::Value>(row, at, Kind::Other))
            .ok_or_else(|| Error::Unreadable {
                record: 0,
                message: format!(
                    "the column \"{name}\" has a type that Conveyance doesn't read as text, such \
                     as bytes; select the table's columns in a view, and cast this one to text"
                ),
            })?;
        return Ok(value);
    };
    Ok(match text {
        Some(text) => Value {
            kind: Kind::Text,
            text,
        },
        None => Value {
            kind: Kind::Null,
            text: String::new(),
        },
    })
}

fn shown<T: Decode + std::fmt::Display>(row: &Row, at: usize, kind: Kind) -> Option<Value> {
    let value = row.try_get::<T>(at).ok()?;
    Some(Value {
        kind,
        text: value.to_string(),
    })
}

#[derive(Clone, Debug)]
enum Place<M> {
    File(PathBuf),
    Memory(M),
    Disk(Stored),
    Sftp(Remote),
}

enum Local<M> {
    File(PathBuf),
    Memory(M),
    Remote(Box<dyn Seekable>),
}

trait Seekable: Read + Seek + Send {}

impl<T: Read + Seek + Send> Seekable for T {}

impl<M: Clone> Place<M> {
    async fn local<'a>(
        &self,
        cursor: Option<&'a str>,
    ) -> laravel::Result<(Local<M>, Option<&'a str>, Option<Arc<str>>)> {
        match self {
            Self::File(path) => {
                let changed = std::fs::metadata(path).and_then(|file| file.modified());
                let mark = mark(changed.ok());
                let cursor = cursor.map(|cursor| unmarked(cursor, &mark)).transpose()?;
                Ok((Local::File(path.clone()), cursor, Some(mark)))
            }
            Self::Memory(memory) => Ok((Local::Memory(memory.clone()), cursor, None)),
            Self::Disk(stored) => {
                let (file, mark) = stored.open().await?;
                let cursor = cursor.map(|cursor| unmarked(cursor, &mark)).transpose()?;
                Ok((file, cursor, Some(mark)))
            }
            Self::Sftp(remote) => {
                let (file, mark) = remote.open().await?;
                let cursor = cursor.map(|cursor| unmarked(cursor, &mark)).transpose()?;
                Ok((Local::Remote(Box::new(file)), cursor, Some(mark)))
            }
        }
    }
}

#[derive(Debug)]
struct Stored {
    disk: Arc<str>,
    path: Arc<str>,
    kept: Mutex<Option<Arc<Kept>>>,
}

#[derive(Debug)]
enum Kept {
    Copy(Copy),
    Signed(Signed),
}

#[derive(Debug)]
struct Copy {
    path: PathBuf,
    mark: Arc<str>,
    _directory: tempfile::TempDir,
}

struct Signed {
    url: String,
    size: u64,
    etag: Option<String>,
    mark: Arc<str>,
}

impl std::fmt::Debug for Signed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Signed")
            .field("size", &self.size)
            .field("mark", &self.mark)
            .finish_non_exhaustive()
    }
}

const SIGNED_FOR: Duration = Duration::from_hours(24);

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
            kept: Mutex::default(),
        }
    }

    async fn open<M>(&self) -> laravel::Result<(Local<M>, Arc<str>)> {
        let kept = self.kept.lock().ok().and_then(|kept| kept.clone());
        let kept = if let Some(kept) = kept {
            kept
        } else {
            let disk = laravel::storage::disk(&self.disk)?;
            let kept = Arc::new(if disk.path(&self.path)?.is_some() {
                Kept::Copy(self.copy(&disk).await?)
            } else {
                Kept::Signed(self.sign(&disk).await?)
            });
            if let Ok(mut slot) = self.kept.lock() {
                *slot = Some(Arc::clone(&kept));
            }
            kept
        };
        Ok(match &*kept {
            Kept::Copy(copy) => (Local::File(copy.path.clone()), Arc::clone(&copy.mark)),
            Kept::Signed(signed) => (
                Local::Remote(Box::new(Ranged::of(signed))),
                Arc::clone(&signed.mark),
            ),
        })
    }

    async fn copy(&self, disk: &Disk) -> laravel::Result<Copy> {
        let file = disk.read_stream(&self.path).await.map_err(|error| {
            match error.downcast_ref::<NotFound>() {
                Some(_) => self.missing(),
                None => error,
            }
        })?;
        let mark = mark(file.metadata.last_modified);
        let directory = tempfile::tempdir()?;
        laravel::storage::build(LocalDisk::new(directory.path()))?
            .write_stream("copy", file.stream)
            .await?;
        Ok(Copy {
            path: directory.path().join("copy"),
            mark,
            _directory: directory,
        })
    }

    async fn sign(&self, disk: &Disk) -> laravel::Result<Signed> {
        let url = disk.temporary_url(&self.path, SIGNED_FOR).await?;
        let probe = client::get(&url)
            .header("range", "bytes=0-0")
            .redact_url()
            .stream()
            .await?;
        let status = probe.status();
        if status.as_u16() == 404 {
            return Err(self.missing());
        }
        let size = [206, 416]
            .contains(&status.as_u16())
            .then(|| probe.header("content-range"))
            .flatten()
            .and_then(|range| range.rsplit_once('/'))
            .and_then(|(_, size)| size.parse().ok())
            .ok_or_else(|| Error::Unreadable {
                record: 0,
                message: format!(
                    "the disk \"{}\" answered a read of a range of \"{}\" with {status}",
                    self.disk, self.path
                ),
            })?;
        let changed = probe
            .header("last-modified")
            .and_then(|date| chrono::DateTime::parse_from_rfc2822(date).ok())
            .and_then(|date| u64::try_from(date.timestamp()).ok())
            .map(|seconds| UNIX_EPOCH + Duration::from_secs(seconds));
        Ok(Signed {
            url,
            size,
            etag: probe.header("etag").map(str::to_owned),
            mark: mark(changed),
        })
    }

    fn missing(&self) -> laravel::Error {
        Error::Unreadable {
            record: 0,
            message: format!("the disk \"{}\" has no file \"{}\"", self.disk, self.path),
        }
        .into()
    }
}

struct Ranged {
    url: String,
    size: u64,
    etag: Option<String>,
    position: u64,
    body: Option<Body>,
    runtime: Handle,
}

struct Body {
    chunks: BoxStream<'static, Result<bytes::Bytes, ClientError>>,
    unread: bytes::Bytes,
}

impl Ranged {
    fn of(signed: &Signed) -> Self {
        Self {
            url: signed.url.clone(),
            size: signed.size,
            etag: signed.etag.clone(),
            position: 0,
            body: None,
            runtime: Handle::current(),
        }
    }

    fn body(&self) -> io::Result<Body> {
        let mut request = client::get(&self.url)
            .header("range", format!("bytes={}-", self.position))
            .redact_url();
        if let Some(etag) = &self.etag {
            request = request.header("if-match", etag);
        }
        let response = self
            .runtime
            .block_on(request.stream())
            .map_err(io::Error::other)?;
        match response.status().as_u16() {
            206 => Ok(Body {
                chunks: response.chunks().boxed(),
                unread: bytes::Bytes::new(),
            }),
            412 => Err(io::Error::other(
                "the file changed during the run's read of it",
            )),
            _ => Err(io::Error::other(format!(
                "the disk answered a read of the bytes from {} with {}",
                self.position,
                response.status()
            ))),
        }
    }
}

impl Read for Ranged {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() || self.position >= self.size {
            return Ok(0);
        }
        let mut retried = false;
        loop {
            let body = match &mut self.body {
                Some(body) => body,
                None => self.body.insert(self.body()?),
            };
            if !body.unread.is_empty() {
                let read = body.unread.len().min(buffer.len());
                let unread = body.unread.split_off(read);
                buffer
                    .get_mut(..read)
                    .unwrap_or_default()
                    .copy_from_slice(&body.unread);
                body.unread = unread;
                self.position += read as u64;
                return Ok(read);
            }
            let ended = match self.runtime.block_on(body.chunks.next()) {
                Some(Ok(chunk)) => {
                    body.unread = chunk;
                    continue;
                }
                Some(Err(error)) => io::Error::other(error),
                None => io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the disk ended the file before its length",
                ),
            };
            if retried {
                return Err(ended);
            }
            retried = true;
            self.body = None;
        }
    }
}

impl Seek for Ranged {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let position = match to {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::End(offset) => self.size.checked_add_signed(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "a seek before the file"))?;
        if position != self.position {
            self.position = position;
            self.body = None;
        }
        Ok(position)
    }
}

fn mark(changed: Option<SystemTime>) -> Arc<str> {
    changed
        .and_then(|changed| changed.duration_since(UNIX_EPOCH).ok())
        .map_or_else(|| "-".to_owned(), |since| since.as_nanos().to_string())
        .into()
}

fn unmarked<'a>(cursor: &'a str, now: &str) -> Result<&'a str, Error> {
    let (cursor, mark) = cursor
        .rsplit_once('@')
        .ok_or_else(|| Error::InvalidCursor {
            cursor: cursor.to_owned(),
        })?;
    if mark != now {
        return Err(Error::SourceChanged {
            change: format!(
                "its time of last change was {mark}, and is {now}, in nanoseconds since 1970"
            ),
        });
    }
    Ok(cursor)
}

/// An SFTP server, with its host key and the login of its user. A source reads its file from it,
/// with [`Csv::sftp`], [`Xlsx::sftp`], or [`Parquet::sftp`].
///
/// A connection checks the server's host key before the login, and stops at another key. A read
/// asks the server for the bytes from the checkpoint, and for those that the file's parser needs,
/// such as the header row of a CSV file or the footer of a Parquet file. A read whose open of the
/// file fails on the connection of an earlier read connects again, and opens the file once more,
/// as after a connection that dropped. A request that fails after the open stops the run, and the
/// next resume connects again. The application's config holds the host key and
/// the login. The `Debug` text of a server holds no password and no key.
///
/// ```
/// use redhaven_conveyance::{Csv, Sftp};
///
/// let password = std::env::var("SFTP_PASSWORD").unwrap_or_default();
/// let server = Sftp::server("sftp.example.com", "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAI...")
///     .port(2222)
///     .password("imports", password);
/// let source = Csv::sftp(&server, "exports/customers.csv");
/// ```
#[derive(Clone, Debug)]
pub struct Sftp {
    login: Arc<SftpLogin>,
}

impl Sftp {
    /// The SFTP server at `host`, on the port 22. Its `host_key` is its public key in the OpenSSH
    /// format, such as `ssh-ed25519 AAAA...`: a line of `known_hosts` without its host names.
    pub fn server(host: impl Into<String>, host_key: impl Into<String>) -> SftpServer {
        SftpServer {
            host: host.into(),
            port: 22,
            host_key: host_key.into(),
        }
    }
}

/// An SFTP server and its host key, before the login of its user. [`Sftp::server`] makes one, and
/// its login makes the [`Sftp`] that a source reads from.
#[derive(Clone, Debug)]
pub struct SftpServer {
    host: String,
    port: u16,
    host_key: String,
}

impl SftpServer {
    /// The server on `port`, in place of 22.
    #[must_use]
    pub fn port(self, port: u16) -> Self {
        Self {
            host: self.host,
            port,
            host_key: self.host_key,
        }
    }

    /// The login of `user` with `password`.
    pub fn password(self, user: impl Into<String>, password: impl Into<String>) -> Sftp {
        self.login(user.into(), Login::Password(password.into()))
    }

    /// The login of `user` with `key`, a private key in the OpenSSH format.
    pub fn key(self, user: impl Into<String>, key: impl Into<String>) -> Sftp {
        self.login(
            user.into(),
            Login::Key {
                key: key.into(),
                passphrase: None,
            },
        )
    }

    /// The login of `user` with `key`, an encrypted private key in the OpenSSH format, and its
    /// `passphrase`.
    pub fn encrypted_key(
        self,
        user: impl Into<String>,
        key: impl Into<String>,
        passphrase: impl Into<String>,
    ) -> Sftp {
        self.login(
            user.into(),
            Login::Key {
                key: key.into(),
                passphrase: Some(passphrase.into()),
            },
        )
    }

    fn login(self, user: String, login: Login) -> Sftp {
        Sftp {
            login: Arc::new(SftpLogin {
                host: self.host,
                port: self.port,
                host_key: self.host_key,
                user,
                login,
            }),
        }
    }
}

#[derive(Debug)]
struct Remote {
    server: Sftp,
    path: Arc<str>,
    connection: Arc<Mutex<Option<Arc<Connection>>>>,
}

impl Clone for Remote {
    fn clone(&self) -> Self {
        Self::on(self.server.clone(), Arc::clone(&self.path))
    }
}

impl Remote {
    fn on(server: Sftp, path: Arc<str>) -> Self {
        Self {
            server,
            path,
            connection: Arc::default(),
        }
    }

    async fn connection(&self) -> Result<Arc<Connection>, Error> {
        let connection = crate::sftp::connect(&self.server.login)
            .await
            .map_err(|error| self.refused(error))?;
        let connection = Arc::new(connection);
        if let Ok(mut slot) = self.connection.lock() {
            *slot = Some(Arc::clone(&connection));
        }
        Ok(connection)
    }

    async fn open(&self) -> Result<(RemoteFile, Arc<str>), Error> {
        let connected = self
            .connection
            .lock()
            .ok()
            .and_then(|connection| connection.clone());
        let opened = match connected {
            Some(connection) => match connection.open(&self.path).await {
                Err(SftpError::Failed { .. }) => self.connection().await?.open(&self.path).await,
                opened => opened,
            },
            None => self.connection().await?.open(&self.path).await,
        };
        let file = opened.map_err(|error| self.refused(error))?;
        let mark = file.modified.map_or_else(
            || "-".to_owned(),
            |seconds| (u128::from(seconds) * 1_000_000_000).to_string(),
        );
        Ok((file, mark.into()))
    }

    fn refused(&self, error: SftpError) -> Error {
        let SftpLogin {
            host,
            port,
            host_key,
            user,
            ..
        } = &*self.server.login;
        let server = format!("the SFTP server \"{host}:{port}\"");
        let message = match error {
            SftpError::InvalidHostKey { message } => {
                format!("the host key of {server} isn't an OpenSSH public key: {message}")
            }
            SftpError::InvalidKey { message } => format!(
                "the private key of the user \"{user}\" of {server} isn't an OpenSSH private \
                 key, or its passphrase is wrong: {message}"
            ),
            SftpError::Unreachable { message } => format!("{server} can't be reached: {message}"),
            SftpError::OtherHostKey { presented } => format!(
                "{server} presented the host key \"{presented}\", and the source expects \
                 \"{host_key}\""
            ),
            SftpError::Refused => format!("{server} refused the login of the user \"{user}\""),
            SftpError::NoFile => format!("{server} has no file \"{}\"", self.path),
            SftpError::Failed { message } => {
                format!("{server} failed the open of \"{}\": {message}", self.path)
            }
        };
        Error::Unreadable { record: 0, message }
    }
}

const BYTES_PER_REMOTE_READ: usize = 65_536;

fn buffered(file: Box<dyn Seekable>) -> BufReader<Box<dyn Seekable>> {
    BufReader::with_capacity(BYTES_PER_REMOTE_READ, file)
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
            unmarked(&read.cursor, "1734630000123456789").ok(),
            Some("12/40")
        );
        assert_eq!(unmarked("12/40@-", "-").ok(), Some("12/40"));
        assert_eq!(unmarked("a@b@5", "5").ok(), Some("a@b"));
    }

    #[test]
    fn a_cursor_without_a_mark_is_kept_as_it_is() {
        let read = marked(Records::new(Vec::new(), "12/40".into(), false), None);

        assert_eq!(read.cursor, "12/40");
        assert!(!read.end);
    }

    #[test]
    fn a_copy_of_another_mark_is_a_change_of_the_source() {
        let error = unmarked("12/40@5", "6").unwrap_err();

        assert!(
            matches!(&error, Error::SourceChanged { change } if change == "its time of last change was 5, and is 6, in nanoseconds since 1970"),
            "{error:?}"
        );
        assert!(
            matches!(unmarked("12/40", "6"), Err(Error::InvalidCursor { cursor }) if cursor == "12/40"),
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
            headers: Headers {
                names: vec!["a".into()],
                end: 2,
            },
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
