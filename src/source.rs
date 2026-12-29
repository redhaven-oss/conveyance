use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::vec;

use laravel::db::{self, Decode, FromRow, Row, col};
use laravel::http::client::reqwest::Url;
use laravel::http::client::{self, Error as ClientError, PendingRequest, StreamedResponse};
use laravel::numeric::Decimal;
use laravel::storage::{Disk, NotFound, ReadFile};
use laravel::str::Uuid;
use laravel::stream::{BoxStream, StreamExt};
use laravel::time::Timestamp;
use laravel::time::civil::{Date, DateTime, Time};
use tokio::io::AsyncWriteExt as _;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};

use crate::csv::{Error as CsvError, Format, Headers, Page};
use crate::error::Error;
use crate::parquet::{Error as ParquetError, Page as Groups, Position};
use crate::record::Record;
use crate::rest::{Error as RestError, Page as RestPage};
use crate::sftp::{
    Connection, Error as SftpError, File as RemoteFile, HostKey, Login, Server as SftpLogin,
};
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
/// [`Error::SourceChanged`] when the length of their file changed, or its time of last change, or
/// the hash of a text or bytes in memory.
///
/// A resume takes the feed's source once, and reads it for each batch.
///
/// [`map`](Source::map) changes each record of a source before the run stages it.
///
/// # A source of your own
///
/// Give the records one order, the same at each read. A source whose order changes between reads
/// gives some records twice and others never. A run can't see it: a record read twice looks like
/// two records, and a record never read leaves no trace.
///
/// Order a query by a unique column, and read the rows after the last key, as [`Table`] does. A
/// query without `order_by` has no order. An offset skips a row when a row before it goes away.
///
/// Test the source: read it one record at a time and all at once, and compare. Take a new source
/// for each read, as a resume after a crash does.
///
/// ```
/// use redhaven_conveyance::{Record, Records, Source};
///
/// struct Names(&'static [&'static str]);
///
/// impl Source for Names {
///     async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
///         let from: usize = cursor.unwrap_or("0").parse()?;
///         let names = self.0.iter().skip(from).take(limit);
///         let records: Vec<_> = names.map(|name| Record::new([("Name", *name)])).collect();
///         let next = from + records.len();
///         Ok(Records::new(records, next.to_string(), next == self.0.len()))
///     }
/// }
///
/// async fn all<S: Source>(source: impl Fn() -> S, limit: usize) -> laravel::Result<Vec<Record>> {
///     let mut records = Vec::new();
///     let mut cursor = None;
///     for _ in 0..100 {
///         let read = source().read(cursor.as_deref(), limit).await?;
///         records.extend(read.records);
///         if read.end {
///             return Ok(records);
///         }
///         cursor = Some(read.cursor);
///     }
///     panic!("the source has no end after 100 reads: its cursor never comes to its last record")
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> laravel::Result<()> {
/// let source = || Names(&["Ada", "Grace", "Edsger"]);
/// assert_eq!(all(source, 1).await?, all(source, 100).await?);
/// # Ok(())
/// # }
/// ```
///
/// The test finds a cursor that skips or repeats a record, or that never comes to the end. Allow
/// more reads than the source has records, so that a broken source fails and doesn't hang.
///
/// The test doesn't prove the order. A database can give a query without `order_by` one order in
/// the test, and another in production.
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

    /// Whether a new run goes on from the feed's last done run, and not from the start of the
    /// source. It is `false` by default. [`Table::changed_since_last_run`] makes it `true`.
    ///
    /// When it is `true`, the first read of a run gets its cursor from
    /// [`after_run`](Source::after_run).
    fn continues(&self) -> bool {
        false
    }

    /// The cursor of the first read of a new run, or `None` for the start of the source. By default,
    /// it is the last run's cursor as it is, which suits a source that only grows, such as a log.
    ///
    /// `cursor` is the last cursor of the feed's newest done run in the work's tenant, and
    /// `started` is when that run started. A run calls this only when the source
    /// [`continues`](Source::continues), and only after a done run. A feed with a
    /// [`VERSION`](crate::Feed::VERSION) goes on only from a run of that version.
    ///
    /// # Errors
    ///
    /// The source's own error. The run stops before it reads.
    fn after_run(&self, cursor: &str, started: Timestamp) -> laravel::Result<Option<String>> {
        let _ = started;
        Ok(Some(cursor.to_owned()))
    }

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

    fn continues(&self) -> bool {
        self.source.continues()
    }

    fn after_run(&self, cursor: &str, started: Timestamp) -> laravel::Result<Option<String>> {
        self.source.after_run(cursor, started)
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
/// change, and the cursor of a text in memory a hash of the text. A source that differs from its
/// cursor fails the read with [`Error::SourceChanged`].
///
/// The first read of a file that changed in the last day waits, until a later change of the file
/// gets another time: 20 milliseconds, or 1.1 seconds for a time in whole seconds.
///
/// ```
/// use redhaven_conveyance::Csv;
///
/// let file = Csv::file("storage/app/imports/customers.csv");
/// let stored = Csv::disk("s3", "imports/customers.csv");
/// # let server = redhaven_conveyance::Sftp::server("sftp.example.com", "ssh-ed25519 AAAA").password("imports", "");
/// let remote = Csv::sftp(&server, "exports/customers.csv");
/// let text = Csv::text("Customer ID,Email\nC-1,ada@example.com\n");
/// let of_excel = Csv::file("customers.csv").delimiter(b';').encoding("windows-1252");
/// ```
#[derive(Debug)]
pub struct Csv {
    text: Place<Arc<str>>,
    format: Format,
    headers: Mutex<Option<Arc<Headers>>>,
}

impl Clone for Csv {
    fn clone(&self) -> Self {
        Self::at(self.text.clone()).in_format(self.format.clone())
    }
}

impl Csv {
    /// The CSV file at `path`. Each read opens the file again, and checks its time of last change
    /// before and after.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self::at(Place::File(path.into()))
    }

    /// The CSV file at `path` on the disk `disk` of `laravel::storage`, such as an S3 bucket.
    ///
    /// A resume of a file on an S3 or Laravel Cloud disk signs a URL of the file once, for a day,
    /// and each read asks for the bytes from the checkpoint, and for those that the file's parser
    /// needs. A read after the file changed during the resume fails with [`Error::Unreadable`]. A
    /// read whose URL is refused, as after it expired, signs a new one once. A clone of the source
    /// has no URL yet. The cursor holds the file's time of last change, as the disk reports it, and
    /// a hash of its `ETag`.
    ///
    /// A file on a local disk is read in place. A read after the file changed fails with
    /// [`Error::SourceChanged`]. A file that only the fallback of a read-through disk has is copied
    /// to a temporary file once, when the disk's primary is local and doesn't get the file.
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

    /// A CSV text in memory. The source hashes the text once, here.
    pub fn text(text: impl Into<Arc<str>>) -> Self {
        let text = text.into();
        Self::at(Place::Memory(hashed("", text.as_bytes()), text))
    }

    /// The byte between two values, in place of the comma, such as `b';'` or `b'\t'`.
    ///
    /// Excel writes a semicolon where the comma is the decimal separator, as in much of Europe. A
    /// source with the wrong delimiter reads each line as one value.
    #[must_use]
    pub fn delimiter(self, delimiter: u8) -> Self {
        let format = Format {
            delimiter,
            encoding: Arc::clone(&self.format.encoding),
        };
        self.in_format(format)
    }

    /// The encoding of the file, in place of UTF-8, by its [label], such as `windows-1252`, which
    /// Excel writes in Western Europe, or `windows-1250`, in Central Europe. `latin1` is
    /// `windows-1252`.
    ///
    /// It is UTF-8, or an encoding with one byte for each character. Another one, such as
    /// `utf-16le`, or an unknown label, fails the read with [`Error::Unreadable`]. So does a value
    /// with a byte that the encoding lacks.
    ///
    /// Most of these encodings have a character for each byte. So the wrong one can give wrong
    /// letters without an error.
    ///
    /// A file that starts with the byte order mark of UTF-8 is read as UTF-8, whatever the
    /// encoding here. A [`text`](Self::text) in memory is UTF-8, and reads no encoding.
    ///
    /// [label]: https://encoding.spec.whatwg.org/#names-and-labels
    #[must_use]
    pub fn encoding(self, label: impl Into<Arc<str>>) -> Self {
        let format = Format {
            delimiter: self.format.delimiter,
            encoding: label.into(),
        };
        self.in_format(format)
    }

    fn at(text: Place<Arc<str>>) -> Self {
        Self {
            text,
            format: Format::default(),
            headers: Mutex::default(),
        }
    }

    fn in_format(self, format: Format) -> Self {
        Self {
            text: self.text,
            format,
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
        let format = self.format.clone();
        #[expect(
            clippy::disallowed_methods,
            reason = "the read needs no tenant: the run read it before, and the thread gets only \
                      the text and the position"
        )]
        let read = laravel::task::spawn_blocking(move || {
            let known = known.as_deref();
            match text {
                Local::Memory(text) => {
                    let format = Format {
                        delimiter: format.delimiter,
                        encoding: Format::default().encoding,
                    };
                    crate::csv::read(Cursor::new(text.as_bytes()), next, limit, known, &format)
                }
                Local::File(path) => {
                    let file =
                        std::fs::File::open(&path).map_err(|error| CsvError::Unreadable {
                            line: 0,
                            message: format!("{}: {error}", path.display()),
                        })?;
                    crate::csv::read(file, next, limit, known, &format)
                }
                Local::Remote(file) => {
                    crate::csv::read(buffered(file), next, limit, known, &format)
                }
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

        self.text.marked(records(page), &mark).await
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
/// decimal, a date or a duration as ISO 8601, a formula as the value that the file stores for
/// it. Its cursor is the row after the last record read, the length of the file, and its time of
/// last change, or a hash of a workbook in memory. A source that differs from its cursor fails the
/// read with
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
    /// read whose URL is refused, as after it expired, signs a new one once. A clone of the source
    /// has no URL yet. The cursor holds the file's time of last change, as the disk reports it, and
    /// a hash of its `ETag`.
    ///
    /// A file on a local disk is read in place. A read after the file changed fails with
    /// [`Error::SourceChanged`]. A file that only the fallback of a read-through disk has is copied
    /// to a temporary file once, when the disk's primary is local and doesn't get the file.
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

    /// The first sheet of an XLSX workbook in memory. The source hashes the bytes once, here.
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        let bytes = bytes.into();
        Self {
            workbook: Place::Memory(hashed("", &bytes), bytes),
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
        let (page, reader) = self
            .parked
            .ask(next, limit, || self.reader(workbook, next))
            .await?;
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
            self.parked.park(page.next, reader);
        }

        self.workbook.marked(sheet_records(page), &mark).await
    }
}

impl Xlsx {
    fn reader(&self, workbook: Local<Arc<[u8]>>, from: u32) -> Reader<Sheet, XlsxError> {
        let sheet = self.sheet.clone();
        Reader::new(|requests| async move {
            let sheet = sheet.as_deref();
            match workbook {
                Local::Memory(bytes) => {
                    crate::xlsx::serve(Ok(Cursor::new(bytes)), sheet, from, requests).await;
                }
                Local::File(path) => {
                    let file = std::fs::File::open(&path).map_err(|error| XlsxError::Unreadable {
                        message: format!("{}: {error}", path.display()),
                    });
                    crate::xlsx::serve(file, sheet, from, requests).await;
                }
                Local::Remote(file) => {
                    crate::xlsx::serve(Ok(buffered(file)), sheet, from, requests).await;
                }
            }
        })
    }
}

type Asked<P, E> = (usize, oneshot::Sender<Result<P, E>>);

struct Reader<P, E> {
    requests: mpsc::UnboundedSender<Asked<P, E>>,
    pages: Pin<Box<dyn Future<Output = ()> + Send>>,
}

impl<P, E> Reader<P, E> {
    fn new<F: Future<Output = ()> + Send + 'static>(
        serve: impl FnOnce(mpsc::UnboundedReceiver<Asked<P, E>>) -> F,
    ) -> Self {
        let (requests, served) = mpsc::unbounded_channel();
        Self {
            requests,
            pages: Box::pin(serve(served)),
        }
    }
}

struct Parked<K, P, E>(Mutex<Option<(K, Reader<P, E>)>>);

impl<K, P, E> std::fmt::Debug for Parked<K, P, E> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Parked").finish_non_exhaustive()
    }
}

impl<K, P, E> Default for Parked<K, P, E> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<K, P, E> Parked<K, P, E>
where
    K: std::marker::Copy + PartialEq,
    P: Send + 'static,
    E: Send + 'static,
{
    async fn ask(
        &self,
        from: K,
        limit: usize,
        start: impl FnOnce() -> Reader<P, E>,
    ) -> laravel::Result<(Result<P, E>, Reader<P, E>)> {
        let mut reader = self.take(from).unwrap_or_else(start);
        let (reply, mut page) = oneshot::channel();
        reader.requests.send((limit, reply)).ok();
        #[expect(
            clippy::disallowed_methods,
            reason = "the reader needs no tenant: the run read it before, and the thread gets only \
                      the reader of the file"
        )]
        let read = laravel::task::spawn_blocking(move || {
            let mut thread = Context::from_waker(Waker::noop());
            let _waits = reader.pages.as_mut().poll(&mut thread);
            reader
        });
        let reader = read.await?;

        Ok((page.try_recv()?, reader))
    }

    fn take(&self, from: K) -> Option<Reader<P, E>> {
        let mut parked = self.0.lock().ok()?;
        match parked.take() {
            Some((next, reader)) if next == from => Some(reader),
            _ => None,
        }
    }

    fn park(&self, next: K, reader: Reader<P, E>) {
        if let Ok(mut parked) = self.0.lock() {
            *parked = Some((next, reader));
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
/// value. The text of a timestamp that is adjusted to UTC ends in `Z`. The text of any other
/// timestamp has no zone.
///
/// Its cursor is the row group and the row after the last record read, the length of the file, and
/// its time of last change, or a hash of a file in memory. A read decodes only the row groups of
/// its records. A source that differs from its cursor fails the read with
/// [`Error::SourceChanged`].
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
    /// read whose URL is refused, as after it expired, signs a new one once. A clone of the source
    /// has no URL yet. The cursor holds the file's time of last change, as the disk reports it, and
    /// a hash of its `ETag`.
    ///
    /// A file on a local disk is read in place. A read after the file changed fails with
    /// [`Error::SourceChanged`]. A file that only the fallback of a read-through disk has is copied
    /// to a temporary file once, when the disk's primary is local and doesn't get the file.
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

    /// A Parquet file in memory. The source hashes the bytes once, here.
    pub fn bytes(bytes: impl Into<Arc<[u8]>>) -> Self {
        let bytes = bytes.into();
        Self {
            file: Place::Memory(hashed("", &bytes), bytes),
            parked: Parked::default(),
        }
    }
}

impl Source for Parquet {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (file, cursor, mark) = self.file.local(cursor).await?;
        let from = cursor.map(group).transpose()?;
        let position = from.map_or_else(Position::default, |(position, _)| position);
        let (page, reader) = self
            .parked
            .ask(position, limit, || parquet_reader(file, position))
            .await?;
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
            self.parked.park(page.next, reader);
        }

        self.file.marked(group_records(page), &mark).await
    }
}

fn parquet_reader(file: Local<Arc<[u8]>>, from: Position) -> Reader<Groups, ParquetError> {
    Reader::new(|requests| async move {
        match file {
            Local::Memory(bytes) => crate::parquet::serve_bytes(bytes, from, requests).await,
            Local::File(path) => {
                let file = std::fs::File::open(&path).map_err(|error| ParquetError::Unreadable {
                    message: format!("{}: {error}", path.display()),
                });
                crate::parquet::serve_file(file, from, requests).await;
            }
            Local::Remote(file) => {
                crate::parquet::serve_seekable(buffered(file), from, requests).await;
            }
        }
    })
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
/// A resume fetches each page once: the reads of one page share it, and it holds only the page's
/// records that no read returned yet. A read from another page, or from a record read before,
/// fetches the page. A page that loses a record read before fails the read with
/// [`Error::SourceChanged`]. A record that moves to another page is lost, or read twice.
/// [`total`](Rest::total) stops the run at a page whose API counts more or fewer records than
/// before. The checkpoint holds the next page's URL or cursor, as the API sent it.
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
    total: Option<Arc<str>>,
    fetched: Mutex<Option<Fetched>>,
}

impl Clone for Rest {
    fn clone(&self) -> Self {
        Self {
            request: self.request.clone(),
            records: Arc::clone(&self.records),
            pages: self.pages.clone(),
            total: self.total.clone(),
            fetched: Mutex::default(),
        }
    }
}

#[derive(Debug)]
struct Fetched {
    page: String,
    read: usize,
    records: vec::IntoIter<Vec<(String, String)>>,
    next: Option<String>,
    total: Option<u64>,
}

#[derive(Clone, Debug)]
enum Pages {
    Link,
    Number { query: Arc<str> },
    Cursor { query: Arc<str>, next: Arc<str> },
}

impl Rest {
    /// The API that `request` reads. Its body is the array of records, and its `Link` header
    /// names the next page by `rel="next"`. A next URL keeps the request's options, and the
    /// parameters of its `query` that the next URL lacks.
    ///
    /// Give a parameter that a next URL changes, such as an offset, in the request's URL, not in
    /// its `query`. A next URL with another value of a parameter of the `query` fails the read
    /// with [`Error::Unreadable`], which names the parameter.
    pub fn new(request: PendingRequest) -> Self {
        Self {
            request,
            records: Arc::from(""),
            pages: Pages::Link,
            total: None,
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
    ///
    /// The URL of the request can give the number of the first page, such as `?page=0` for an API
    /// that counts its pages from 0. Give it there, not in the request's `query`: a request with
    /// the parameter in its `query` fails the read with [`Error::Unreadable`].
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
    ///
    /// The URL of the request can give the first cursor, such as `?cursor=*`. Give it there, not
    /// in the request's `query`: a request with the parameter in its `query` fails the read with
    /// [`Error::Unreadable`].
    #[must_use]
    pub fn page_cursor(mut self, query: impl Into<Arc<str>>, next: impl Into<Arc<str>>) -> Self {
        self.pages = Pages::Cursor {
            query: query.into(),
            next: next.into(),
        };
        self
    }

    /// The API's total count of records is the whole number at the JSON pointer `pointer` of the
    /// body of each page, such as `/meta/total`. The cursor holds it, and a page with another
    /// total fails the read with [`Error::SourceChanged`].
    ///
    /// So a record that the API adds or removes during a run stops the run, before it loses
    /// records or reads them twice. A change that keeps the total passes, such as one record
    /// added and one removed, or a new order. A page without the total fails the read with
    /// [`Error::Unreadable`].
    #[must_use]
    pub fn total(mut self, pointer: impl Into<Arc<str>>) -> Self {
        self.total = Some(pointer.into());
        self
    }
}

impl Source for Rest {
    async fn read(&self, cursor: Option<&str>, limit: usize) -> laravel::Result<Records> {
        let (read, total, page) = cursor.map_or(Ok((0, None, "")), on_page)?;
        let kept = self
            .fetched
            .lock()
            .ok()
            .and_then(|mut slot| slot.take())
            .filter(|fetched| fetched.page == page && fetched.read <= read);
        let mut fetched = match kept {
            Some(fetched) => fetched,
            None => self.fetch(cursor, page).await?,
        };
        if let (Some(before), Some(now)) = (total, fetched.total)
            && before != now
        {
            return Err(Error::SourceChanged {
                change: format!("its API counted {before} records, and counts {now} now"),
            }
            .into());
        }
        let length = fetched.read + fetched.records.len();
        if read > length {
            return Err(Error::SourceChanged {
                change: format!("its page had {read} records or more, and has {length} records"),
            }
            .into());
        }
        let records: Vec<Record> = fetched
            .records
            .by_ref()
            .skip(read - fetched.read)
            .take(limit)
            .map(Record::new)
            .collect();
        fetched.read = read + records.len();
        let total = fetched.total.map_or_default(|total| format!("/{total}"));
        let ended = fetched.read == length;
        let read = match &fetched.next {
            Some(next) if ended => Records::new(records, format!("0{total} {next}"), false),
            _ => Records::new(records, format!("{}{total} {page}", fetched.read), ended),
        };
        if let Ok(mut slot) = self.fetched.lock() {
            *slot = Some(fetched);
        }
        Ok(read)
    }
}

impl Rest {
    async fn fetch(&self, cursor: Option<&str>, page: &str) -> laravel::Result<Fetched> {
        let request = match (&self.pages, page) {
            (Pages::Link, "") => self.request.clone(),
            (Pages::Link, url) => self.request.request(
                self.request.method().clone(),
                unrepeated(&self.request, url)?,
            ),
            (Pages::Number { query } | Pages::Cursor { query, .. }, page) => {
                turned(&self.request, query, page)?
            }
        };
        let response = request.ensure_successful().send().await?;
        let url = response.url();
        let next_at = match &self.pages {
            Pages::Cursor { next, .. } => Some(&**next),
            Pages::Link | Pages::Number { .. } => None,
        };
        let RestPage {
            records,
            next,
            total,
        } = crate::rest::page(
            response.bytes(),
            &self.records,
            next_at,
            self.total.as_deref(),
        )
        .map_err(|error| not_records(&error, url))?;
        let next = match &self.pages {
            Pages::Link => response
                .header("link")
                .and_then(crate::rest::next_link)
                .map(|link| linked(url, link))
                .transpose()?,
            Pages::Number { .. } if records.is_empty() => None,
            Pages::Number { query } => Some(next_number(&self.request, query, cursor, page)?),
            Pages::Cursor { .. } => next,
        };
        Ok(Fetched {
            page: page.to_owned(),
            read: 0,
            records: records.into_iter(),
            next,
            total,
        })
    }
}

fn own_query(request: &PendingRequest) -> Option<Url> {
    request
        .request(request.method().clone(), "http://localhost/")
        .url()
        .ok()
}

fn turned(request: &PendingRequest, name: &str, page: &str) -> Result<PendingRequest, Error> {
    let (Some(own), Ok(mut url)) = (own_query(request), request.url()) else {
        return Ok(request.clone());
    };
    if own.query_pairs().any(|(own, _)| own == name) {
        return Err(Error::Unreadable {
            record: 0,
            message: format!(
                "the request of {} has the parameter `{name}` of its page in its `query`, so the \
                 request for the next page would have it twice; give the first `{name}` in the URL \
                 of the request, not in its `query`",
                without_query(url.as_str())
            ),
        });
    }
    if page.is_empty() {
        return Ok(request.clone());
    }
    let of_the_url = url.query_pairs().count() - own.query_pairs().count();
    let kept: Vec<&str> = url
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|text| !text.is_empty())
        .zip(url.query_pairs())
        .take(of_the_url)
        .filter(|(_, (own, _))| own != name)
        .map(|(text, _)| text)
        .collect();
    let kept = kept.join("&");
    url.set_query(Some(&*kept).filter(|kept| !kept.is_empty()));
    Ok(request
        .request(request.method().clone(), url)
        .query([(name, page)]))
}

fn unrepeated(request: &PendingRequest, next: &str) -> Result<String, Error> {
    let (Some(own), Ok(mut next)) = (own_query(request), Url::parse(next)) else {
        return Ok(next.to_owned());
    };
    let mut own: Vec<_> = own.query_pairs().collect();
    let kept: Vec<&str> = next
        .query()
        .unwrap_or_default()
        .split('&')
        .filter(|text| !text.is_empty())
        .zip(next.query_pairs())
        .filter(|(_, pair)| {
            own.iter()
                .position(|own| own == pair)
                .map(|at| own.swap_remove(at))
                .is_none()
        })
        .map(|(text, _)| text)
        .collect();
    if let Some((name, _)) = next
        .query_pairs()
        .find(|(name, _)| own.iter().any(|(own, _)| own == name))
    {
        return Err(Error::Unreadable {
            record: 0,
            message: format!(
                "the `Link` header names a next page of {} with other values of the query \
                 parameter `{name}` than the request's `query`; give `{name}` in the URL of the \
                 request, not in its `query`",
                without_query(next.as_str())
            ),
        });
    }
    let kept = kept.join("&");
    next.set_query(
        Some(&kept)
            .filter(|kept| !kept.is_empty())
            .map(String::as_str),
    );
    Ok(next.into())
}

fn on_page(cursor: &str) -> Result<(usize, Option<u64>, &str), Error> {
    cursor
        .split_once(' ')
        .and_then(|(read, page)| {
            let (read, total) = match read.split_once('/') {
                Some((read, total)) => (read, Some(total.parse().ok()?)),
                None => (read, None),
            };
            Some((read.parse().ok()?, total, page))
        })
        .ok_or_else(|| Error::InvalidCursor {
            cursor: cursor.to_owned(),
        })
}

fn next_number(
    request: &PendingRequest,
    name: &str,
    cursor: Option<&str>,
    page: &str,
) -> Result<String, Error> {
    let after = |page: &str| Some(page.parse::<u64>().ok()?.checked_add(1)?.to_string());
    if !page.is_empty() {
        return after(page).ok_or_else(|| Error::InvalidCursor {
            cursor: cursor.unwrap_or_default().to_owned(),
        });
    }
    let first = request.url().ok().and_then(|url| {
        url.query_pairs()
            .find(|(own, _)| own == name)
            .map(|(_, first)| first.into_owned())
    });
    let first = first.as_deref().unwrap_or("1");
    after(first).ok_or_else(|| Error::Unreadable {
        record: 0,
        message: format!(
            "the URL of the request gives the parameter `{name}` of its page the value \
             \"{first}\", which isn't a page number"
        ),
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
        RestError::NoTotal { at } => {
            format!("the response of {url} has no whole number at \"{at}\", its total of records")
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
/// Each run reads the whole table. With
/// [`changed_since_last_run`](Table::changed_since_last_run), a run reads only the rows that
/// changed since the last one.
///
/// ```
/// use std::time::Duration;
///
/// use laravel::db::col;
/// use redhaven_conveyance::Table;
///
/// let table = Table::new("legacy_customers");
/// let legacy = Table::on("legacy", "customers");
/// let by_code = Table::on("legacy", "customers").by("code");
/// let live = Table::on("legacy", "customers").changed_at("updated_at");
/// let changes = Table::on("legacy", "customers")
///     .changed_since_last_run("updated_at", Duration::from_mins(5));
/// let active = Table::on("legacy", "customers").filter(col("active").eq(true));
/// ```
#[derive(Clone, Debug)]
pub struct Table {
    connection: Option<Arc<str>>,
    name: Arc<str>,
    key: Arc<str>,
    changed_at: Option<Arc<str>>,
    overlap: Option<Duration>,
    filters: Vec<db::Condition>,
}

impl UnwindSafe for Table {}
impl RefUnwindSafe for Table {}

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
            overlap: None,
            filters: Vec::new(),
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
            overlap: None,
            filters: Vec::new(),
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
        self.overlap = None;
        self
    }

    /// Reads only the rows that changed since the feed's last done run, by the time of their last
    /// change in the column `column`, such as `updated_at`.
    ///
    /// The first run reads the whole table, as with [`changed_at`](Self::changed_at). Each later
    /// run starts at the latest time that the last done run read up to, less `overlap`, in whole
    /// seconds. It reads the rows from there up to the table's latest time, in the order of the
    /// time, then of the key. A run that failed or was cancelled moves nothing, so the next run
    /// reads its changes too.
    ///
    /// **A row that a run misses stays missing**, since no later run reads it, until it changes
    /// again. So give an `overlap` longer than the longest transaction that writes the table, and
    /// than the lag of a read replica: a transaction can commit a row with a time that a run
    /// already read past. Five minutes suit most applications. The rows of the overlap are read
    /// again in each run, so the feed's [`write`](crate::Feed::write) must replace the row that
    /// it wrote before, as an upsert does.
    ///
    /// **Never delete in [`finish`](crate::Feed::finish) the rows that such a run didn't write.**
    /// They are the rows that didn't change.
    ///
    /// Give the feed [`SUPERSEDES`](crate::Feed::SUPERSEDES). Without it, an older run that a call
    /// resumes late, or a retry of its rejected records, writes its older rows over newer ones, and
    /// no later run writes the newer ones again.
    ///
    /// These need a run of the whole table, from the same feed with
    /// [`changed_at`](Self::changed_at) in place of this, such as once a night:
    ///
    /// - A row that the table deleted, or that left the [`filter`](Self::filter).
    /// - A change that doesn't move the row's time, and a new row whose time is null.
    /// - A row that an earlier run rejected, once the feed's rule is mended.
    ///
    /// The next run goes on from that one. A run also reads the whole table when the feed has no
    /// done run in the tenant, as after a [`forget_runs`](crate::forget_runs), or none of its
    /// [`VERSION`](crate::Feed::VERSION). So raise the version with a change of the table, the
    /// key, the filter, or the feed's [`input`](crate::Feed::input).
    ///
    /// All done runs of the feed's [`NAME`](crate::Feed::NAME) in the tenant count, whatever the
    /// feed's fields. So give two tables, or two filters, a feed each.
    ///
    /// A time in the future, such as `9999-12-31`, doesn't hold the next runs: a run starts no
    /// later than the last one did, on the clock of UTC. Its row is read in each run. In a column of
    /// a local time behind UTC, such a row still hides the changes of the hours between the two. A
    /// column of integers, or of texts that aren't timestamps, has no such check, and takes only
    /// an `overlap` of [`Duration::ZERO`].
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use redhaven_conveyance::Table;
    ///
    /// fn customers(whole: bool) -> Table {
    ///     let table = Table::on("legacy", "customers");
    ///     if whole {
    ///         table.changed_at("updated_at")
    ///     } else {
    ///         table.changed_since_last_run("updated_at", Duration::from_mins(5))
    ///     }
    /// }
    /// ```
    #[must_use]
    pub fn changed_since_last_run(
        mut self,
        column: impl Into<Arc<str>>,
        overlap: Duration,
    ) -> Self {
        self.changed_at = Some(column.into());
        self.overlap = Some(overlap);
        self
    }

    /// Reads only the rows that meet `condition`, a condition of `laravel::db`.
    ///
    /// Each call adds its condition with `and`, as the framework's `filter` does. A `None` adds no
    /// condition.
    ///
    /// - A resume reads on with the filter that the feed gives then, from the cursor. A row before
    ///   the cursor that only a new filter takes isn't in the run. So keep the filter the same for
    ///   the whole run, and change the feed's [`VERSION`](crate::Feed::VERSION) with its filter.
    /// - With [`changed_at`](Self::changed_at), a row that a change brings into the filter during
    ///   the run is in the run. A row that a change takes out of the filter isn't read again, so
    ///   what the run wrote of it stays.
    ///
    /// ```
    /// use laravel::db::col;
    /// use redhaven_conveyance::Table;
    ///
    /// let active = Table::on("legacy", "customers")
    ///     .filter(col("status").eq("active") | col("status").eq("trial"))
    ///     .filter(!col("email").is_null());
    /// ```
    #[must_use]
    pub fn filter(mut self, condition: impl db::IntoCondition) -> Self {
        self.filters.extend(condition.into_condition());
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
            Pass::Since(from) => match self.latest(time).await? {
                Some(until) => {
                    let since = col(time).ge(from.value());
                    let rows = self.up_to(time, &until, Some(since), limit).await?;
                    let end = rows.len() < limit;
                    let last = rows.last();
                    let changes = Pass::Changes {
                        until,
                        time: last.map(|row| self.time_in(row, time)).transpose()?,
                        after: last.map(|row| self.key_in(row)).transpose()?,
                    };
                    (rows, changes, end)
                }
                None => (Vec::new(), Pass::Since(from), true),
            },
        };
        Ok(records_of(rows, pass.cursor(), end))
    }

    fn continues(&self) -> bool {
        self.overlap.is_some()
    }

    fn after_run(&self, cursor: &str, started: Timestamp) -> laravel::Result<Option<String>> {
        let Some(
            Pass::Keys {
                mark: Some(last), ..
            }
            | Pass::Changes { until: last, .. }
            | Pass::Since(last),
        ) = Pass::of(cursor)
        else {
            return Ok(None);
        };
        Ok(Some(Pass::Since(self.start(last, started)?).cursor()))
    }
}

impl Table {
    fn rows(&self) -> db::Builder {
        let rows = db::table(&*self.name)
            .when_some(self.connection.as_deref(), |rows, connection| {
                rows.connection(connection)
            });
        self.filters.iter().cloned().fold(rows, db::Builder::filter)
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
                let latest = value.time().ok_or_else(|| self.no_time(time))?;
                self.allows(&latest)?;
                Ok(Some(latest))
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
            let later = at.map(|at| col(time).gt(at.value()));
            rows.extend(self.up_to(time, until, later, limit - rows.len()).await?);
        }
        Ok(rows)
    }

    async fn up_to(
        &self,
        time: &str,
        until: &Key,
        from: Option<db::Condition>,
        limit: usize,
    ) -> laravel::Result<Vec<Fields>> {
        self.rows()
            .filter(col(time).le(until.value()))
            .filter(from)
            .order_by(time)
            .order_by(&*self.key)
            .limit(rows_of(limit))
            .get()
            .await
    }

    fn allows(&self, latest: &Key) -> Result<(), Error> {
        match self.overlap {
            Some(overlap) if !overlap.is_zero() && latest.clock().is_none() => {
                Err(Error::Unreadable {
                    record: 0,
                    message: format!(
                        "the time \"{}\" of {} is no timestamp such as 2026-12-24T10:00:00, so it \
                         has no overlap; give `changed_since_last_run` an overlap of \
                         `Duration::ZERO`",
                        latest.text(),
                        self.shown()
                    ),
                })
            }
            _ => Ok(()),
        }
    }

    fn start(&self, last: Key, started: Timestamp) -> Result<Key, Error> {
        self.allows(&last)?;
        let started = Key::Text(started.to_string()).clock();
        let (Some((clock, separator)), Some((started, _))) = (last.clock(), started) else {
            return Ok(last);
        };
        let from = clock
            .min(started)
            .saturating_sub(self.overlap.unwrap_or_default());
        Ok(Key::Text(shown_with(from, separator)))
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
    Since(Key),
}

impl Pass {
    fn cursor(&self) -> String {
        let shown = |key: &Option<Key>| key.as_ref().map(Key::to_string);
        match self {
            Self::Keys { mark, after } => serde_json::json!([shown(mark), shown(after)]),
            Self::Changes { until, time, after } => {
                serde_json::json!([until.to_string(), shown(time), shown(after)])
            }
            Self::Since(from) => serde_json::json!([from.to_string()]),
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
        match (keys.next()?, keys.next(), keys.next(), keys.next()) {
            (Some(from), None, None, None) => Some(Self::Since(from)),
            (mark, Some(after), None, None) => Some(Self::Keys { mark, after }),
            (Some(until), Some(time), Some(after), None) => {
                Some(Self::Changes { until, time, after })
            }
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

    fn text(&self) -> String {
        match self {
            Self::Number(key) => key.to_string(),
            Self::Text(key) => key.clone(),
        }
    }

    fn clock(&self) -> Option<(DateTime, char)> {
        let text = self.text();
        let seconds = text.get(..SECONDS)?;
        let separator = seconds.chars().nth(DATE)?;
        let clock: DateTime = seconds.parse().ok()?;
        (shown_with(clock, separator) == seconds).then_some((clock, separator))
    }
}

const DATE: usize = "2026-12-24".len();
const SECONDS: usize = "2026-12-24T10:00:00".len();

fn shown_with(clock: DateTime, separator: char) -> String {
    let text = clock.to_string();
    text.chars()
        .take(SECONDS)
        .enumerate()
        .map(|(at, char)| if at == DATE { separator } else { char })
        .collect()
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
    Memory(Arc<str>, M),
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
    ) -> laravel::Result<(Local<M>, Option<&'a str>, Arc<str>)> {
        let (file, mark) = self.open().await?;
        let Some(cursor) = cursor else {
            let Some(tick) = unsettled(&mark) else {
                return Ok((file, None, mark));
            };
            tokio::time::sleep(tick).await;
            let (file, now) = self.open().await?;
            same(&mark, &now)?;
            return Ok((file, None, now));
        };
        let cursor = unmarked(cursor, &mark)?;
        Ok((file, Some(cursor), mark))
    }

    async fn open(&self) -> laravel::Result<(Local<M>, Arc<str>)> {
        match self {
            Self::File(path) => {
                let changed = std::fs::metadata(path).and_then(|file| file.modified());
                Ok((Local::File(path.clone()), mark(changed.ok())))
            }
            Self::Memory(mark, memory) => Ok((Local::Memory(memory.clone()), Arc::clone(mark))),
            Self::Disk(stored) => stored.open().await,
            Self::Sftp(remote) => {
                let (file, mark) = remote.open().await?;
                Ok((Local::Remote(Box::new(file)), mark))
            }
        }
    }

    async fn marked(&self, read: Records, mark: &str) -> laravel::Result<Records> {
        if !matches!(self, Self::Sftp(_)) {
            let (_, now) = self.open().await?;
            same(mark, &now)?;
        }
        Ok(Records {
            records: read.records,
            cursor: format!("{}@{mark}", read.cursor),
            end: read.end,
        })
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
    InPlace(PathBuf),
    Copy(Copy),
    Signed(Arc<Signed>),
}

#[derive(Debug)]
struct Copy {
    path: tempfile::TempPath,
    mark: Arc<str>,
}

struct Signed {
    disk: Disk,
    path: Arc<str>,
    url: Mutex<String>,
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

const REFUSED: [u16; 3] = [400, 401, 403];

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
            let kept = Arc::new(if let Some(path) = disk.path(&self.path)? {
                let file = disk.read_stream(&self.path).await;
                let file = file.map_err(|error| match error.downcast_ref::<NotFound>() {
                    Some(_) => self.missing(),
                    None => error,
                })?;
                if path.is_file() {
                    Kept::InPlace(path)
                } else {
                    Kept::Copy(copy(file).await?)
                }
            } else {
                Kept::Signed(Arc::new(self.sign(disk).await?))
            });
            if let Ok(mut slot) = self.kept.lock() {
                *slot = Some(Arc::clone(&kept));
            }
            kept
        };
        Ok(match &*kept {
            Kept::InPlace(path) => match std::fs::metadata(path) {
                Ok(file) => (Local::File(path.clone()), mark(file.modified().ok())),
                Err(error) => {
                    return Err(Error::Unreadable {
                        record: 0,
                        message: format!(
                            "the disk \"{}\" can't read \"{}\": {error}",
                            self.disk, self.path
                        ),
                    }
                    .into());
                }
            },
            Kept::Copy(copy) => (Local::File(copy.path.to_path_buf()), Arc::clone(&copy.mark)),
            Kept::Signed(signed) => (
                Local::Remote(Box::new(Ranged::of(signed))),
                Arc::clone(&signed.mark),
            ),
        })
    }

    async fn sign(&self, disk: Disk) -> laravel::Result<Signed> {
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
        let size = match status.as_u16() {
            206 => probe
                .header("content-range")
                .and_then(|range| range.rsplit_once('/'))
                .and_then(|(_, size)| size.parse().ok()),
            416 => Some(0),
            _ => None,
        }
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
        let etag = probe.header("etag").map(str::to_owned);
        let changed = mark(changed);
        Ok(Signed {
            disk,
            path: Arc::clone(&self.path),
            url: Mutex::new(url),
            size,
            mark: match &etag {
                Some(etag) => hashed(&changed, etag.as_bytes()),
                None => changed,
            },
            etag,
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

async fn copy(mut file: ReadFile) -> laravel::Result<Copy> {
    let (copy, path) = tempfile::NamedTempFile::new()?.into_parts();
    let mut copy = tokio::fs::File::from_std(copy);
    let mut content = HASH_OF_NOTHING;
    while let Some(chunk) = file.stream.next().await {
        let chunk = chunk?;
        content = hash(content, &chunk);
        copy.write_all(&chunk).await?;
    }
    copy.flush().await?;
    Ok(Copy {
        path,
        mark: format!("{}#{content:016x}", mark(file.metadata.last_modified)).into(),
    })
}

impl Signed {
    async fn renew(&self) -> laravel::Result<()> {
        let url = self.disk.temporary_url(&self.path, SIGNED_FOR).await?;
        *self.url.lock().unwrap_or_else(PoisonError::into_inner) = url;
        Ok(())
    }
}

struct Ranged {
    signed: Arc<Signed>,
    position: u64,
    body: Option<Body>,
    runtime: Handle,
}

struct Body {
    chunks: BoxStream<'static, Result<bytes::Bytes, ClientError>>,
    unread: bytes::Bytes,
}

impl Ranged {
    fn of(signed: &Arc<Signed>) -> Self {
        Self {
            signed: Arc::clone(signed),
            position: 0,
            body: None,
            runtime: Handle::current(),
        }
    }

    fn ask(&self) -> io::Result<StreamedResponse> {
        let url = self.signed.url.lock();
        let url = url.unwrap_or_else(PoisonError::into_inner).clone();
        let mut request = client::get(&url)
            .header("range", format!("bytes={}-", self.position))
            .redact_url();
        if let Some(etag) = &self.signed.etag {
            request = request.header("if-match", etag);
        }
        self.runtime
            .block_on(request.stream())
            .map_err(io::Error::other)
    }

    fn body(&self) -> io::Result<Body> {
        let mut response = self.ask()?;
        if REFUSED.contains(&response.status().as_u16()) {
            self.runtime
                .block_on(self.signed.renew())
                .map_err(io::Error::other)?;
            response = self.ask()?;
        }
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
        if buffer.is_empty() || self.position >= self.signed.size {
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
            SeekFrom::End(offset) => self.signed.size.checked_add_signed(offset),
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

const HASH_OF_NOTHING: u64 = 0xcbf2_9ce4_8422_2325;

fn hash(before: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(before, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn hashed(changed: &str, content: &[u8]) -> Arc<str> {
    format!("{changed}#{:016x}", hash(HASH_OF_NOTHING, content)).into()
}

const SETTLED_AFTER: Duration = Duration::from_hours(24);

const TICK: Duration = Duration::from_millis(20);

const TICK_IN_SECONDS: Duration = Duration::from_millis(1_100);

fn unsettled(mark: &str) -> Option<Duration> {
    let changed = Duration::from_nanos(mark.parse().ok()?);
    let settled = SystemTime::now()
        .duration_since(UNIX_EPOCH + changed + SETTLED_AFTER)
        .is_ok();
    let tick = match changed.subsec_nanos() {
        0 => TICK_IN_SECONDS,
        _ => TICK,
    };
    (!settled).then_some(tick)
}

fn unmarked<'a>(cursor: &'a str, now: &str) -> Result<&'a str, Error> {
    let in_memory = now.starts_with('#');
    match cursor.rsplit_once('@') {
        Some((cursor, mark)) if mark.starts_with('#') == in_memory => {
            same(mark, now).map(|()| cursor)
        }
        None if in_memory => Ok(cursor),
        _ => Err(Error::InvalidCursor {
            cursor: cursor.to_owned(),
        }),
    }
}

fn same(mark: &str, now: &str) -> Result<(), Error> {
    let (changed, content) = mark.split_once('#').unwrap_or((mark, ""));
    let (changed_now, content_now) = now.split_once('#').unwrap_or((now, ""));
    let change = if changed != changed_now {
        format!(
            "its time of last change was {changed}, and is {changed_now}, in nanoseconds since 1970"
        )
    } else if !content.is_empty() && content != content_now {
        format!(
            "the hash of its content, or of its `ETag`, was {content}, and is \"{content_now}\""
        )
    } else {
        return Ok(());
    };
    Err(Error::SourceChanged { change })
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
            host_key: HostKey::Key(host_key.into()),
        }
    }

    /// The SFTP server at `host`, on the port 22, with its host keys from the file `known_hosts`,
    /// such as `/home/app/.ssh/known_hosts`. Each connection reads the file.
    ///
    /// A line of the file names the host in any form that OpenSSH writes: as it is, hashed, or
    /// with `*`, `?`, and `!`. It names a host on another port than 22 as `[host]:port`. The
    /// server may have any of its keys in the file. A key on a `@revoked` line stops the run. A
    /// `@cert-authority` line gives no host key, since Conveyance checks no host certificate. A
    /// host without a key in the file stops the run before the connection, and nothing adds it.
    pub fn known_server(host: impl Into<String>, known_hosts: impl Into<PathBuf>) -> SftpServer {
        SftpServer {
            host: host.into(),
            port: 22,
            host_key: HostKey::KnownHosts(known_hosts.into()),
        }
    }
}

/// An SFTP server and its host key, before the login of its user. [`Sftp::server`] or
/// [`Sftp::known_server`] makes one, and its login makes the [`Sftp`] that a source reads from.
#[derive(Clone, Debug)]
pub struct SftpServer {
    host: String,
    port: u16,
    host_key: HostKey,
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
    ///
    /// A server that takes no password by itself can ask for it, by a keyboard-interactive login.
    /// Then the password answers its one hidden prompt. A server that asks for more, such as a
    /// one-time code, stops the run. The password never answers a prompt that shows its answer.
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
                certificate: None,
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
                certificate: None,
            },
        )
    }

    /// The login of `user` with `certificate`, the user certificate of the private key `key`, both
    /// in the OpenSSH format. The certificate is the text of a file such as `id_ed25519-cert.pub`.
    /// The `passphrase` is that of an encrypted key.
    pub fn certificate(
        self,
        user: impl Into<String>,
        key: impl Into<String>,
        passphrase: Option<String>,
        certificate: impl Into<String>,
    ) -> Sftp {
        self.login(
            user.into(),
            Login::Key {
                key: key.into(),
                passphrase,
                certificate: Some(certificate.into()),
            },
        )
    }

    /// The login of `user` with a key of the SSH agent at `socket`, the path in the environment
    /// variable `SSH_AUTH_SOCK`.
    ///
    /// The server gets the agent's keys and certificates in the agent's order, and at most six of
    /// them, since a server ends a connection after a few refusals. The agent keeps its keys, and
    /// signs each login. The agent is reached by a Unix socket, so on Windows the login stops the
    /// run.
    pub fn agent(self, user: impl Into<String>, socket: impl Into<PathBuf>) -> Sftp {
        self.login(user.into(), Login::Agent(socket.into()))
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
        let host_key = match host_key {
            HostKey::Key(key) => format!("\"{key}\""),
            HostKey::KnownHosts(file) => format!(
                "an unrevoked key in the known_hosts file \"{}\"",
                file.display()
            ),
        };
        let message = match error {
            SftpError::InvalidHostKey { message } => {
                format!("the host key of {server} isn't an OpenSSH public key: {message}")
            }
            SftpError::InvalidKey { message } => format!(
                "the private key of the user \"{user}\" of {server} isn't an OpenSSH private \
                 key, or its passphrase is wrong: {message}"
            ),
            SftpError::InvalidCertificate { message } => format!(
                "the certificate of the user \"{user}\" of {server} isn't an OpenSSH certificate: \
                 {message}"
            ),
            SftpError::InvalidKnownHosts { message } => format!(
                "the source expects {host_key} for {server}, and can't read the file: {message}"
            ),
            SftpError::UnknownHost { name } => format!(
                "the source expects {host_key} for {server}, and the file has none for \"{name}\", \
                 where a @cert-authority line gives none"
            ),
            SftpError::Agent { message } => {
                format!("the SSH agent gave the user \"{user}\" no login to {server}: {message}")
            }
            SftpError::Unreachable { message } => format!("{server} can't be reached: {message}"),
            SftpError::OtherHostKey { presented } => format!(
                "{server} presented the host key \"{presented}\", and the source expects {host_key}"
            ),
            SftpError::Refused => format!("{server} refused the login of the user \"{user}\""),
            SftpError::AskedForMore => format!(
                "{server} asked the user \"{user}\" for more than one password, such as a one-time \
                 code"
            ),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_with_the_mark_of_its_source_is_the_cursor_before_the_mark() {
        for (cursor, now) in [
            ("12/40@1734630000123456789", "1734630000123456789"),
            ("12/40@-", "-"),
            ("12/40@5#af63dc4c8601ec8c", "5#af63dc4c8601ec8c"),
            ("12/40@#af63dc4c8601ec8c", "#af63dc4c8601ec8c"),
        ] {
            assert_eq!(unmarked(cursor, now).ok(), Some("12/40"), "{cursor}");
        }
        assert_eq!(unmarked("a@b@5", "5").ok(), Some("a@b"));
    }

    #[test]
    fn a_cursor_of_0_2_7_is_checked_by_the_time_or_nothing_beside_the_length() {
        assert_eq!(
            unmarked("12/40@5", "5#af63dc4c8601ec8c").ok(),
            Some("12/40")
        );
        assert_eq!(unmarked("12/40", "#af63dc4c8601ec8c").ok(), Some("12/40"));
        assert!(
            matches!(
                unmarked("12/40@5", "6#af63dc4c8601ec8c"),
                Err(Error::SourceChanged { .. })
            ),
            "a file on S3 with another time"
        );
    }

    #[test]
    fn a_mark_that_another_kind_of_source_wrote_is_an_invalid_cursor() {
        for (cursor, now) in [
            ("12/40", "6"),
            ("12/40@5", "#af63dc4c8601ec8c"),
            ("12/40@#af63dc4c8601ec8c", "5"),
        ] {
            assert!(
                matches!(unmarked(cursor, now), Err(Error::InvalidCursor { cursor: named }) if named == cursor),
                "{cursor}"
            );
        }
    }

    #[test]
    fn another_time_or_another_hash_is_a_change_of_the_source() {
        for (mark, now, expected) in [
            (
                "5",
                "6",
                "its time of last change was 5, and is 6, in nanoseconds since 1970",
            ),
            (
                "5#a",
                "6#a",
                "its time of last change was 5, and is 6, in nanoseconds since 1970",
            ),
            (
                "5#a",
                "5#b",
                "the hash of its content, or of its `ETag`, was a, and is \"b\"",
            ),
            (
                "5#a",
                "5",
                "the hash of its content, or of its `ETag`, was a, and is \"\"",
            ),
        ] {
            let error = same(mark, now).unwrap_err();
            assert!(
                matches!(&error, Error::SourceChanged { change } if change == expected),
                "{error:?}"
            );
        }
    }

    #[test]
    fn the_hash_of_a_content_is_its_64_bit_fnv_1a_hash() {
        assert_eq!(&*hashed("", b""), "#cbf29ce484222325");
        assert_eq!(&*hashed("5", b"a"), "5#af63dc4c8601ec8c");
        assert_eq!(
            hash(hash(HASH_OF_NOTHING, b"foo"), b"bar"),
            0x8594_4171_f739_67e8
        );
    }

    #[test]
    fn a_file_that_changed_in_the_last_day_settles_after_a_tick_of_its_clock() {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let hour = Duration::from_hours(1);
        let ago = |hours: u32| now.checked_sub(hours * hour).unwrap();
        let at = |since: Duration, nanos: u32| format!("{}{nanos:09}", since.as_secs());

        for since in [now, ago(23), now + hour] {
            assert_eq!(unsettled(&at(since, 0)), Some(TICK_IN_SECONDS));
            assert_eq!(unsettled(&at(since, 1)), Some(TICK));
        }
        assert_eq!(unsettled(&at(ago(25), 1)), None);
        for other in [
            "-",
            "#af63dc4c8601ec8c",
            "1734630000123456789#af63dc4c8601ec8c",
        ] {
            assert_eq!(unsettled(other), None, "{other}");
        }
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
    fn the_debug_text_of_a_parked_reader_names_it_and_leaves_its_file_out() {
        let parked = Parked::<u32, Sheet, XlsxError>::default();
        parked.park(2, Reader::new(|_| std::future::ready(())));

        assert_eq!(format!("{parked:?}"), "Parked { .. }");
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
    fn a_run_starts_the_overlap_before_the_last_time_and_no_later_than_the_last_run() {
        let started = "2026-12-24T10:00:00.7Z".parse().unwrap();
        let start = |last: &str, overlap| {
            let table = Table::new("customers").changed_since_last_run("updated_at", overlap);
            let start = table.start(Key::Text(last.to_owned()), started);
            start.ok().map(|start| start.text())
        };
        let minutes = Duration::from_mins(5);
        for (last, overlap, expected) in [
            ("2026-12-24T09:00:00.25", minutes, "2026-12-24T08:55:00"),
            ("2026-12-24 00:03:00", minutes, "2026-12-23 23:58:00"),
            ("2026-12-24 09:00:00+00:00", minutes, "2026-12-24 08:55:00"),
            (
                "2026-12-24T09:00:00",
                Duration::from_millis(500),
                "2026-12-24T08:59:59",
            ),
            ("2026-12-24T10:00:01", Duration::ZERO, "2026-12-24T10:00:00"),
            ("9999-12-31 23:59:59", minutes, "2026-12-24 09:55:00"),
            ("20261224T090000.000", Duration::ZERO, "20261224T090000.000"),
            ("v7", Duration::ZERO, "v7"),
        ] {
            assert_eq!(start(last, overlap).as_deref(), Some(expected), "{last}");
        }
        for last in [
            "20261224T090000.000",
            "2026-12-24",
            "v7",
            "\u{fc}ber den Tag hinaus",
        ] {
            assert_eq!(start(last, minutes), None, "{last}");
        }
    }

    #[test]
    fn a_value_past_the_headers_is_named_by_its_column() {
        let page = Page {
            headers: Headers {
                names: vec!["a".into()],
                end: 2,
                encoding: encoding_rs::UTF_8,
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
