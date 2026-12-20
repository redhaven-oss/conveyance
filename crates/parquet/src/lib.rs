//! Internal to `redhaven-conveyance`, and not for direct use. An application adds
//! `redhaven-conveyance`, and it brings this crate with it.
//!
//! Reads the rows of a Parquet file from a row group and a row. A page holds the names of the
//! columns, the records from the position, and the position after the last record. So a run that
//! stops resumes at the position of its checkpoint, and reads each record once. A read decodes
//! only the row groups of its page.
//!
//! Each value is the text of its column's value: a number as its decimal, a decimal with its
//! scale, a date, a time, and a timestamp as ISO 8601, bytes as base64, a list, a map, or a struct
//! as its JSON text, and a null as an empty value.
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

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use chrono::{DateTime, NaiveTime};
use num_bigint::{BigInt, Sign};
use parquet::basic::LogicalType;
use parquet::data_type::Decimal;
use parquet::file::reader::{ChunkReader, FileReader, Length, SerializedFileReader};
use parquet::record::{Field, Row};
use parquet::schema::types::Type;
use serde_json::{Map, Number, Value};

/// A row of a file: its row group, and the row in the group, each counted from 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Position {
    /// The row group.
    pub group: usize,
    /// The row in the row group.
    pub row: usize,
}

/// The records of one read, from [`read`] or [`read_bytes`].
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    /// The names of the file's columns, in order.
    pub headers: Vec<String>,
    /// The rows from the position of the read, in order, at most as many as the read asked for.
    /// A record has a value for each column.
    pub records: Vec<Vec<String>>,
    /// The position after the last record of the page. The next read starts there. A position
    /// after the last row of a row group is the first row of the next row group that has rows.
    pub next: Position,
    /// The file ends after the page: a read from `next` has no records.
    pub end: bool,
    /// The length of the file, in bytes.
    pub length: u64,
}

/// Why a read stopped.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// The file isn't a Parquet file, or it can't be read.
    Unreadable {
        /// What the reader said.
        message: String,
    },
    /// The position is past the end of its row group, or the file has no such row group.
    PastTheEnd {
        /// The position of the read.
        position: Position,
        /// The number of row groups of the file.
        groups: usize,
    },
}

/// Reads at most `limit` records of the Parquet file `file`, from the position `from`.
///
/// # Errors
///
/// [`Error::Unreadable`] when the file isn't a Parquet file or can't be read, and
/// [`Error::PastTheEnd`] when the file has no row at `from`.
pub fn read(file: File, from: Position, limit: usize) -> Result<Page, Error> {
    let length = file.metadata().map_err(unreadable)?.len();
    page(file, length, from, limit)
}

/// Reads at most `limit` records of the Parquet file `file`, from the position `from`, by seeks
/// and reads. A read reads the footer and the column chunks of its row groups, and no other bytes.
///
/// ```
/// use std::io::Cursor;
///
/// use redhaven_conveyance_parquet::{Position, read_seekable};
///
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, Int64Array, RecordBatch};
/// # let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
/// # let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
/// # let mut bytes = Vec::new();
/// # let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
/// # writer.write(&batch).unwrap();
/// # writer.close().unwrap();
/// let page = read_seekable(Cursor::new(bytes), Position::default(), 2).unwrap();
/// assert_eq!(page.records, [["1"], ["2"]]);
/// ```
///
/// # Errors
///
/// As [`read`].
pub fn read_seekable<R: Read + Seek + Send + 'static>(
    mut file: R,
    from: Position,
    limit: usize,
) -> Result<Page, Error> {
    let length = file.seek(SeekFrom::End(0)).map_err(unreadable)?;
    let file = Seekable {
        file: Arc::new(Mutex::new(file)),
        length,
    };
    page(file, length, from, limit)
}

/// Reads at most `limit` records of a Parquet file in memory, from the position `from`.
///
/// ```
/// use std::sync::Arc;
///
/// use redhaven_conveyance_parquet::{Position, read_bytes};
///
/// # use arrow_array::{ArrayRef, Int64Array, RecordBatch};
/// # let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
/// # let batch = RecordBatch::try_from_iter([("id", ids)]).unwrap();
/// # let properties = parquet::file::properties::WriterProperties::builder()
/// #     .set_max_row_group_row_count(Some(2))
/// #     .build();
/// # let mut bytes = Vec::new();
/// # let mut writer =
/// #     parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
/// # writer.write(&batch).unwrap();
/// # writer.close().unwrap();
/// let bytes: Arc<[u8]> = bytes.into();
///
/// let first = read_bytes(Arc::clone(&bytes), Position::default(), 2).unwrap();
/// assert_eq!(first.records, [["1"], ["2"]]);
/// assert_eq!(first.next, Position { group: 1, row: 0 });
///
/// let rest = read_bytes(bytes, first.next, 2).unwrap();
/// assert_eq!(rest.records, [["3"]]);
/// assert!(rest.end);
/// ```
///
/// # Errors
///
/// As [`read`].
pub fn read_bytes(bytes: Arc<[u8]>, from: Position, limit: usize) -> Result<Page, Error> {
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    page(Bytes::from_owner(bytes), length, from, limit)
}

struct Seekable<R> {
    file: Arc<Mutex<R>>,
    length: u64,
}

impl<R> Length for Seekable<R> {
    fn len(&self) -> u64 {
        self.length
    }
}

impl<R: Read + Seek + Send> ChunkReader for Seekable<R> {
    type T = Window<R>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Window<R>> {
        Ok(Window {
            file: Arc::clone(&self.file),
            at: start,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut bytes = vec![0; length];
        self.get_read(start)?.read_exact(&mut bytes)?;
        Ok(bytes.into())
    }
}

struct Window<R> {
    file: Arc<Mutex<R>>,
    at: u64,
}

impl<R: Read + Seek> Read for Window<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut file = self
            .file
            .lock()
            .map_err(|_| io::Error::other("an earlier read of the file panicked"))?;
        if file.stream_position()? != self.at {
            file.seek(SeekFrom::Start(self.at))?;
        }
        let read = file.read(buf)?;
        self.at += read as u64;
        Ok(read)
    }
}

fn page<R: ChunkReader + 'static>(
    file: R,
    length: u64,
    from: Position,
    limit: usize,
) -> Result<Page, Error> {
    let reader = SerializedFileReader::new(file).map_err(unreadable)?;
    let metadata = reader.metadata();
    let columns = metadata
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let headers = columns
        .iter()
        .map(|column| column.name().to_owned())
        .collect();
    let units: Vec<_> = columns.iter().map(|column| Nanos::of(column)).collect();
    let groups = metadata.num_row_groups();
    let rows = |group: usize| {
        metadata
            .row_groups()
            .get(group)
            .map_or(0, |group| usize::try_from(group.num_rows()).unwrap_or(0))
    };
    if from.group > groups || from.row > rows(from.group) {
        return Err(Error::PastTheEnd {
            position: from,
            groups,
        });
    }

    let mut records = Vec::new();
    let mut at = from;
    for group in from.group..groups {
        let wanted = limit.saturating_sub(records.len());
        if wanted == 0 {
            break;
        }
        let rows_of_the_group = reader.get_row_group(group).map_err(unreadable)?;
        for row in rows_of_the_group
            .get_row_iter(None)
            .map_err(unreadable)?
            .skip(at.row)
            .take(wanted)
        {
            records.push(values(&row.map_err(unreadable)?, &units));
            at.row = at.row.saturating_add(1);
        }
        if at.row < rows(group) {
            break;
        }
        at = Position {
            group: group.saturating_add(1),
            row: 0,
        };
    }

    Ok(Page {
        headers,
        records,
        next: at,
        end: at.group >= groups,
        length,
    })
}

#[derive(Clone, Copy)]
enum Nanos {
    No,
    Timestamp,
    Time,
}

impl Nanos {
    fn of(column: &Type) -> Self {
        match column.get_basic_info().logical_type_ref() {
            Some(LogicalType::Timestamp(_)) => Self::Timestamp,
            Some(LogicalType::Time(_)) => Self::Time,
            _ => Self::No,
        }
    }
}

fn values(row: &Row, units: &[Nanos]) -> Vec<String> {
    row.get_column_iter()
        .zip(units.iter().chain(std::iter::repeat(&Nanos::No)))
        .map(|((_, field), unit)| match (unit, field) {
            (Nanos::Timestamp, Field::Long(nanos)) => {
                timestamp(Some(DateTime::from_timestamp_nanos(*nanos)), *nanos)
            }
            (Nanos::Time, Field::Long(nanos)) => time(*nanos, 1_000_000_000),
            _ => text(field),
        })
        .collect()
}

fn text(field: &Field) -> String {
    match field {
        Field::Null => String::new(),
        Field::Bool(flag) => flag.to_string(),
        Field::Byte(number) => number.to_string(),
        Field::Short(number) => number.to_string(),
        Field::Int(number) => number.to_string(),
        Field::Long(number) => number.to_string(),
        Field::UByte(number) => number.to_string(),
        Field::UShort(number) => number.to_string(),
        Field::UInt(number) => number.to_string(),
        Field::ULong(number) => number.to_string(),
        Field::Float16(number) => number.to_string(),
        Field::Float(number) => number.to_string(),
        Field::Double(number) => number.to_string(),
        Field::Decimal(number) => decimal(number),
        Field::Str(text) => text.clone(),
        Field::Bytes(bytes) => BASE64_STANDARD.encode(bytes.data()),
        Field::Date(days) => DateTime::from_timestamp(i64::from(*days).saturating_mul(86_400), 0)
            .map_or_else(|| days.to_string(), |day| day.date_naive().to_string()),
        Field::TimeMillis(millis) => time(i64::from(*millis), 1_000),
        Field::TimeMicros(micros) => time(*micros, 1_000_000),
        Field::TimestampMillis(millis) => {
            timestamp(DateTime::from_timestamp_millis(*millis), *millis)
        }
        Field::TimestampMicros(micros) => {
            timestamp(DateTime::from_timestamp_micros(*micros), *micros)
        }
        Field::Group(_) | Field::ListInternal(_) | Field::MapInternal(_) => json(field).to_string(),
    }
}

fn decimal(number: &Decimal) -> String {
    let unscaled = BigInt::from_signed_bytes_be(number.data());
    let mut digits = unscaled.magnitude().to_string();
    match usize::try_from(number.scale()) {
        Ok(0) => {}
        Ok(scale) => {
            if digits.len() <= scale {
                digits.insert_str(0, &"0".repeat(scale.saturating_add(1) - digits.len()));
            }
            digits.insert(digits.len() - scale, '.');
        }
        Err(_) => digits.push_str(&"0".repeat(number.scale().unsigned_abs() as usize)),
    }
    if unscaled.sign() == Sign::Minus {
        digits.insert(0, '-');
    }
    digits
}

fn time(count: i64, per_second: i64) -> String {
    let seconds = u32::try_from(count.div_euclid(per_second)).ok();
    let nanos = u32::try_from(count.rem_euclid(per_second) * (1_000_000_000 / per_second)).ok();
    seconds
        .zip(nanos)
        .and_then(|(seconds, nanos)| NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos))
        .map_or_else(|| count.to_string(), |time| time.to_string())
}

fn timestamp(time: Option<DateTime<chrono::Utc>>, count: i64) -> String {
    time.map_or_else(
        || count.to_string(),
        |time| time.naive_utc().to_string().replacen(' ', "T", 1),
    )
}

fn json(field: &Field) -> Value {
    match field {
        Field::Null => Value::Null,
        Field::Bool(flag) => Value::Bool(*flag),
        Field::Byte(_)
        | Field::Short(_)
        | Field::Int(_)
        | Field::Long(_)
        | Field::UByte(_)
        | Field::UShort(_)
        | Field::UInt(_)
        | Field::ULong(_)
        | Field::Float16(_)
        | Field::Float(_)
        | Field::Double(_) => {
            let text = text(field);
            match text.parse::<i64>() {
                Ok(number) => Value::from(number),
                Err(_) => match text.parse::<u64>() {
                    Ok(number) => Value::from(number),
                    Err(_) => text
                        .parse::<f64>()
                        .ok()
                        .and_then(Number::from_f64)
                        .map_or(Value::String(text), Value::Number),
                },
            }
        }
        Field::Group(row) => Value::Object(
            row.get_column_iter()
                .map(|(name, field)| (name.clone(), json(field)))
                .collect::<Map<_, _>>(),
        ),
        Field::ListInternal(list) => Value::Array(list.elements().iter().map(json).collect()),
        Field::MapInternal(map) => Value::Object(
            map.entries()
                .iter()
                .map(|(key, value)| (text(key), json(value)))
                .collect(),
        ),
        Field::Decimal(_)
        | Field::Str(_)
        | Field::Bytes(_)
        | Field::Date(_)
        | Field::TimeMillis(_)
        | Field::TimeMicros(_)
        | Field::TimestampMillis(_)
        | Field::TimestampMicros(_) => Value::String(text(field)),
    }
}

fn unreadable(error: impl std::fmt::Display) -> Error {
    Error::Unreadable {
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{Int64Builder, ListBuilder, MapBuilder, StringBuilder};
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int8Array, Int64Array, RecordBatch, StringArray, StructArray,
        Time32MillisecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        UInt64Array,
    };
    use arrow_schema::{DataType, Field as Column};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    use super::*;

    fn file(columns: Vec<(&str, ArrayRef)>, group: usize) -> Arc<[u8]> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group))
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes.into()
    }

    fn customers(group: usize) -> Arc<[u8]> {
        file(
            vec![
                ("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))),
                (
                    "name",
                    Arc::new(StringArray::from(vec![
                        "Ada", "Grace", "Edsger", "Barbara", "Ken",
                    ])),
                ),
            ],
            group,
        )
    }

    fn at(group: usize, row: usize) -> Position {
        Position { group, row }
    }

    fn page(bytes: &Arc<[u8]>, from: Position, limit: usize) -> Page {
        read_bytes(Arc::clone(bytes), from, limit).unwrap()
    }

    fn pages(bytes: &Arc<[u8]>, limit: usize) -> Vec<(Vec<Vec<String>>, Position)> {
        let mut pages = Vec::new();
        let mut from = Position::default();
        while pages.len() < 10 {
            let page = page(bytes, from, limit);
            pages.push((page.records, page.next));
            if page.end {
                return pages;
            }
            from = page.next;
        }
        panic!("the file has no end after 10 pages: {pages:?}");
    }

    fn names(records: &[Vec<String>]) -> Vec<&str> {
        records.iter().map(|record| record[1].as_str()).collect()
    }

    #[test]
    fn each_record_is_read_once_whatever_the_size_of_a_page_or_a_row_group() {
        for group in 1..=6 {
            let bytes = customers(group);
            for limit in 1..=6 {
                let pages = pages(&bytes, limit);
                let records: Vec<_> = pages.into_iter().flat_map(|(records, _)| records).collect();
                assert_eq!(
                    names(&records),
                    ["Ada", "Grace", "Edsger", "Barbara", "Ken"],
                    "a page of {limit}, a row group of {group}"
                );
            }
        }
    }

    #[test]
    fn a_page_names_the_row_after_it_and_crosses_row_groups() {
        let bytes = customers(2);

        let pages = pages(&bytes, 3);

        assert_eq!(pages.len(), 2);
        assert_eq!(names(&pages[0].0), ["Ada", "Grace", "Edsger"]);
        assert_eq!(pages[0].1, at(1, 1));
        assert_eq!(names(&pages[1].0), ["Barbara", "Ken"]);
        assert_eq!(pages[1].1, at(3, 0));
    }

    #[test]
    fn a_page_that_ends_a_row_group_names_the_next_one() {
        let bytes = customers(2);

        let first = page(&bytes, at(0, 0), 2);
        let second = page(&bytes, first.next, 2);

        assert_eq!(first.next, at(1, 0));
        assert!(!first.end);
        assert_eq!(names(&second.records), ["Edsger", "Barbara"]);
        assert_eq!(second.next, at(2, 0));
        assert!(!second.end);
    }

    #[test]
    fn a_page_that_ends_on_the_last_record_ends_the_file() {
        let bytes = customers(2);

        let page = page(&bytes, at(1, 1), 3);

        assert_eq!(names(&page.records), ["Barbara", "Ken"]);
        assert!(page.end);
        assert_eq!(page.next, at(3, 0));
        assert_eq!(page.headers, ["id", "name"]);
        assert_eq!(page.length, u64::try_from(bytes.len()).unwrap());
    }

    #[test]
    fn a_read_at_the_end_of_the_file_has_no_records_and_ends() {
        let bytes = customers(2);

        for from in [at(3, 0), at(2, 1)] {
            let page = page(&bytes, from, 2);

            assert_eq!(page.records, Vec::<Vec<String>>::new());
            assert_eq!(page.next, at(3, 0));
            assert!(page.end);
            assert_eq!(page.headers, ["id", "name"]);
        }
    }

    #[test]
    fn a_read_of_no_records_stays_at_its_position() {
        let bytes = customers(2);

        let page = page(&bytes, at(1, 1), 0);

        assert_eq!(page.records, Vec::<Vec<String>>::new());
        assert_eq!(page.next, at(1, 1));
        assert!(!page.end);
    }

    #[test]
    fn a_position_past_the_end_of_its_row_group_or_the_file_is_an_error() {
        let bytes = customers(2);

        for from in [at(0, 3), at(2, 2), at(3, 1), at(4, 0)] {
            let error = read_bytes(Arc::clone(&bytes), from, 1).unwrap_err();

            assert_eq!(
                error,
                Error::PastTheEnd {
                    position: from,
                    groups: 3
                },
                "{from:?}"
            );
        }
    }

    #[test]
    fn a_file_reads_as_its_bytes_do() {
        let bytes = customers(2);
        let path = std::env::temp_dir().join(format!(
            "redhaven-conveyance-parquet-{}.parquet",
            std::process::id()
        ));
        std::fs::write(&path, &bytes).unwrap();

        let page = read(File::open(&path).unwrap(), at(1, 0), 2).unwrap();

        assert_eq!(names(&page.records), ["Edsger", "Barbara"]);
        assert_eq!(page.length, u64::try_from(bytes.len()).unwrap());
    }

    #[test]
    fn a_seekable_file_reads_as_its_bytes_do() {
        let bytes = customers(2);
        for (from, limit) in [(at(0, 0), 5), (at(0, 1), 2), (at(1, 1), 1), (at(2, 0), 3)] {
            let seekable =
                read_seekable(std::io::Cursor::new(bytes.to_vec()), from, limit).unwrap();

            assert_eq!(seekable, page(&bytes, from, limit), "from {from:?}");
        }
    }

    struct Counted {
        file: std::io::Cursor<Vec<u8>>,
        read: Arc<Mutex<Vec<u64>>>,
    }

    impl Read for Counted {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let at = self.file.position();
            let read = self.file.read(buf)?;
            self.read.lock().unwrap().extend(at..at + read as u64);
            Ok(read)
        }
    }

    impl Seek for Counted {
        fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
            self.file.seek(position)
        }
    }

    #[test]
    fn a_seekable_file_reads_no_byte_of_the_row_groups_before_its_position() {
        let bytes = customers(2);
        let first = SerializedFileReader::new(Bytes::from_owner(Arc::clone(&bytes)))
            .unwrap()
            .metadata()
            .row_group(0)
            .columns()
            .iter()
            .map(parquet::file::metadata::ColumnChunkMetaData::byte_range)
            .map(|(start, length)| start..start + length)
            .collect::<Vec<_>>();
        let read = Arc::new(Mutex::new(Vec::new()));
        let counted = Counted {
            file: std::io::Cursor::new(bytes.to_vec()),
            read: Arc::clone(&read),
        };

        let page = read_seekable(counted, at(2, 0), 1).unwrap();

        assert_eq!(names(&page.records), ["Ken"]);
        let read = read.lock().unwrap();
        assert!(!read.is_empty());
        assert!(
            read.iter()
                .all(|byte| first.iter().all(|range| !range.contains(byte))),
            "the read read bytes of the first row group: {first:?}"
        );
    }

    #[test]
    fn a_text_that_is_no_parquet_file_is_unreadable() {
        let error = read_bytes(Arc::from(&b"id,name\n1,Ada\n"[..]), at(0, 0), 1).unwrap_err();

        assert!(matches!(error, Error::Unreadable { .. }), "{error:?}");
    }

    #[test]
    fn each_value_is_the_text_of_its_column() {
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("byte", Arc::new(Int8Array::from(vec![Some(-8), None]))),
            ("long", Arc::new(Int64Array::from(vec![Some(12), None]))),
            (
                "ulong",
                Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])),
            ),
            (
                "float",
                Arc::new(Float32Array::from(vec![Some(12.5), None])),
            ),
            (
                "double",
                Arc::new(Float64Array::from(vec![Some(0.1), None])),
            ),
            (
                "decimal",
                Arc::new(
                    Decimal128Array::from(vec![Some(-1250), None])
                        .with_precision_and_scale(10, 3)
                        .unwrap(),
                ),
            ),
            ("flag", Arc::new(BooleanArray::from(vec![Some(true), None]))),
            ("text", Arc::new(StringArray::from(vec![Some("Ada"), None]))),
            (
                "bytes",
                Arc::new(BinaryArray::from(vec![Some(&b"\x00\xff"[..]), None])),
            ),
        ];
        let bytes = file(columns, 10);

        let page = page(&bytes, at(0, 0), 10);

        assert_eq!(
            page.records,
            [
                vec![
                    "-8",
                    "12",
                    "18446744073709551615",
                    "12.5",
                    "0.1",
                    "-1.250",
                    "true",
                    "Ada",
                    "AP8=",
                ],
                vec![""; 9],
            ]
        );
    }

    #[test]
    fn a_date_a_time_and_a_timestamp_are_iso_8601() {
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "date",
                Arc::new(Date32Array::from(vec![Some(19_782), None])),
            ),
            (
                "time",
                Arc::new(Time32MillisecondArray::from(vec![Some(47_109_123), None])),
            ),
            (
                "time_micros",
                Arc::new(Time64MicrosecondArray::from(vec![
                    Some(47_109_000_000),
                    None,
                ])),
            ),
            (
                "at",
                Arc::new(
                    TimestampMillisecondArray::from(vec![Some(1_709_211_909_123), None])
                        .with_timezone("UTC"),
                ),
            ),
            (
                "at_micros",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_709_211_909_000_000),
                    None,
                ])),
            ),
            (
                "at_nanos",
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(1_709_211_909_123_456_789),
                    None,
                ])),
            ),
            (
                "time_nanos",
                Arc::new(Time64NanosecondArray::from(vec![
                    Some(47_109_000_000_001),
                    None,
                ])),
            ),
            (
                "count",
                Arc::new(Int64Array::from(vec![Some(47_109_000_000_001), None])),
            ),
        ];
        let bytes = file(columns, 10);

        let page = page(&bytes, at(0, 0), 10);

        assert_eq!(
            page.records,
            [
                vec![
                    "2024-02-29",
                    "13:05:09.123",
                    "13:05:09",
                    "2024-02-29T13:05:09.123",
                    "2024-02-29T13:05:09",
                    "2024-02-29T13:05:09.123456789",
                    "13:05:09.000000001",
                    "47109000000001",
                ],
                vec![""; 8],
            ]
        );
    }

    #[test]
    fn a_list_a_map_and_a_struct_are_their_json_text() {
        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.values().append_value("vip");
        tags.values().append_null();
        tags.append(true);
        tags.append_null();
        let mut limits = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        limits.keys().append_value("seats");
        limits.values().append_value(12);
        limits.append(true).unwrap();
        limits.append(true).unwrap();
        let address = StructArray::from(vec![
            (
                Arc::new(Column::new("city", DataType::Utf8, true)),
                Arc::new(StringArray::from(vec![Some("London"), None])) as ArrayRef,
            ),
            (
                Arc::new(Column::new("floor", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![Some(3), None])) as ArrayRef,
            ),
        ]);
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("tags", Arc::new(tags.finish())),
            ("limits", Arc::new(limits.finish())),
            ("address", Arc::new(address)),
        ];
        let bytes = file(columns, 10);

        let page = page(&bytes, at(0, 0), 10);

        assert_eq!(page.headers, ["tags", "limits", "address"]);
        assert_eq!(
            page.records,
            [
                [
                    r#"["vip",null]"#,
                    r#"{"seats":12}"#,
                    r#"{"city":"London","floor":3}"#
                ],
                ["", "{}", r#"{"city":null,"floor":null}"#],
            ]
        );
    }

    #[test]
    fn a_decimal_keeps_its_scale() {
        let decimal =
            |value: i32, scale: i32| text(&Field::Decimal(Decimal::from_i32(value, 9, scale)));

        assert_eq!(decimal(5, 3), "0.005");
        assert_eq!(decimal(-5, 3), "-0.005");
        assert_eq!(decimal(1000, 3), "1.000");
        assert_eq!(decimal(12345, 2), "123.45");
        assert_eq!(decimal(12, 0), "12");
        assert_eq!(decimal(12, -2), "1200");
        assert_eq!(decimal(0, 2), "0.00");
    }

    #[test]
    fn a_value_out_of_the_range_of_its_type_is_its_number() {
        assert_eq!(text(&Field::Date(i32::MAX)), i32::MAX.to_string());
        assert_eq!(text(&Field::TimeMillis(-1)), "-1");
        assert_eq!(text(&Field::TimeMillis(86_400_000)), "86400000");
        assert_eq!(text(&Field::TimeMicros(86_399_999_999)), "23:59:59.999999");
        assert_eq!(
            text(&Field::TimestampMillis(i64::MAX)),
            i64::MAX.to_string()
        );
        assert_eq!(
            text(&Field::TimestampMicros(i64::MAX)),
            i64::MAX.to_string()
        );
        assert_eq!(
            text(&Field::TimestampMicros(-1)),
            "1969-12-31T23:59:59.999999"
        );
    }

    #[test]
    fn a_number_of_json_keeps_its_value() {
        assert_eq!(json(&Field::Double(0.1)), Value::from(0.1));
        assert_eq!(json(&Field::Float(12.1)), Value::from(12.1));
        assert_eq!(json(&Field::ULong(u64::MAX)), Value::from(u64::MAX));
        assert_eq!(json(&Field::Long(-3)), Value::from(-3));
        assert_eq!(json(&Field::Double(f64::NAN)), Value::from("NaN"));
        assert_eq!(json(&Field::Double(f64::INFINITY)), Value::from("inf"));
        assert_eq!(json(&Field::Bool(false)), Value::from(false));
        assert_eq!(json(&Field::Null), Value::Null);
    }
}
