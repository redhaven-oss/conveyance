use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use chrono::{DateTime, NaiveTime};
use num_bigint::{BigInt, Sign};
use parquet::basic::{ConvertedType, LogicalType};
use parquet::bloom_filter::Sbbf;
use parquet::column::page::PageReader;
use parquet::column::reader::ColumnReader;
use parquet::data_type::Decimal;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::{
    ChunkReader, FileReader, Length, RowGroupReader, SerializedFileReader,
};
use parquet::record::reader::{ReaderIter, RowIter, TreeBuilder};
use parquet::record::{Field, Row};
use parquet::schema::types::{Type, TypePtr};
use serde_json::{Number, Value};
use tokio::sync::mpsc::UnboundedReceiver as Receiver;
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Position {
    pub(crate) group: usize,
    pub(crate) row: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Page {
    pub(crate) headers: Vec<String>,
    pub(crate) records: Vec<Vec<String>>,
    pub(crate) next: Position,
    pub(crate) end: bool,
    pub(crate) length: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Unreadable { message: String },
    PastTheEnd { position: Position, groups: usize },
}

pub(crate) type Request = (usize, oneshot::Sender<Result<Page, Error>>);

pub(crate) async fn serve_file(
    file: Result<File, Error>,
    from: Position,
    requests: Receiver<Request>,
) {
    serve(file.and_then(sized), from, requests).await;
}

pub(crate) async fn serve_seekable<R: Read + Seek + Send + 'static>(
    file: R,
    from: Position,
    requests: Receiver<Request>,
) {
    serve(seekable(file), from, requests).await;
}

pub(crate) async fn serve_bytes(bytes: Arc<[u8]>, from: Position, requests: Receiver<Request>) {
    serve(Ok(in_memory(bytes)), from, requests).await;
}

fn sized(file: File) -> Result<(File, u64), Error> {
    let length = file.metadata().map_err(unreadable)?.len();
    Ok((file, length))
}

fn seekable<R: Read + Seek + Send + 'static>(mut file: R) -> Result<(Seekable<R>, u64), Error> {
    let length = file.seek(SeekFrom::End(0)).map_err(unreadable)?;
    let file = Seekable {
        file: Arc::new(Mutex::new(file)),
        length,
    };
    Ok((file, length))
}

fn in_memory(bytes: Arc<[u8]>) -> (Bytes, u64) {
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    (Bytes::from_owner(bytes), length)
}

async fn serve<R: ChunkReader + 'static>(
    file: Result<(R, u64), Error>,
    from: Position,
    mut requests: Receiver<Request>,
) {
    let opened = file.and_then(|(file, length)| {
        let reader = SerializedFileReader::new(file).map_err(unreadable)?;
        Ok((reader, length))
    });
    let (reader, length) = match opened {
        Ok(opened) => opened,
        Err(error) => return refuse(requests, error).await,
    };
    let groups = match row_groups(&reader) {
        Ok(groups) => groups,
        Err(error) => return refuse(requests, error).await,
    };
    let mut pages = match Pages::start(&reader, &groups, from, length) {
        Ok(pages) => pages,
        Err(error) => return refuse(requests, error).await,
    };
    while let Some((limit, reply)) = requests.recv().await {
        if reply.send(pages.page(limit)).is_err() {
            return;
        }
    }
}

async fn refuse(mut requests: Receiver<Request>, error: Error) {
    if let Some((_, reply)) = requests.recv().await {
        reply.send(Err(error)).ok();
    }
}

fn row_groups<R: ChunkReader + 'static>(
    reader: &SerializedFileReader<R>,
) -> Result<Vec<Box<dyn RowGroupReader + '_>>, Error> {
    (0..reader.num_row_groups())
        .map(|group| reader.get_row_group(group).map_err(unreadable))
        .collect()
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
        let position = file.stream_position()?;
        if position != self.at {
            let ahead = self.at.cast_signed().wrapping_sub(position.cast_signed());
            file.seek_relative(ahead)?;
        }
        let read = file.read(buf)?;
        self.at += read as u64;
        Ok(read)
    }
}

struct Remaining<'a> {
    group: &'a dyn RowGroupReader,
    from: usize,
}

impl RowGroupReader for Remaining<'_> {
    fn metadata(&self) -> &RowGroupMetaData {
        self.group.metadata()
    }

    fn num_columns(&self) -> usize {
        self.group.num_columns()
    }

    fn get_column_page_reader(
        &self,
        column: usize,
    ) -> parquet::errors::Result<Box<dyn PageReader>> {
        self.group.get_column_page_reader(column)
    }

    fn get_column_reader(&self, column: usize) -> parquet::errors::Result<ColumnReader> {
        let mut reader = self.group.get_column_reader(column)?;
        match &mut reader {
            ColumnReader::BoolColumnReader(values) => values.skip_records(self.from),
            ColumnReader::Int32ColumnReader(values) => values.skip_records(self.from),
            ColumnReader::Int64ColumnReader(values) => values.skip_records(self.from),
            ColumnReader::Int96ColumnReader(values) => values.skip_records(self.from),
            ColumnReader::FloatColumnReader(values) => values.skip_records(self.from),
            ColumnReader::DoubleColumnReader(values) => values.skip_records(self.from),
            ColumnReader::ByteArrayColumnReader(values) => values.skip_records(self.from),
            ColumnReader::FixedLenByteArrayColumnReader(values) => values.skip_records(self.from),
        }?;
        Ok(reader)
    }

    fn get_column_bloom_filter(&self, _column: usize) -> Option<&Sbbf> {
        None
    }

    fn get_row_iter(&self, projection: Option<Type>) -> parquet::errors::Result<RowIter<'_>> {
        RowIter::from_row_group(projection, self)
    }
}

struct Pages<'a> {
    groups: &'a [Box<dyn RowGroupReader + 'a>],
    rows_of: Vec<usize>,
    headers: Vec<String>,
    columns: Vec<TypePtr>,
    at: Position,
    rows: Option<ReaderIter>,
    length: u64,
}

impl<'a> Pages<'a> {
    fn start<R: ChunkReader + 'static>(
        reader: &SerializedFileReader<R>,
        groups: &'a [Box<dyn RowGroupReader + 'a>],
        from: Position,
        length: u64,
    ) -> Result<Self, Error> {
        let metadata = reader.metadata();
        let columns = metadata
            .file_metadata()
            .schema_descr()
            .root_schema()
            .get_fields();
        let rows_of: Vec<usize> = metadata
            .row_groups()
            .iter()
            .map(|group| usize::try_from(group.num_rows()).unwrap_or(0))
            .collect();
        let rows_of_the_first = rows_of.get(from.group).copied().unwrap_or(0);
        if from.group > rows_of.len() || from.row > rows_of_the_first {
            return Err(Error::PastTheEnd {
                position: from,
                groups: rows_of.len(),
            });
        }

        Ok(Self {
            groups,
            rows_of,
            headers: columns
                .iter()
                .map(|column| column.name().to_owned())
                .collect(),
            columns: columns.to_vec(),
            at: from,
            rows: None,
            length,
        })
    }

    fn page(&mut self, limit: usize) -> Result<Page, Error> {
        let mut records = Vec::new();
        while let Some(group) = self.groups.get(self.at.group) {
            let wanted = limit.saturating_sub(records.len());
            if wanted == 0 {
                break;
            }
            if self.rows.is_none() {
                let remaining = Remaining {
                    group: group.as_ref(),
                    from: self.at.row,
                };
                let rows = TreeBuilder::new()
                    .as_iter(group.metadata().schema_descr_ptr(), &remaining)
                    .map_err(unreadable)?;
                self.rows = Some(rows);
            }
            let rows_of_the_group = self.rows_of.get(self.at.group).copied().unwrap_or(0);
            let wanted = wanted.min(rows_of_the_group.saturating_sub(self.at.row));
            let Some(rows) = self.rows.as_mut() else {
                break;
            };
            for row in rows.take(wanted) {
                records.push(values(&row.map_err(unreadable)?, &self.columns));
                self.at.row = self.at.row.saturating_add(1);
            }
            if self.at.row < rows_of_the_group {
                break;
            }
            self.at = Position {
                group: self.at.group.saturating_add(1),
                row: 0,
            };
            self.rows = None;
        }

        Ok(Page {
            headers: self.headers.clone(),
            records,
            next: self.at,
            end: self.at.group >= self.groups.len(),
            length: self.length,
        })
    }
}

#[cfg(test)]
fn once<R: ChunkReader + 'static>(
    file: Result<(R, u64), Error>,
    from: Position,
    limit: usize,
) -> Result<Page, Error> {
    let (file, length) = file?;
    let reader = SerializedFileReader::new(file).map_err(unreadable)?;
    let groups = row_groups(&reader)?;
    Pages::start(&reader, &groups, from, length)?.page(limit)
}

#[cfg(test)]
fn read(file: File, from: Position, limit: usize) -> Result<Page, Error> {
    once(sized(file), from, limit)
}

#[cfg(test)]
fn read_seekable<R: Read + Seek + Send + 'static>(
    file: R,
    from: Position,
    limit: usize,
) -> Result<Page, Error> {
    once(seekable(file), from, limit)
}

#[cfg(test)]
fn read_bytes(bytes: Arc<[u8]>, from: Position, limit: usize) -> Result<Page, Error> {
    once(Ok(in_memory(bytes)), from, limit)
}

fn values(row: &Row, columns: &[TypePtr]) -> Vec<String> {
    row.get_column_iter()
        .zip(columns)
        .map(|((_, field), column)| text(field, column))
        .collect()
}

fn descend(mut column: &Type, reached: impl Fn(&Type) -> bool) -> &Type {
    while !reached(column)
        && let Some(inner) = children(column).first()
    {
        column = inner;
    }
    column
}

fn children(column: &Type) -> &[TypePtr] {
    if column.is_group() {
        column.get_fields()
    } else {
        &[]
    }
}

fn text(field: &Field, column: &Type) -> String {
    match field {
        Field::Null => String::new(),
        Field::Bool(flag) => flag.to_string(),
        Field::Byte(number) => number.to_string(),
        Field::Short(number) => number.to_string(),
        Field::Int(number) => number.to_string(),
        Field::Long(number) => {
            let column = descend(column, Type::is_primitive);
            match column.get_basic_info().logical_type_ref() {
                Some(LogicalType::Timestamp(_)) => {
                    let time = DateTime::from_timestamp_nanos(*number);
                    timestamp(Some(time), *number, column)
                }
                Some(LogicalType::Time(_)) => time(*number, 1_000_000_000),
                _ => number.to_string(),
            }
        }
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
        Field::TimestampMillis(millis) => timestamp(
            DateTime::from_timestamp_millis(*millis),
            *millis,
            descend(column, Type::is_primitive),
        ),
        Field::TimestampMicros(micros) => timestamp(
            DateTime::from_timestamp_micros(*micros),
            *micros,
            descend(column, Type::is_primitive),
        ),
        Field::Group(_) | Field::ListInternal(_) | Field::MapInternal(_) => {
            json(field, column).to_string()
        }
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

fn timestamp(time: Option<DateTime<chrono::Utc>>, count: i64, column: &Type) -> String {
    let zone = if is_an_instant(column) { "Z" } else { "" };
    time.map_or_else(
        || count.to_string(),
        |time| time.naive_utc().to_string().replacen(' ', "T", 1) + zone,
    )
}

fn is_an_instant(column: &Type) -> bool {
    let info = column.get_basic_info();
    match info.logical_type_ref() {
        Some(LogicalType::Timestamp(kind)) => kind.is_adjusted_to_u_t_c,
        _ => matches!(
            info.converted_type(),
            ConvertedType::TIMESTAMP_MILLIS | ConvertedType::TIMESTAMP_MICROS
        ),
    }
}

fn json(field: &Field, column: &Type) -> Value {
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
            let text = text(field, column);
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
        Field::Group(row) => {
            let names = || row.get_column_iter().map(|(name, _)| name.as_str());
            let group = descend(column, |column| {
                children(column)
                    .iter()
                    .map(|child| child.name())
                    .eq(names())
            });
            Value::Object(
                row.get_column_iter()
                    .zip(children(group))
                    .map(|((name, field), column)| (name.clone(), json(field, column)))
                    .collect(),
            )
        }
        Field::ListInternal(list) => Value::Array(
            list.elements()
                .iter()
                .map(|element| json(element, column))
                .collect(),
        ),
        Field::MapInternal(map) => {
            let entry = descend(column, |column| children(column).len() == 2);
            let [of_key, of_value] =
                [0, 1].map(|at| children(entry).get(at).map_or(entry, AsRef::as_ref));
            Value::Object(
                map.entries()
                    .iter()
                    .map(|(key, value)| (text(key, of_key), json(value, of_value)))
                    .collect(),
            )
        }
        Field::Decimal(_)
        | Field::Str(_)
        | Field::Bytes(_)
        | Field::Date(_)
        | Field::TimeMillis(_)
        | Field::TimeMicros(_)
        | Field::TimestampMillis(_)
        | Field::TimestampMicros(_) => Value::String(text(field, column)),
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

    use arrow_array::builder::{
        Int64Builder, ListBuilder, MapBuilder, StringBuilder, StructBuilder,
        Time64NanosecondBuilder, TimestampNanosecondBuilder,
    };
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int8Array, Int64Array, RecordBatch, StringArray, StructArray,
        Time32MillisecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        UInt64Array,
    };
    use arrow_schema::{DataType, Field as Column, TimeUnit};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{Compression, Type as Physical};
    use parquet::data_type::{Int64Type, Int96, Int96Type};
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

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
    fn the_pages_of_one_reader_are_the_pages_of_a_read_from_the_position_of_each() {
        for group in 1..=6 {
            let bytes = customers(group);
            for limit in 1..=6 {
                let (file, length) = in_memory(Arc::clone(&bytes));
                let reader = SerializedFileReader::new(file).unwrap();
                let groups = row_groups(&reader).unwrap();
                let mut pages = Pages::start(&reader, &groups, at(0, 0), length).unwrap();
                let mut from = at(0, 0);
                for reads in 0.. {
                    assert!(reads < 10, "the file has no end after 10 pages of {limit}");
                    let next = pages.page(limit).unwrap();
                    assert_eq!(
                        next,
                        page(&bytes, from, limit),
                        "a page of {limit} from {from:?}, a row group of {group}"
                    );
                    if next.end {
                        break;
                    }
                    from = next.next;
                }
            }
        }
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

    fn orders(rows: i64, version: WriterVersion, dictionary: bool) -> Arc<[u8]> {
        let mut tags = ListBuilder::new(StringBuilder::new());
        let mut visits = ListBuilder::new(ListBuilder::new(Int64Builder::new()));
        let mut limits = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for row in 0..rows {
            for tag in 0..row % 4 {
                tags.values()
                    .append_option((tag != 1).then(|| format!("tag-{row}-{tag}")));
                limits.keys().append_value(format!("limit-{tag}"));
                limits.values().append_option((row % 5 != 0).then_some(row));
                for visit in 0..tag {
                    visits.values().values().append_value(row * visit);
                }
                visits.values().append(tag != 2);
            }
            tags.append(row % 7 != 0);
            limits.append(true).unwrap();
            visits.append(true);
        }
        let numbers = || (0..rows).map(|row| (row % 3 != 0).then_some(row));
        let note = StructArray::from(vec![(
            Arc::new(Column::new("number", DataType::Int64, true)),
            Arc::new(Int64Array::from_iter(numbers())) as ArrayRef,
        )]);
        let batch = RecordBatch::try_from_iter::<_, &str>(vec![
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from_iter(
                    numbers().map(|row| row.map(|row| format!("name {row}"))),
                )),
            ),
            (
                "flag",
                Arc::new(BooleanArray::from_iter(
                    numbers().map(|row| row.map(|row| row % 2 == 0)),
                )),
            ),
            (
                "byte",
                Arc::new(Int8Array::from_iter(
                    numbers().map(|row| row.map(|row| i8::try_from(row % 100).unwrap())),
                )),
            ),
            (
                "ratio",
                Arc::new(Float32Array::from_iter(numbers().map(|row| {
                    row.map(|row| f32::from(i16::try_from(row).unwrap()))
                }))),
            ),
            (
                "score",
                Arc::new(Float64Array::from_iter(numbers().map(|row| {
                    row.map(|row| f64::from(i16::try_from(row).unwrap()))
                }))),
            ),
            (
                "amount",
                Arc::new(
                    Decimal128Array::from_iter(numbers().map(|row| row.map(i128::from)))
                        .with_precision_and_scale(30, 2)
                        .unwrap(),
                ),
            ),
            ("tags", Arc::new(tags.finish())),
            ("visits", Arc::new(visits.finish())),
            ("limits", Arc::new(limits.finish())),
            ("note", Arc::new(note)),
        ])
        .unwrap();
        let properties = WriterProperties::builder()
            .set_writer_version(version)
            .set_dictionary_enabled(dictionary)
            .set_compression(Compression::SNAPPY)
            .set_write_batch_size(7)
            .set_data_page_row_count_limit(7)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes.into()
    }

    #[test]
    fn a_read_from_a_row_of_a_row_group_gives_the_records_from_that_row() {
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for dictionary in [false, true] {
                let bytes = orders(60, version, dictionary);
                let all = page(&bytes, at(0, 0), 60).records;
                assert_eq!(all.len(), 60);
                for row in 0..60 {
                    for limit in [1, 9, 60] {
                        let expected: Vec<_> = all.iter().skip(row).take(limit).cloned().collect();

                        let read = page(&bytes, at(0, row), limit);

                        assert_eq!(
                            read.records, expected,
                            "{limit} rows from {row}, {version:?}, a dictionary: {dictionary}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_read_near_the_end_of_a_row_group_asks_for_few_bytes_of_the_pages_before() {
        let bytes = file(
            vec![(
                "name",
                Arc::new(StringArray::from_iter_values(
                    (0..200_000).map(|row| format!("name {row}")),
                )),
            )],
            200_000,
        );
        let read = Arc::new(Mutex::new(Vec::new()));
        let counted = Counted {
            file: std::io::Cursor::new(bytes.to_vec()),
            read: Arc::clone(&read),
        };

        let page = read_seekable(counted, at(0, 199_999), 1).unwrap();

        assert_eq!(page.records, [["name 199999"]]);
        assert!(page.end);
        let read = read.lock().unwrap().len();
        assert!(
            read < bytes.len() / 2,
            "the read read {read} of {} bytes",
            bytes.len()
        );
    }

    #[test]
    fn a_buffered_file_keeps_its_buffer_when_a_read_passes_over_pages() {
        let bytes = orders(600, WriterVersion::PARQUET_2_0, false);
        let read = Arc::new(Mutex::new(Vec::new()));
        let counted = Counted {
            file: std::io::Cursor::new(bytes.to_vec()),
            read: Arc::clone(&read),
        };
        let buffered = std::io::BufReader::with_capacity(4_096, counted);

        let page = read_seekable(buffered, at(0, 590), 1).unwrap();

        assert_eq!(page.records[0][0], "590");
        let read = read.lock().unwrap().len();
        assert!(
            read < bytes.len() * 2,
            "the read read {read} bytes of a file of {}",
            bytes.len()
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
                "at_nanos_in_a_zone",
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(1_709_211_909_123_456_789), None])
                        .with_timezone("+02:00"),
                ),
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
                    "2024-02-29T13:05:09.123Z",
                    "2024-02-29T13:05:09",
                    "2024-02-29T13:05:09.123456789",
                    "2024-02-29T13:05:09.123456789Z",
                    "13:05:09.000000001",
                    "47109000000001",
                ],
                vec![""; 9],
            ]
        );
    }

    fn legacy(
        message: &str,
        write: impl Fn(&mut SerializedFileWriter<&mut Vec<u8>>),
    ) -> Vec<String> {
        let schema = Arc::new(parse_message_type(message).unwrap());
        let mut bytes = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut bytes, schema, Arc::default()).unwrap();
        write(&mut writer);
        writer.close().unwrap();
        page(&bytes.into(), at(0, 0), 1).records.remove(0)
    }

    #[test]
    fn a_timestamp_of_a_legacy_type_is_an_instant_and_one_of_int96_is_a_clock() {
        let values = legacy(
            "message legacy {
                required int64 millis (TIMESTAMP_MILLIS);
                required int64 micros (TIMESTAMP_MICROS);
                required int96 days_and_nanos;
            }",
            |file| {
                let mut group = file.next_row_group().unwrap();
                for value in [1_709_211_909_123, 1_709_211_909_123_456] {
                    let mut column = group.next_column().unwrap().unwrap();
                    let values = column.typed::<Int64Type>();
                    values.write_batch(&[value], None, None).unwrap();
                    column.close().unwrap();
                }
                let mut column = group.next_column().unwrap().unwrap();
                let values = column.typed::<Int96Type>();
                let nanos: u64 = 47_109_123_456_789;
                let [low, high] = [nanos & u64::from(u32::MAX), nanos >> 32]
                    .map(|half| u32::try_from(half).unwrap());
                values
                    .write_batch(&[Int96::from(vec![low, high, 2_460_370])], None, None)
                    .unwrap();
                column.close().unwrap();
                group.close().unwrap();
            },
        );

        assert_eq!(
            values,
            [
                "2024-02-29T13:05:09.123Z",
                "2024-02-29T13:05:09.123456Z",
                "2024-02-29T13:05:09.123",
            ]
        );
    }

    #[test]
    fn a_time_in_a_list_of_a_legacy_shape_is_its_text() {
        let values = legacy(
            "message legacy {
                repeated int64 bare (TIMESTAMP(NANOS,true));
                optional group visits (LIST) {
                    repeated group array {
                        required int64 at (TIMESTAMP(NANOS,false));
                        required int64 lasts (TIME(NANOS,true));
                    }
                }
            }",
            |file| {
                let mut group = file.next_row_group().unwrap();
                for (value, level) in [
                    (1_709_211_909_123_456_789, 1),
                    (1_709_211_909_123_456_789, 2),
                    (47_109_000_000_001, 2),
                ] {
                    let mut column = group.next_column().unwrap().unwrap();
                    column
                        .typed::<Int64Type>()
                        .write_batch(&[value, value], Some(&[level, level]), Some(&[0, 1]))
                        .unwrap();
                    column.close().unwrap();
                }
                group.close().unwrap();
            },
        );

        let bare = r#""2024-02-29T13:05:09.123456789Z""#;
        let visit = r#"{"at":"2024-02-29T13:05:09.123456789","lasts":"13:05:09.000000001"}"#;
        assert_eq!(values[0], format!("[{bare},{bare}]"));
        assert_eq!(values[1], format!("[[{visit},{visit}]]"));
    }

    #[test]
    fn a_time_in_a_list_a_map_or_a_struct_is_the_text_of_a_column() {
        const AT: i64 = 1_709_211_909_123_456_789;
        const TIME: i64 = 47_109_000_000_001;
        let instants = || TimestampNanosecondBuilder::new().with_timezone("UTC");
        let instant = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let mut list = ListBuilder::new(instants());
        list.values().append_value(AT);
        list.values().append_null();
        list.append(true);
        let mut map = MapBuilder::new(None, instants(), Time64NanosecondBuilder::new());
        map.keys().append_value(AT);
        map.values().append_value(TIME);
        map.append(true).unwrap();
        let mut lists = MapBuilder::new(
            None,
            StringBuilder::new(),
            ListBuilder::new(TimestampNanosecondBuilder::new()),
        );
        lists.keys().append_value("visits");
        lists.values().values().append_value(AT);
        lists.values().append(true);
        lists.append(true).unwrap();
        let struct_of = |name: &str, kind: DataType, values: ArrayRef| {
            (Arc::new(Column::new(name, kind, true)), values)
        };
        let zoned = || -> ArrayRef {
            Arc::new(TimestampNanosecondArray::from(vec![AT]).with_timezone("UTC"))
        };
        let shape = StructArray::from(vec![
            struct_of("zoned", instant.clone(), zoned()),
            struct_of(
                "millis",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                Arc::new(TimestampMillisecondArray::from(vec![1_709_211_909_123])),
            ),
            struct_of(
                "inner",
                DataType::Struct(vec![Column::new("inner", instant.clone(), true)].into()),
                Arc::new(StructArray::from(vec![struct_of(
                    "inner",
                    instant.clone(),
                    zoned(),
                )])),
            ),
            struct_of(
                "count",
                DataType::Int64,
                Arc::new(Int64Array::from(vec![TIME])),
            ),
        ]);
        let mut structs = ListBuilder::new(StructBuilder::from_fields(
            vec![Column::new("element", instant, true)],
            1,
        ));
        structs
            .values()
            .field_builder::<TimestampNanosecondBuilder>(0)
            .unwrap()
            .append_value(AT);
        structs.values().append(true);
        structs.append(true);
        let bytes = file(
            vec![
                ("list", Arc::new(list.finish()) as ArrayRef),
                ("map", Arc::new(map.finish())),
                ("lists", Arc::new(lists.finish())),
                ("struct", Arc::new(shape)),
                ("structs", Arc::new(structs.finish())),
            ],
            10,
        );

        let page = page(&bytes, at(0, 0), 10);

        assert_eq!(
            page.records,
            [[
                r#"["2024-02-29T13:05:09.123456789Z",null]"#,
                r#"{"2024-02-29T13:05:09.123456789Z":"13:05:09.000000001"}"#,
                r#"{"visits":["2024-02-29T13:05:09.123456789"]}"#,
                concat!(
                    r#"{"zoned":"2024-02-29T13:05:09.123456789Z","#,
                    r#""millis":"2024-02-29T13:05:09.123","#,
                    r#""inner":{"inner":"2024-02-29T13:05:09.123456789Z"},"#,
                    r#""count":47109000000001}"#,
                ),
                r#"[{"element":"2024-02-29T13:05:09.123456789Z"}]"#,
            ]]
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

    fn number() -> Type {
        Type::primitive_type_builder("number", Physical::INT64)
            .build()
            .unwrap()
    }

    #[test]
    fn a_decimal_keeps_its_scale() {
        let decimal = |value: i32, scale: i32| {
            text(
                &Field::Decimal(Decimal::from_i32(value, 9, scale)),
                &number(),
            )
        };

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
        assert_eq!(
            text(&Field::Date(i32::MAX), &number()),
            i32::MAX.to_string()
        );
        assert_eq!(text(&Field::TimeMillis(-1), &number()), "-1");
        assert_eq!(text(&Field::TimeMillis(86_400_000), &number()), "86400000");
        assert_eq!(
            text(&Field::TimeMicros(86_399_999_999), &number()),
            "23:59:59.999999"
        );
        assert_eq!(
            text(&Field::TimestampMillis(i64::MAX), &number()),
            i64::MAX.to_string()
        );
        assert_eq!(
            text(&Field::TimestampMicros(i64::MAX), &number()),
            i64::MAX.to_string()
        );
        assert_eq!(
            text(&Field::TimestampMicros(-1), &number()),
            "1969-12-31T23:59:59.999999"
        );
    }

    #[test]
    fn a_number_of_json_keeps_its_value() {
        assert_eq!(json(&Field::Double(0.1), &number()), Value::from(0.1));
        assert_eq!(json(&Field::Float(12.1), &number()), Value::from(12.1));
        assert_eq!(
            json(&Field::ULong(u64::MAX), &number()),
            Value::from(u64::MAX)
        );
        assert_eq!(json(&Field::Long(-3), &number()), Value::from(-3));
        assert_eq!(
            json(&Field::Double(f64::NAN), &number()),
            Value::from("NaN")
        );
        assert_eq!(
            json(&Field::Double(f64::INFINITY), &number()),
            Value::from("inf")
        );
        assert_eq!(json(&Field::Bool(false), &number()), Value::from(false));
        assert_eq!(json(&Field::Null, &number()), Value::Null);
    }
}
