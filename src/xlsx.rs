use std::io::{Read, Seek, SeekFrom};

use calamine::{Cell, DataRef, ExcelDateTime, Reader, Xlsx, XlsxCellReader};
use chrono::TimeDelta;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Page {
    pub(crate) headers: Vec<String>,
    pub(crate) records: Vec<Vec<String>>,
    pub(crate) next: u32,
    pub(crate) end: bool,
    pub(crate) length: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Unreadable {
        message: String,
    },
    NoSheet {
        sheet: Option<String>,
        sheets: Vec<String>,
    },
}

pub(crate) type Request = (usize, oneshot::Sender<Result<Page, Error>>);

#[cfg(test)]
fn read<R: Read + Seek>(
    file: R,
    sheet: Option<&str>,
    from: u32,
    limit: usize,
) -> Result<Page, Error> {
    let (mut workbook, name, length) = open(file, sheet)?;
    Pages::start(&mut workbook, &name, from, length)?.page(limit)
}

pub(crate) async fn serve<R: Read + Seek>(
    file: Result<R, Error>,
    sheet: Option<&str>,
    from: u32,
    mut requests: mpsc::UnboundedReceiver<Request>,
) {
    let started = file.and_then(|file| open(file, sheet));
    let (mut workbook, name, length) = match started {
        Ok(opened) => opened,
        Err(error) => return refuse(requests, error).await,
    };
    let mut pages = match Pages::start(&mut workbook, &name, from, length) {
        Ok(pages) => pages,
        Err(error) => return refuse(requests, error).await,
    };
    while let Some((limit, reply)) = requests.recv().await {
        if reply.send(pages.page(limit)).is_err() {
            return;
        }
    }
}

async fn refuse(mut requests: mpsc::UnboundedReceiver<Request>, error: Error) {
    if let Some((_, reply)) = requests.recv().await {
        reply.send(Err(error)).ok();
    }
}

fn open<R: Read + Seek>(mut file: R, sheet: Option<&str>) -> Result<(Xlsx<R>, String, u64), Error> {
    let length = file.seek(SeekFrom::End(0)).map_err(unreadable)?;
    file.rewind().map_err(unreadable)?;
    let workbook: Xlsx<R> = Xlsx::new(file).map_err(unreadable)?;
    let sheets = workbook.sheet_names();
    let name = match sheet {
        Some(name) => sheets.iter().find(|known| *known == name).cloned(),
        None => sheets.first().cloned(),
    };
    match name {
        Some(name) => Ok((workbook, name, length)),
        None => Err(Error::NoSheet {
            sheet: sheet.map(str::to_owned),
            sheets,
        }),
    }
}

struct Pages<'a, R: Read + Seek> {
    cells: XlsxCellReader<'a, R>,
    first_column: u32,
    header: Option<u32>,
    headers: Vec<String>,
    from: u32,
    held: Option<Cell<DataRef<'a>>>,
    end: bool,
    length: u64,
}

impl<'a, R: Read + Seek> Pages<'a, R> {
    fn start(workbook: &'a mut Xlsx<R>, name: &str, from: u32, length: u64) -> Result<Self, Error> {
        let cells = workbook.worksheet_cells_reader(name).map_err(unreadable)?;
        Ok(Self {
            first_column: cells.dimensions().start.1,
            cells,
            header: None,
            headers: Vec::new(),
            from,
            held: None,
            end: false,
            length,
        })
    }

    fn cell(&mut self) -> Result<Option<Cell<DataRef<'a>>>, Error> {
        match self.held.take() {
            Some(held) => Ok(Some(held)),
            None => self.cells.next_cell().map_err(unreadable),
        }
    }

    fn page(&mut self, limit: usize) -> Result<Page, Error> {
        let mut records: Vec<Vec<String>> = Vec::new();
        let mut last = None;
        while !self.end {
            let Some(cell) = self.cell()? else {
                self.end = true;
                break;
            };
            let (row, column) = cell.get_position();
            if row < self.from && self.header.is_some_and(|header| header != row) {
                continue;
            }
            let value = text(cell.get_value());
            if value.is_empty() {
                continue;
            }
            let column =
                usize::try_from(column.saturating_sub(self.first_column)).unwrap_or(usize::MAX);
            let values = match self.header {
                None => {
                    self.header = Some(row);
                    &mut self.headers
                }
                Some(named) if row == named => &mut self.headers,
                Some(_) => {
                    if last != Some(row) {
                        if records.len() >= limit {
                            self.held = Some(cell);
                            break;
                        }
                        records.push(Vec::new());
                        last = Some(row);
                    }
                    match records.last_mut() {
                        Some(record) => record,
                        None => continue,
                    }
                }
            };
            set(values, column, value);
        }
        for record in &mut records {
            record.resize(record.len().max(self.headers.len()), String::new());
        }
        if let Some(row) = last {
            self.from = row.saturating_add(1);
        }

        Ok(Page {
            headers: self.headers.clone(),
            records,
            next: self.from,
            end: self.end,
            length: self.length,
        })
    }
}

fn set(values: &mut Vec<String>, column: usize, value: String) {
    if values.len() <= column {
        values.resize(column.saturating_add(1), String::new());
    }
    if let Some(slot) = values.get_mut(column) {
        *slot = value;
    }
}

fn text(value: &DataRef<'_>) -> String {
    match value {
        DataRef::Empty => String::new(),
        DataRef::String(text) | DataRef::DateTimeIso(text) | DataRef::DurationIso(text) => {
            text.clone()
        }
        DataRef::SharedString(text) => (*text).to_owned(),
        DataRef::Int(number) => number.to_string(),
        DataRef::Float(number) => number.to_string(),
        DataRef::Bool(flag) => flag.to_string(),
        DataRef::DateTime(date) => date_text(date),
        DataRef::Error(error) => error.to_string(),
    }
}

fn date_text(date: &ExcelDateTime) -> String {
    let text = if date.is_duration() {
        date.as_duration().map(duration_text)
    } else {
        date.as_datetime().map(|time| {
            let text = time.to_string().replacen(' ', "T", 1);
            match text.strip_suffix("T00:00:00") {
                Some(day) => day.to_owned(),
                None => text,
            }
        })
    };
    text.unwrap_or_else(|| date.as_f64().to_string())
}

fn duration_text(duration: TimeDelta) -> String {
    let millis = duration.num_milliseconds();
    let sign = if millis < 0 { "-" } else { "" };
    let millis = millis.unsigned_abs();
    let text = format!("PT{sign}{}.{:03}", millis / 1000, millis % 1000);
    format!("{}S", text.trim_end_matches('0').trim_end_matches('.'))
}

fn unreadable(error: impl std::fmt::Display) -> Error {
    Error::Unreadable {
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use rust_xlsxwriter::{ExcelDateTime as Date, Format, Formula, Workbook, Worksheet};

    use super::*;

    fn workbook(fill: impl FnOnce(&mut Worksheet)) -> Vec<u8> {
        let mut workbook = Workbook::new();
        fill(workbook.add_worksheet().set_name("Customers").unwrap());
        workbook.save_to_buffer().unwrap()
    }

    fn rows(rows: &[&[&str]]) -> Vec<u8> {
        workbook(|sheet| {
            for (row, values) in (0..).zip(rows) {
                for (column, value) in (0..).zip(*values) {
                    if !value.is_empty() {
                        sheet.write(row, column, *value).unwrap();
                    }
                }
            }
        })
    }

    fn customers() -> Vec<u8> {
        rows(&[
            &["id", "name"],
            &["1", "Ada"],
            &["2", "Grace, Rear Admiral"],
            &["3", "Edsger"],
        ])
    }

    fn page(bytes: &[u8], from: u32, limit: usize) -> Page {
        read(Cursor::new(bytes), Some("Customers"), from, limit).unwrap()
    }

    fn pages(bytes: &[u8], limit: usize) -> Vec<Vec<Vec<String>>> {
        let mut pages = Vec::new();
        let mut from = 0;
        while pages.len() < 10 {
            let page = page(bytes, from, limit);
            pages.push(page.records);
            if page.end {
                return pages;
            }
            from = page.next;
        }
        panic!("the sheet has no end after 10 pages: {pages:?}");
    }

    #[test]
    fn the_pages_of_one_reader_are_the_pages_of_a_read_from_the_row_of_each() {
        let bytes = customers();
        for limit in 1..=4 {
            let (mut workbook, name, length) =
                open(Cursor::new(bytes.as_slice()), Some("Customers")).unwrap();
            let mut pages = Pages::start(&mut workbook, &name, 0, length).unwrap();
            let mut from = 0;
            for reads in 0.. {
                assert!(reads < 10, "the sheet has no end after 10 pages of {limit}");
                let next = pages.page(limit).unwrap();
                assert_eq!(
                    next,
                    page(&bytes, from, limit),
                    "a page of {limit} from row {from}"
                );
                if next.end {
                    break;
                }
                from = next.next;
            }
        }
    }

    #[test]
    fn each_record_is_read_once_whatever_the_size_of_a_page() {
        let bytes = customers();
        for limit in 1..=4 {
            let records: Vec<_> = pages(&bytes, limit).into_iter().flatten().collect();
            assert_eq!(
                records,
                [["1", "Ada"], ["2", "Grace, Rear Admiral"], ["3", "Edsger"]],
                "a page of {limit}"
            );
        }
    }

    #[test]
    fn a_page_of_one_holds_one_record_and_names_the_row_after_it() {
        let bytes = customers();

        let first = page(&bytes, 0, 1);
        assert_eq!(first.records, [["1", "Ada"]]);
        assert_eq!(first.next, 2);
        assert!(!first.end);

        let second = page(&bytes, first.next, 1);
        assert_eq!(second.records, [["2", "Grace, Rear Admiral"]]);
        assert_eq!(second.next, 3);
        assert!(!second.end);
    }

    #[test]
    fn a_page_that_ends_on_the_last_record_ends_the_sheet() {
        let bytes = customers();

        let page = page(&bytes, 0, 3);

        assert!(page.end);
        assert_eq!(page.next, 4);
        assert_eq!(page.headers, ["id", "name"]);
        assert_eq!(page.length, u64::try_from(bytes.len()).unwrap());
    }

    #[test]
    fn a_read_at_the_end_of_the_sheet_has_no_records_and_ends() {
        let bytes = customers();

        let page = page(&bytes, 4, 2);

        assert_eq!(page.records, Vec::<Vec<String>>::new());
        assert_eq!(page.next, 4);
        assert!(page.end);
        assert_eq!(page.headers, ["id", "name"]);
    }

    #[test]
    fn the_header_row_is_the_first_row_with_a_value_and_is_no_record() {
        let bytes = workbook(|sheet| {
            sheet.write(2, 1, "id").unwrap();
            sheet.write(2, 2, "name").unwrap();
            sheet.write(3, 1, 1).unwrap();
            sheet.write(3, 2, "Ada").unwrap();
        });

        let page = page(&bytes, 0, 10);

        assert_eq!(page.headers, ["id", "name"]);
        assert_eq!(page.records, [["1", "Ada"]]);
        assert_eq!(page.next, 4);
    }

    #[test]
    fn a_row_without_a_value_is_no_record() {
        let bytes = rows(&[&["id"], &["1"], &[], &[], &["2"]]);

        assert_eq!(pages(&bytes, 1), [vec![vec!["1"]], vec![vec!["2"]]]);
    }

    #[test]
    fn a_record_has_a_value_for_each_header_and_for_each_cell_after_them() {
        let bytes = rows(&[
            &["id", "name", "email"],
            &["1"],
            &["2", "", "b@x"],
            &["3", "C", "c@x", "extra"],
        ]);

        let page = page(&bytes, 0, 10);

        assert_eq!(
            page.records,
            [
                vec!["1", "", ""],
                vec!["2", "", "b@x"],
                vec!["3", "C", "c@x", "extra"]
            ]
        );
    }

    #[test]
    fn a_header_without_a_name_is_empty() {
        let bytes = rows(&[&["id", "", "email"], &["1", "Ada", "a@x"]]);

        assert_eq!(page(&bytes, 0, 10).headers, ["id", "", "email"]);
    }

    #[test]
    fn each_value_is_the_text_of_its_cell() {
        let bytes = workbook(|sheet| {
            let date = Format::new().set_num_format("yyyy-mm-dd");
            let time = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");
            let duration = Format::new().set_num_format("[h]:mm:ss");
            for (column, name) in (0..).zip([
                "int", "float", "true", "false", "date", "time", "duration", "formula", "text",
                "error",
            ]) {
                sheet.write(0, column, name).unwrap();
            }
            sheet.write(1, 0, 12).unwrap();
            sheet.write(1, 1, 12.5).unwrap();
            sheet.write(1, 2, true).unwrap();
            sheet.write(1, 3, false).unwrap();
            sheet
                .write_datetime_with_format(1, 4, Date::from_ymd(2024, 2, 29).unwrap(), &date)
                .unwrap();
            sheet
                .write_datetime_with_format(
                    1,
                    5,
                    Date::from_ymd(2024, 2, 29)
                        .unwrap()
                        .and_hms(13, 5, 9)
                        .unwrap(),
                    &time,
                )
                .unwrap();
            sheet
                .write_datetime_with_format(1, 6, Date::from_hms(26, 0, 30).unwrap(), &duration)
                .unwrap();
            sheet
                .write_formula(1, 7, Formula::new("=40+2").set_result("42"))
                .unwrap();
            sheet
                .write_formula(1, 8, Formula::new("=\"a\"&\"b\"").set_result("ab"))
                .unwrap();
            sheet
                .write_formula(1, 9, Formula::new("=1/0").set_result("#DIV/0!"))
                .unwrap();
        });

        let page = page(&bytes, 0, 10);

        assert_eq!(
            page.records,
            [[
                "12",
                "12.5",
                "true",
                "false",
                "2024-02-29",
                "2024-02-29T13:05:09",
                "PT93630S",
                "42",
                "ab",
                "#DIV/0!"
            ]]
        );
    }

    #[test]
    fn a_duration_keeps_its_milliseconds_without_the_noise_of_its_days() {
        let durations = [
            (0.0, "PT0S"),
            (0.001, "PT0.001S"),
            (0.1 + 0.2, "PT0.3S"),
            (1.05, "PT1.05S"),
            (29.999_999, "PT30S"),
            (100.0, "PT100S"),
            (93_630.25, "PT93630.25S"),
            (-1.0, "PT-1S"),
            (-0.5, "PT-0.5S"),
        ];
        let bytes = workbook(|sheet| {
            let duration = Format::new().set_num_format("[h]:mm:ss.000");
            sheet.write(0, 0, "duration").unwrap();
            for (row, (seconds, _)) in (1..).zip(durations) {
                sheet
                    .write_with_format(row, 0, seconds / 86_400.0, &duration)
                    .unwrap();
            }
        });

        let page = page(&bytes, 0, 20);

        assert_eq!(page.records, durations.map(|(_, text)| [text]));
    }

    #[test]
    fn a_read_without_a_sheet_takes_the_first() {
        let mut workbook = Workbook::new();
        workbook
            .add_worksheet()
            .set_name("First")
            .unwrap()
            .write(0, 0, "id")
            .unwrap();
        workbook
            .add_worksheet()
            .set_name("Second")
            .unwrap()
            .write(0, 0, "name")
            .unwrap();
        let bytes = workbook.save_to_buffer().unwrap();

        let first = read(Cursor::new(&bytes), None, 0, 1).unwrap();
        let second = read(Cursor::new(&bytes), Some("Second"), 0, 1).unwrap();

        assert_eq!(first.headers, ["id"]);
        assert_eq!(second.headers, ["name"]);
    }

    #[test]
    fn a_read_of_a_missing_sheet_names_the_sheets() {
        let bytes = customers();

        let error = read(Cursor::new(&bytes), Some("Orders"), 0, 1).unwrap_err();

        assert_eq!(
            error,
            Error::NoSheet {
                sheet: Some("Orders".to_owned()),
                sheets: vec!["Customers".to_owned()],
            }
        );
    }

    #[test]
    fn a_text_that_is_no_workbook_is_unreadable() {
        let error = read(Cursor::new(b"id,name\n1,Ada\n"), None, 0, 1).unwrap_err();

        assert!(matches!(error, Error::Unreadable { .. }), "{error:?}");
    }
}
