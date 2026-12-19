//! Internal to `redhaven-conveyance`, and not for direct use. An application adds
//! `redhaven-conveyance`, and it brings this crate with it.
//!
//! Reads the rows of a sheet of an XLSX file from a row. A page holds the header row, the records
//! from the row, and the row after the last record. So a run that stops resumes at the row of its
//! checkpoint, and reads each record once.
//!
//! Each value is the text of its cell: a number as its shortest decimal, a date as ISO 8601, a
//! formula as the value that the file stores for it.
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

use calamine::{DataRef, ExcelDateTime, Reader, Xlsx};

/// The records of one read, from [`read`].
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    /// The names of the header row: the first row with a value. A column without a name has an
    /// empty name.
    pub headers: Vec<String>,
    /// The rows from the row of the read, in order, at most as many as the read asked for. A row
    /// without a value is no record. A record has a value for each header, empty for an empty
    /// cell, and a value for each cell after the last header.
    pub records: Vec<Vec<String>>,
    /// The row after the last record of the page, from 0. The next read starts there.
    pub next: u32,
    /// The sheet ends after the page: a read from `next` has no records.
    pub end: bool,
    /// The length of the file, in bytes.
    pub length: u64,
}

/// Why a read stopped.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// The file isn't an XLSX workbook, or it can't be read.
    Unreadable {
        /// What the reader said.
        message: String,
    },
    /// The workbook has no sheet of the name, or no sheet at all.
    NoSheet {
        /// The sheet that the read asked for, or `None` for the first one.
        sheet: Option<String>,
        /// The names of the workbook's sheets.
        sheets: Vec<String>,
    },
}

/// Reads at most `limit` records of a sheet of `file`, from the row `from`, counted from 0.
///
/// `sheet` names the sheet, or `None` takes the first one. A read from 0 reads the first records
/// after the header row.
///
/// ```
/// use std::io::Cursor;
///
/// # let mut workbook = rust_xlsxwriter::Workbook::new();
/// # let sheet = workbook.add_worksheet().set_name("Customers").unwrap();
/// # sheet.write(0, 0, "id").unwrap();
/// # for row in 1..=3 { sheet.write(row, 0, row).unwrap(); }
/// # let bytes = workbook.save_to_buffer().unwrap();
/// let first = redhaven_conveyance_xlsx::read(Cursor::new(&bytes), Some("Customers"), 0, 2).unwrap();
/// assert_eq!(first.records, [["1"], ["2"]]);
///
/// let rest = redhaven_conveyance_xlsx::read(Cursor::new(&bytes), Some("Customers"), first.next, 2).unwrap();
/// assert_eq!(rest.records, [["3"]]);
/// assert!(rest.end);
/// ```
///
/// # Errors
///
/// [`Error::Unreadable`] when the file isn't a workbook or can't be read, and [`Error::NoSheet`]
/// when it has no such sheet.
pub fn read<R: Read + Seek>(
    mut file: R,
    sheet: Option<&str>,
    from: u32,
    limit: usize,
) -> Result<Page, Error> {
    let length = file.seek(SeekFrom::End(0)).map_err(unreadable)?;
    file.rewind().map_err(unreadable)?;
    let mut workbook: Xlsx<R> = Xlsx::new(file).map_err(unreadable)?;
    let sheets = workbook.sheet_names();
    let name = match sheet {
        Some(name) => sheets.iter().find(|known| *known == name).cloned(),
        None => sheets.first().cloned(),
    };
    let Some(name) = name else {
        return Err(Error::NoSheet {
            sheet: sheet.map(str::to_owned),
            sheets,
        });
    };
    let mut cells = workbook.worksheet_cells_reader(&name).map_err(unreadable)?;
    let first_column = cells.dimensions().start.1;

    let mut header = None;
    let mut headers = Vec::new();
    let mut records: Vec<Vec<String>> = Vec::new();
    let mut last = None;
    let mut more = false;
    while let Some(cell) = cells.next_cell().map_err(unreadable)? {
        let value = text(cell.get_value());
        if value.is_empty() {
            continue;
        }
        let (row, column) = cell.get_position();
        let column = usize::try_from(column.saturating_sub(first_column)).unwrap_or(usize::MAX);
        let values = match header {
            None => {
                header = Some(row);
                &mut headers
            }
            Some(named) if row == named => &mut headers,
            Some(_) if row < from => continue,
            Some(_) => {
                if last != Some(row) {
                    if records.len() >= limit {
                        more = true;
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
        record.resize(record.len().max(headers.len()), String::new());
    }

    Ok(Page {
        headers,
        records,
        next: last.map_or(from, |row| row.saturating_add(1)),
        end: !more,
        length,
    })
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
        date.as_duration()
            .map(|duration| format!("PT{}S", duration.num_seconds()))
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
