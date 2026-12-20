//! The random cases: the customers that each scope has before, the CSV files that each import
//! reads, and an outage. The oracle knows which record each import accepts, and the rows that it
//! leaves.

use std::collections::BTreeMap;
use std::fmt;

use super::rng::Choices;

/// Where an import runs: a tenant by its ID, or central for `""`.
pub const SCOPES: [&str; 5] = ["acme", "globex", "acme-west", "7", ""];

/// The customer ID that the batch check of each import rejects.
pub const UNKNOWN: &str = "C-4";

/// The header of each CSV file.
pub const HEADER: &str = "Row,Customer ID,Email,Name,Seats";

/// A customer, as `oracle_customers` keeps it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Customer {
    pub external_id: String,
    pub email: String,
    pub name: String,
    pub seats: i64,
}

/// A record of a CSV file: its line, its values as a table holds them, and the customer that its
/// input and the batch check accept, if any.
#[derive(Clone, Debug)]
pub struct Line {
    pub row: i64,
    pub text: String,
    pub values: Vec<String>,
    pub accepted: Option<Customer>,
}

/// One run of a feed in a scope, over a CSV file, or over the table `oracle_lines_{index}` when
/// `table` is true.
#[derive(Clone, Debug)]
pub struct Import {
    pub index: usize,
    pub scope: &'static str,
    pub lines: Vec<Line>,
    pub batch: usize,
    pub crlf: bool,
    pub table: bool,
}

impl Import {
    /// The text of the import's CSV file.
    pub fn text(&self) -> String {
        let end = if self.crlf { "\r\n" } else { "\n" };
        let mut text = format!("{HEADER}{end}");
        for line in &self.lines {
            text.push_str(&line.text);
            text.push_str(end);
        }
        text
    }

    /// The rows of the lines whose input or batch check rejects them, from 1.
    pub fn rejected(&self) -> Vec<i64> {
        self.lines
            .iter()
            .filter(|line| line.accepted.is_none())
            .map(|line| line.row)
            .collect()
    }

    /// The rows of the lines whose input and batch check accept them, in order.
    pub fn accepted(&self) -> Vec<i64> {
        self.lines
            .iter()
            .filter(|line| line.accepted.is_some())
            .map(|line| line.row)
            .collect()
    }
}

/// The statements that fail, counted from the first resume of the case.
#[derive(Clone, Copy, Debug)]
pub struct Outage {
    pub at: usize,
    pub length: usize,
}

/// A whole case of the oracle.
#[derive(Clone, Debug)]
pub struct Case {
    /// The customers of each scope before the imports.
    pub before: Vec<(&'static str, Customer)>,
    pub imports: Vec<Import>,
    pub outage: Option<Outage>,
}

impl Case {
    pub fn generate(choices: &mut Choices) -> Self {
        let mut before = Vec::new();
        for scope in SCOPES {
            for _ in 0..choices.below(3) {
                let id = format!("C-{}", 1 + choices.below(4));
                if before.iter().any(|(of, customer): &(&str, Customer)| {
                    *of == scope && customer.external_id == id
                }) {
                    continue;
                }
                let customer = Customer {
                    email: format!("before.{}@example.com", id.to_lowercase()),
                    name: format!("Before {id}"),
                    seats: 1,
                    external_id: id,
                };
                before.push((scope, customer));
            }
        }
        let imports = (0..=choices.below(3))
            .map(|index| import(choices, index))
            .collect();
        let outage = choices.chance(50).then(|| Outage {
            at: choices.below(80),
            length: 1 + choices.below(3),
        });

        Self {
            before,
            imports,
            outage,
        }
    }

    /// The customers of each scope after the case: those before, then each accepted line of each
    /// import of the scope, in order. The last line of an ID wins.
    pub fn expected(&self) -> Vec<(String, Customer)> {
        let mut customers: BTreeMap<(String, String), Customer> = BTreeMap::new();
        for (scope, customer) in &self.before {
            let key = ((*scope).to_owned(), customer.external_id.clone());
            customers.insert(key, customer.clone());
        }
        for import in &self.imports {
            for customer in import.lines.iter().filter_map(|line| line.accepted.clone()) {
                let key = (import.scope.to_owned(), customer.external_id.clone());
                customers.insert(key, customer);
            }
        }
        customers
            .into_iter()
            .map(|((scope, _), customer)| (scope, customer))
            .collect()
    }
}

impl fmt::Display for Case {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(formatter, "before: {:?}", self.before)?;
        for import in &self.imports {
            writeln!(
                formatter,
                "an import in {:?}, in batches of {}{}:\n{}",
                import.scope,
                import.batch,
                if import.table {
                    ", from a table"
                } else if import.crlf {
                    ", with CRLF"
                } else {
                    ""
                },
                import.text()
            )?;
        }
        write!(formatter, "outage: {:?}", self.outage)
    }
}

fn import(choices: &mut Choices, index: usize) -> Import {
    let scope = *choices.pick(&SCOPES);
    let batch = 1 + choices.below(4);
    let crlf = choices.chance(30);
    let table = choices.chance(40);
    let lines = (1..=choices.below(9))
        .map(|row| line(choices, i64::try_from(row).expect("a small row")))
        .collect();

    Import {
        index,
        scope,
        lines,
        batch,
        crlf,
        table,
    }
}

/// A record of `row`: valid at the first choice of each field.
fn line(choices: &mut Choices, row: i64) -> Line {
    let id = format!("C-{}", 1 + choices.below(4));
    let (email, valid_email) = match choices.below(10) {
        0..=6 => (format!("{}.{row}@example.com", id.to_lowercase()), true),
        7 => ("not an email".to_owned(), false),
        8 => (String::new(), false),
        _ => {
            return Line {
                row,
                text: format!("{row},{id}"),
                values: vec![id],
                accepted: None,
            };
        }
    };
    let (name, field) = match choices.below(4) {
        0 => {
            let name = format!("Customer {row}");
            (name.clone(), name)
        }
        1 => {
            let name = format!("Lovelace, Ada {row}");
            (name.clone(), format!("\"{name}\""))
        }
        2 => {
            let name = format!("Ada \"the first\" {row}");
            (name.clone(), format!("\"{}\"", name.replace('"', "\"\"")))
        }
        _ => {
            let name = format!("Zoë Ünïcode 李 {row}");
            (name.clone(), name)
        }
    };
    let (seats, valid_seats) = match choices.below(8) {
        0..=4 => ((row % 50 + 1).to_string(), true),
        5 => ("0".to_owned(), false),
        6 => ("many".to_owned(), false),
        _ => ("10001".to_owned(), false),
    };
    let accepted = (valid_email && valid_seats && id != UNKNOWN).then(|| Customer {
        external_id: id.clone(),
        email: email.clone(),
        name: name.clone(),
        seats: seats.parse().expect("a valid count of seats"),
    });

    Line {
        row,
        text: format!("{row},{id},{email},{field},{seats}"),
        values: vec![id, email, name, seats],
        accepted,
    }
}
