//! What both prototypes share: the input of a customer, and the CSV of a CRM's export.

use serde::Serialize;

/// The input of a customer: what a record of the CSV fills, and the rules that validate it.
///
/// The builder needs `Serialize` too, to turn an input into the columns of a row.
#[laravel::input]
#[derive(Serialize)]
pub struct CustomerInput {
    /// The customer's ID in the CRM, which the upsert matches on.
    #[validate(required, max_length(64))]
    pub external_id: String,
    /// The customer's email.
    #[validate(required, email)]
    pub email: String,
    /// The customer's name.
    #[validate(required, max_length(255))]
    pub name: String,
    /// How many seats the customer pays for.
    #[validate(between(1, 10_000))]
    pub seats: i64,
}

/// The CSV of the customers of a CRM's export. Three of its records are invalid, and `C-1` comes
/// twice, so its second record wins.
pub const CUSTOMERS: &str = "\
Customer ID,Email,Name,Seats
C-1,ada@example.com,Ada Lovelace,12
C-2,grace@example.com,Grace Hopper,3
C-3,not an email,Edsger Dijkstra,4
C-4,barbara@example.com,Barbara Liskov,many
C-5,ken@example.com,Ken Thompson,0
C-1,ada@analytical.example,Ada Lovelace,14
";
