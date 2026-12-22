pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("legacy_customers", |table| {
            table.big_integer("id").primary();
            table.string("customer_id").length(64);
            table.string("email");
            table.big_integer("seats");
        })
        .await
}
