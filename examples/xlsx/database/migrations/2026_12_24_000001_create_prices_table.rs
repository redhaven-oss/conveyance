pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("prices", |table| {
            table.id();
            table.string("sku").length(64).unique();
            table.string("product");
            table.decimal("price", 10, 2);
            table.date("valid_from");
        })
        .await
}
