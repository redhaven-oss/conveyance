pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("stock", |table| {
            table.id();
            table.string("sku").length(64).unique();
            table.big_integer("quantity");
        })
        .await
}
