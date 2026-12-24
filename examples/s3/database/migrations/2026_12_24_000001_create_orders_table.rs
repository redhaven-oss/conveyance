pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("orders", |table| {
            table.id();
            table.string("number").length(64).unique();
            table.string("customer");
            table.decimal("total", 12, 2);
        })
        .await
}
