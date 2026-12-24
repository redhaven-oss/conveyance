pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("customers", |table| {
            table.id();
            table.big_integer("legacy_id").unique();
            table.string("name");
            table.string("email");
        })
        .await
}
