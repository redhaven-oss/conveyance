pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("customers", |table| {
            table.id();
            table.string("tenant_id").length(63);
            table.string("external_id").length(64);
            table.string("email");
            table.string("name");
            table.big_integer("seats");

            table.unique(["tenant_id", "external_id"]);
        })
        .await
}
