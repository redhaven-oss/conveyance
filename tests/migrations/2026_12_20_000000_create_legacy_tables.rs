pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("legacy_customers", |table| {
            table.big_integer("id").primary();
            table.string("code").length(16).unique();
            table.string("customer_id").length(64);
            table.string("email").nullable();
            table.string("name");
            table.string("seats").nullable();
        })
        .await?;
    tx.schema()
        .create("legacy_values", |table| {
            table.id();
            table.big_integer("whole").nullable();
            table.double("ratio").nullable();
            table.boolean("flag").nullable();
            table.string("label").nullable();
            table.binary("bytes").nullable();
        })
        .await
}
