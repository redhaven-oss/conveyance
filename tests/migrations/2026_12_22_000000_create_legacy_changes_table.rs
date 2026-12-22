pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("legacy_changes", |table| {
            table.big_integer("id").primary();
            table.string("customer_id").length(64);
            table.string("email");
            table.string("name");
            table.string("seats");
            table.timestamp("seconds").precision(0).nullable();
            table.timestamp("micros").precision(6).nullable();
            table.timestamp_tz("zoned").precision(6).nullable();
            table.big_integer("version").nullable();
            table.string("label").length(32).nullable();
            table.double("ratio").nullable();

            table.index(["micros", "id"]);
        })
        .await
}
