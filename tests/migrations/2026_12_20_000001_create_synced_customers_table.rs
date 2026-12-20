pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("synced_customers", |table| {
            table.id();
            table.string("tenant_id").length(63);
            table.string("external_id").length(64);
            table.string("email");
            table.uuid("run_id");

            table.unique(["tenant_id", "external_id"]);
        })
        .await
}
