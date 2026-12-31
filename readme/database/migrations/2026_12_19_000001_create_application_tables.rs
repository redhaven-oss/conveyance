pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("customers", |table| {
            table.id();
            table.string("tenant_id").length(63);
            table.string("external_id").length(64);
            table.string("email");
            table.big_integer("seats").default(1);
            table.string("number").nullable();
            table.uuid("run_id").nullable();
            table.timestamp("updated_at").nullable();

            table.unique(["tenant_id", "external_id"]);
        })
        .await?;
    tx.schema()
        .create("orders", |table| {
            table.id();
            table.string("tenant_id").length(63);
            table.string("number").length(64);
            table.big_integer("customer_id");

            table.unique(["tenant_id", "number"]);
        })
        .await
}
