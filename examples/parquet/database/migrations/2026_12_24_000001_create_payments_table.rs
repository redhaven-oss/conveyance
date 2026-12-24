pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("payments", |table| {
            table.id();
            table.big_integer("payment_id").unique();
            table.decimal("amount", 12, 2);
            table.string("currency").length(3);
            table.timestamp("paid_at");
            table.json("tags");
        })
        .await
}
