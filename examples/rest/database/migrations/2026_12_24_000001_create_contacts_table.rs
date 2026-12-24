pub async fn migrate(tx: &mut laravel::db::Transaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("contacts", |table| {
            table.id();
            table.string("external_id").length(64).unique();
            table.string("email");
            table.string("city").nullable();
            // The run that last saw the contact.
            table.uuid("run_id");
        })
        .await
}
