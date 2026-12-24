//! A run imports the sample file from an SFTP server in the test's own process.

use app::{ImportStock, Supplier};
use laravel::db;
use redhaven_conveyance::{Error, run};
use redhaven_conveyance_test_sftp::{PASSWORD, SftpServer, USER};

fn feed(server: &SftpServer, host_key: &str) -> ImportStock {
    let supplier = Supplier {
        host: "127.0.0.1".to_owned(),
        port: server.port,
        host_key: host_key.to_owned(),
        user: USER.to_owned(),
        password: PASSWORD.to_owned(),
    };
    ImportStock {
        server: supplier.server(),
        path: "stock.csv".to_owned(),
    }
}

#[laravel::test(app = app::testing)]
async fn a_run_imports_the_stock_of_the_server() -> laravel::Result<()> {
    let server = SftpServer::serve("sample").await;

    let report = run(&feed(&server, &server.host_key)).await?;

    assert_eq!((report.read, report.written, report.rejected), (4, 3, 1));
    let stock: Vec<(String, i64)> = db::table("stock")
        .select(["sku", "quantity"])
        .order_by("sku")
        .get()
        .await?;
    let product = |sku: &str, quantity| (sku.to_owned(), quantity);
    assert_eq!(
        stock,
        [
            product("KB-100", 25),
            product("MN-300", 8),
            product("MS-200", 0)
        ]
    );
    Ok(())
}

#[laravel::test(app = app::testing)]
async fn a_server_with_another_key_stops_the_run() -> laravel::Result<()> {
    let server = SftpServer::serve("sample").await;
    let other = SftpServer::serve("sample").await;

    let error = run(&feed(&server, &other.host_key))
        .await
        .expect_err("another key");

    assert!(
        matches!(error.downcast_ref(), Some(Error::Unreadable { .. })),
        "{error}"
    );
    assert!(server.logins().is_empty(), "no password was sent");
    Ok(())
}
