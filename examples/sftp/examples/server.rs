//! Serves the files of `sample/` over SFTP on this machine, until Ctrl+C, and prints the lines for
//! `.env`. Its port and its keys are new at each start.

use redhaven_conveyance_test_sftp::{PASSWORD, SftpServer, USER};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let server = SftpServer::serve(concat!(env!("CARGO_MANIFEST_DIR"), "/sample")).await;
    println!("SFTP_HOST=127.0.0.1");
    println!("SFTP_PORT={}", server.port);
    println!("SFTP_HOST_KEY=\"{}\"", server.host_key);
    println!("SFTP_USER={USER}");
    println!("SFTP_PASSWORD=\"{PASSWORD}\"");
    tokio::signal::ctrl_c().await
}
