//! Internal to `redhaven-conveyance`, and not for direct use. An application adds
//! `redhaven-conveyance`, and it brings this crate with it.
//!
//! Reads a file on an SFTP server from a byte position. A connection checks the server's host key
//! before it logs in, with a password or a private key. A file is open to read: a seek moves its
//! position, and a read asks the server for the bytes there. So a run that stops resumes at the
//! position of its checkpoint, and reads only the bytes that its parser needs.
//!
//! The crate knows nothing of runs, tenants, or the framework. So the compiler keeps the rest of
//! `redhaven-conveyance` out of it.

#![warn(
    missing_docs,
    unreachable_pub,
    clippy::allow_attributes,
    clippy::dbg_macro,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::let_underscore_must_use,
    clippy::panic,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::todo,
    clippy::unimplemented,
    clippy::unwrap_used
)]

use std::fmt;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};

use russh::client::{self, AuthResult};
use russh::keys::{HashAlg, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate};
use russh_sftp::client::SftpSession;
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::protocol::StatusCode;
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tokio::runtime::Handle;

/// An SFTP server, with its host key and the login of its user.
#[derive(Clone, Debug)]
pub struct Server {
    /// The server's host name or address.
    pub host: String,
    /// The server's port.
    pub port: u16,
    /// The server's host key, as an OpenSSH public key, such as a line of `known_hosts` without
    /// its host names.
    pub host_key: String,
    /// The user.
    pub user: String,
    /// How the user logs in.
    pub login: Login,
}

/// How a user logs in to a [`Server`].
#[derive(Clone)]
pub enum Login {
    /// A password.
    Password(String),
    /// A private key, in the OpenSSH format.
    Key {
        /// The private key.
        key: String,
        /// The passphrase of an encrypted key.
        passphrase: Option<String>,
    },
}

impl fmt::Debug for Login {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Password(_) => formatter.write_str("Password(..)"),
            Self::Key { .. } => formatter.write_str("Key(..)"),
        }
    }
}

/// Why a connection, an open, or a read stopped.
#[derive(Debug)]
pub enum Error {
    /// The host key of the [`Server`] isn't an OpenSSH public key.
    InvalidHostKey {
        /// What the parser said.
        message: String,
    },
    /// The private key of the [`Login`] isn't an OpenSSH private key, or its passphrase is wrong.
    InvalidKey {
        /// What the parser said.
        message: String,
    },
    /// The server can't be reached, or its SSH connection failed.
    Unreachable {
        /// What the SSH client said.
        message: String,
    },
    /// The server presented a host key other than the [`Server`]'s.
    OtherHostKey {
        /// The key that the server presented, as an OpenSSH public key.
        presented: String,
    },
    /// The server refused the user's login.
    Refused,
    /// The server has no file at the path.
    NoFile,
    /// The server failed a request.
    Failed {
        /// What the server said.
        message: String,
    },
}

/// An SFTP session on a server.
pub struct Connection {
    sftp: SftpSession,
    _ssh: client::Handle<Checker>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Connection(..)")
    }
}

/// Connects to `server`, checks its host key, logs its user in, and starts SFTP.
///
/// # Errors
///
/// [`Error::InvalidHostKey`] and [`Error::InvalidKey`] before the connection. Then
/// [`Error::Unreachable`] when the connection fails, [`Error::OtherHostKey`] when the server's
/// host key differs, and [`Error::Refused`] when the server refuses the login.
pub async fn connect(server: &Server) -> Result<Connection, Error> {
    let expected =
        PublicKey::from_openssh(&server.host_key).map_err(|error| Error::InvalidHostKey {
            message: error.to_string(),
        })?;
    let credential = match &server.login {
        Login::Password(password) => Credential::Password(password),
        Login::Key { key, passphrase } => Credential::Key(Arc::new(
            russh::keys::decode_secret_key(key, passphrase.as_deref()).map_err(|error| {
                Error::InvalidKey {
                    message: error.to_string(),
                }
            })?,
        )),
    };
    let presented = Arc::new(Mutex::new(None));
    let checker = Checker {
        expected,
        presented: Arc::clone(&presented),
    };
    let address = (server.host.as_str(), server.port);
    let connected = client::connect(Arc::new(client::Config::default()), address, checker).await;
    let mut ssh = connected.map_err(|error| {
        match presented.lock().ok().and_then(|mut other| other.take()) {
            Some(presented) => Error::OtherHostKey { presented },
            None => unreachable(&error),
        }
    })?;
    let login = match credential {
        Credential::Key(key) => {
            let hash = ssh
                .best_supported_rsa_hash()
                .await
                .map_err(|error| unreachable(&error))?
                .unwrap_or(Some(HashAlg::Sha256));
            let key = PrivateKeyWithHashAlg::new(key, hash);
            ssh.authenticate_publickey(&server.user, key).await
        }
        Credential::Password(password) => ssh.authenticate_password(&server.user, password).await,
    };
    if !matches!(login, Ok(AuthResult::Success)) {
        return Err(login.map_or_else(|error| unreachable(&error), |_| Error::Refused));
    }
    let channel = ssh
        .channel_open_session()
        .await
        .map_err(|error| unreachable(&error))?;
    channel
        .request_subsystem(true, "sftp")
        .await
        .map_err(|error| unreachable(&error))?;
    let sftp = SftpSession::new(channel.into_stream())
        .await
        .map_err(|error| unreachable(&error))?;

    Ok(Connection { sftp, _ssh: ssh })
}

enum Credential<'a> {
    Password(&'a str),
    Key(Arc<russh::keys::PrivateKey>),
}

fn unreachable(error: &dyn std::error::Error) -> Error {
    Error::Unreachable {
        message: error.to_string(),
    }
}

impl Connection {
    /// Opens the file at `path` to read, at the position 0.
    ///
    /// # Errors
    ///
    /// [`Error::NoFile`] when the server has no file at `path`, and [`Error::Failed`] when the
    /// server fails the open.
    pub async fn open(&self, path: &str) -> Result<File, Error> {
        let file = self.sftp.open(path).await.map_err(failed)?;
        let metadata = file.metadata().await.map_err(failed)?;
        Ok(File {
            modified: metadata.mtime,
            remote: file,
            runtime: Handle::current(),
        })
    }
}

fn failed(error: SftpError) -> Error {
    match error {
        SftpError::Status(status) if status.status_code == StatusCode::NoSuchFile => Error::NoFile,
        error => Error::Failed {
            message: error.to_string(),
        },
    }
}

/// A file open to read on a server.
///
/// Its reads and seeks wait for the server. So call them on a thread outside the runtime of the
/// connection, such as a thread of `spawn_blocking`.
pub struct File {
    /// The file's time of last change, in seconds since 1970, as the server reported it at the
    /// open.
    pub modified: Option<u32>,
    remote: russh_sftp::client::fs::File,
    runtime: Handle,
}

impl fmt::Debug for File {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("File")
            .field("modified", &self.modified)
            .finish_non_exhaustive()
    }
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.runtime.block_on(self.remote.read(buf))
    }
}

impl Seek for File {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.runtime.block_on(self.remote.seek(position))
    }
}

struct Checker {
    expected: PublicKey,
    presented: Arc<Mutex<Option<String>>>,
}

impl client::Handler for Checker {
    type Error = russh::Error;

    fn check_server_key(
        &mut self,
        presented: &PublicKeyOrCertificate,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
        let key = match presented {
            PublicKeyOrCertificate::PublicKey { key, .. } => key.key_data(),
            PublicKeyOrCertificate::Certificate(certificate) => certificate.public_key(),
        };
        let same = key == self.expected.key_data();
        if !same && let Ok(mut other) = self.presented.lock() {
            *other = Some(
                PublicKey::from(key.clone())
                    .to_openssh()
                    .unwrap_or_else(|error| error.to_string()),
            );
        }
        std::future::ready(Ok(same))
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use redhaven_conveyance_test_sftp::{PASSPHRASE, PASSWORD, SftpServer, USER};

    use super::*;

    const TEXT: &str = "id,name\n1,Ada\n2,Grace\n";

    async fn served() -> (SftpServer, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("people.csv"), TEXT).unwrap();
        (SftpServer::serve(root.path()).await, root)
    }

    fn server(served: &SftpServer, login: Login) -> Server {
        Server {
            host: "127.0.0.1".to_owned(),
            port: served.port,
            host_key: served.host_key.clone(),
            user: USER.to_owned(),
            login,
        }
    }

    fn password() -> Login {
        Login::Password(PASSWORD.to_owned())
    }

    async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
        #[expect(
            clippy::disallowed_methods,
            reason = "the tests have no tenant: the thread reads the file outside the runtime"
        )]
        let thread = tokio::task::spawn_blocking(work);
        thread.await.unwrap()
    }

    fn rest_of(mut file: File, from: u64) -> String {
        let mut text = String::new();
        file.seek(SeekFrom::Start(from)).unwrap();
        file.read_to_string(&mut text).unwrap();
        text
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_after_a_seek_gives_the_bytes_from_the_position() {
        let (served, _root) = served().await;
        let connection = connect(&server(&served, password())).await.unwrap();
        let file = connection.open("people.csv").await.unwrap();

        let text = blocking(move || rest_of(file, 8)).await;

        assert_eq!(text, "1,Ada\n2,Grace\n");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_seek_from_the_end_gives_the_length_of_the_file() {
        let (served, _root) = served().await;
        let connection = connect(&server(&served, password())).await.unwrap();
        let mut file = connection.open("/people.csv").await.unwrap();

        let length = blocking(move || file.seek(SeekFrom::End(0)).unwrap()).await;

        assert_eq!(length, TEXT.len() as u64);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_logs_in_with_a_private_key() {
        let (served, _root) = served().await;
        let login = Login::Key {
            key: served.key.clone(),
            passphrase: None,
        };
        let connection = connect(&server(&served, login)).await.unwrap();
        let file = connection.open("people.csv").await.unwrap();

        let text = blocking(move || rest_of(file, 0)).await;

        assert_eq!(text, TEXT);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_logs_in_with_an_encrypted_private_key_and_its_passphrase() {
        let (served, _root) = served().await;
        let login = Login::Key {
            key: served.encrypted_key.clone(),
            passphrase: Some(PASSPHRASE.to_owned()),
        };
        let connection = connect(&server(&served, login)).await.unwrap();

        let file = connection.open("people.csv").await.unwrap();

        assert_eq!(blocking(move || rest_of(file, 8)).await, "1,Ada\n2,Grace\n");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_encrypted_key_with_a_wrong_passphrase_is_refused_before_the_connection() {
        let (served, _root) = served().await;
        let login = Login::Key {
            key: served.encrypted_key.clone(),
            passphrase: Some("wrong".to_owned()),
        };

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::InvalidKey { .. }), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_open_gives_the_time_of_last_change_of_the_file() {
        let (served, root) = served().await;
        let changed = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        std::fs::File::options()
            .write(true)
            .open(root.path().join("people.csv"))
            .unwrap()
            .set_modified(changed)
            .unwrap();
        let connection = connect(&server(&served, password())).await.unwrap();

        let file = connection.open("people.csv").await.unwrap();

        assert_eq!(file.modified, Some(1_700_000_000));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_with_another_host_key_is_refused_before_the_login() {
        let (served, _root) = served().await;
        let (other, _other_root) = self::served().await;
        let mut wrong = server(&served, password());
        wrong.host_key.clone_from(&other.host_key);

        let error = connect(&wrong).await.unwrap_err();

        assert!(
            matches!(&error, Error::OtherHostKey { presented } if *presented == served.host_key),
            "{error:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_key_that_is_no_public_key_is_refused_before_the_connection() {
        let mut wrong = server(&served().await.0, password());
        wrong.host_key = "ssh-ed25519 not-a-key".to_owned();

        let error = connect(&wrong).await.unwrap_err();

        assert!(matches!(error, Error::InvalidHostKey { .. }), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_wrong_password_is_refused() {
        let (served, _root) = served().await;
        let login = Login::Password("wrong".to_owned());

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::Refused), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_key_that_the_server_does_not_know_is_refused() {
        let (served, _root) = served().await;
        let login = Login::Key {
            key: served.other_key.clone(),
            passphrase: None,
        };

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::Refused), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_key_that_is_no_private_key_is_refused_before_the_connection() {
        let (served, _root) = served().await;
        let login = Login::Key {
            key: "not a key".to_owned(),
            passphrase: None,
        };

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::InvalidKey { .. }), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_port_without_a_server_is_unreachable() {
        let port = served().await.0.port;
        let closed = Server {
            host: "127.0.0.1".to_owned(),
            port,
            host_key: served().await.0.host_key.clone(),
            user: USER.to_owned(),
            login: password(),
        };

        let error = connect(&closed).await.unwrap_err();

        assert!(matches!(error, Error::Unreachable { .. }), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_file_is_no_file() {
        let (served, _root) = served().await;
        let connection = connect(&server(&served, password())).await.unwrap();

        let error = connection.open("missing.csv").await.unwrap_err();

        assert!(matches!(error, Error::NoFile), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_open_says_what_the_server_said() {
        let (served, _root) = served().await;
        let connection = connect(&server(&served, password())).await.unwrap();
        served.refuse(true);

        let error = connection.open("people.csv").await.unwrap_err();

        assert!(
            matches!(&error, Error::Failed { message } if message.contains("Failure")),
            "{error:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_read_is_an_error_of_the_read() {
        let (served, _root) = served().await;
        let connection = connect(&server(&served, password())).await.unwrap();
        let mut file = connection.open("people.csv").await.unwrap();
        served.refuse(true);

        let read = blocking(move || file.read(&mut [0; 8])).await;

        assert!(read.is_err(), "{read:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_debug_text_of_a_connection_and_a_file_holds_no_secret() {
        let (served, root) = served().await;
        std::fs::File::options()
            .write(true)
            .open(root.path().join("people.csv"))
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
            .unwrap();
        let connection = connect(&server(&served, password())).await.unwrap();

        let file = connection.open("people.csv").await.unwrap();

        assert_eq!(format!("{connection:?}"), "Connection(..)");
        assert_eq!(
            format!("{file:?}"),
            "File { modified: Some(1700000000), .. }"
        );
    }

    #[test]
    fn the_debug_text_of_a_login_has_no_secret() {
        let password = format!("{:?}", password());
        let key = format!(
            "{:?}",
            Login::Key {
                key: "key".to_owned(),
                passphrase: Some("passphrase".to_owned()),
            }
        );

        assert_eq!(
            (password.as_str(), key.as_str()),
            ("Password(..)", "Key(..)")
        );
    }
}
