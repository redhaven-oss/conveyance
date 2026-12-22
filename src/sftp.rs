use std::fmt;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use hmac::{Hmac, KeyInit as _, Mac as _};
use russh::client::{self, AuthResult, KeyboardInteractiveAuthResponse as Reply};
use russh::keys::agent::AgentIdentity;
use russh::keys::agent::client::{AgentClient, AgentStream};
use russh::keys::ssh_key::known_hosts::{Entry, HostPatterns, Marker};
use russh::keys::ssh_key::public::KeyData;
use russh::keys::{
    Algorithm, Certificate, HashAlg, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate,
};
use russh::{AgentAuthError, MethodKind};
use russh_sftp::client::SftpSession;
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::protocol::StatusCode;
use sha1::Sha1;
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tokio::runtime::Handle;

#[derive(Clone, Debug)]
pub(crate) struct Server {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) host_key: HostKey,
    pub(crate) user: String,
    pub(crate) login: Login,
}

#[derive(Clone, Debug)]
pub(crate) enum HostKey {
    Key(String),
    KnownHosts(PathBuf),
}

#[derive(Clone)]
pub(crate) enum Login {
    Password(String),
    Key {
        key: String,
        passphrase: Option<String>,
        certificate: Option<String>,
    },
    Agent(PathBuf),
}

impl fmt::Debug for Login {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Password(_) => formatter.write_str("Password(..)"),
            Self::Key { .. } => formatter.write_str("Key(..)"),
            Self::Agent(_) => formatter.write_str("Agent(..)"),
        }
    }
}

#[derive(Debug)]
pub(crate) enum Error {
    InvalidHostKey { message: String },
    InvalidKnownHosts { message: String },
    UnknownHost { name: String },
    InvalidKey { message: String },
    InvalidCertificate { message: String },
    Agent { message: String },
    Unreachable { message: String },
    OtherHostKey { presented: String },
    Refused,
    AskedForMore,
    NoFile,
    Failed { message: String },
}

pub(crate) struct Connection {
    sftp: SftpSession,
    _ssh: client::Handle<Checker>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Connection(..)")
    }
}

pub(crate) async fn connect(server: &Server) -> Result<Connection, Error> {
    let expected = expected(server)?;
    let credential = credential(&server.login).await?;
    let presented = Arc::new(Mutex::new(None));
    let mut config = client::Config::default();
    config
        .preferred
        .key
        .to_mut()
        .sort_by_key(|algorithm| !expected.iter().any(|key| signs(key, algorithm)));
    let checker = Checker {
        expected,
        presented: Arc::clone(&presented),
    };
    let address = (server.host.as_str(), server.port);
    let connected = client::connect(Arc::new(config), address, checker).await;
    let mut ssh = connected.map_err(|error| {
        match presented.lock().ok().and_then(|mut other| other.take()) {
            Some(presented) => Error::OtherHostKey { presented },
            None => unreachable(&error),
        }
    })?;
    log_in(&mut ssh, &server.user, credential).await?;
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

fn expected(server: &Server) -> Result<Vec<KeyData>, Error> {
    match &server.host_key {
        HostKey::Key(key) => PublicKey::from_openssh(key)
            .map(|key| vec![key.into()])
            .map_err(|error| Error::InvalidHostKey {
                message: error.to_string(),
            }),
        HostKey::KnownHosts(file) => {
            let text = std::fs::read_to_string(file).map_err(|error| Error::InvalidKnownHosts {
                message: error.to_string(),
            })?;
            known_keys(&text, &server.host, server.port)
        }
    }
}

fn known_keys(known_hosts: &str, host: &str, port: u16) -> Result<Vec<KeyData>, Error> {
    let name = match port {
        22 => host.to_lowercase(),
        port => format!("[{}]:{port}", host.to_lowercase()),
    };
    let mut known = Vec::new();
    let mut revoked = Vec::new();
    for (index, line) in known_hosts.lines().enumerate() {
        let line = line.trim();
        if line.starts_with('#') {
            continue;
        }
        let entry = match line.parse::<Entry>() {
            Ok(entry) if is_for(entry.host_patterns(), &name) => entry,
            Err(error) if line.starts_with("@revoked") => {
                return Err(Error::InvalidKnownHosts {
                    message: format!("its @revoked line {} names no key: {error}", index + 1),
                });
            }
            _ => continue,
        };
        let key = entry.public_key().key_data().clone();
        match entry.marker() {
            None => known.push(key),
            Some(Marker::Revoked) => revoked.push(key),
            Some(Marker::CertAuthority) => {}
        }
    }
    known.retain(|key| !revoked.contains(key));
    if known.is_empty() {
        return Err(Error::UnknownHost { name });
    }
    Ok(known)
}

fn is_for(hosts: &HostPatterns, name: &str) -> bool {
    match hosts {
        HostPatterns::HashedName { salt, hash } => Hmac::<Sha1>::new_from_slice(salt)
            .is_ok_and(|mac| mac.chain_update(name).verify_slice(hash).is_ok()),
        HostPatterns::Patterns(patterns) => {
            let named = |negation: &str| {
                patterns
                    .iter()
                    .filter_map(|pattern| pattern.strip_prefix(negation))
                    .any(|pattern| matches(pattern.to_lowercase().as_bytes(), name.as_bytes()))
            };
            named("") && !named("!")
        }
    }
}

fn matches(pattern: &[u8], name: &[u8]) -> bool {
    match (pattern, name) {
        ([], []) => true,
        ([b'*', rest @ ..], []) => matches(rest, name),
        ([b'*', rest @ ..], [_, after @ ..]) => matches(rest, name) || matches(pattern, after),
        ([wanted, rest @ ..], [found, after @ ..]) => {
            (*wanted == b'?' || wanted == found) && matches(rest, after)
        }
        _ => false,
    }
}

fn signs(key: &KeyData, algorithm: &Algorithm) -> bool {
    match algorithm {
        Algorithm::Rsa { hash } => hash.is_some() && key.is_rsa(),
        algorithm => *algorithm == key.algorithm(),
    }
}

type Agent = AgentClient<Box<dyn AgentStream + Send + Unpin>>;

enum Credential<'a> {
    Password(&'a str),
    Key(Arc<russh::keys::PrivateKey>),
    Certificate(Arc<russh::keys::PrivateKey>, Box<Certificate>),
    Agent(Agent),
}

async fn credential(login: &Login) -> Result<Credential<'_>, Error> {
    match login {
        Login::Password(password) => Ok(Credential::Password(password)),
        Login::Key {
            key,
            passphrase,
            certificate,
        } => {
            let key = russh::keys::decode_secret_key(key, passphrase.as_deref())
                .map(Arc::new)
                .map_err(|error| Error::InvalidKey {
                    message: error.to_string(),
                })?;
            match certificate {
                None => Ok(Credential::Key(key)),
                Some(certificate) => Certificate::from_openssh(certificate)
                    .map(|certificate| Credential::Certificate(key, Box::new(certificate)))
                    .map_err(|error| Error::InvalidCertificate {
                        message: error.to_string(),
                    }),
            }
        }
        Login::Agent(socket) => agent(socket).await.map(Credential::Agent),
    }
}

async fn agent(socket: &Path) -> Result<Agent, Error> {
    #[cfg(unix)]
    let agent = AgentClient::connect_uds(socket)
        .await
        .map(AgentClient::dynamic)
        .map_err(|error| error.to_string());
    #[cfg(not(unix))]
    let agent = Err("Conveyance reaches an agent only by a Unix socket".to_owned());
    agent.map_err(|message| Error::Agent {
        message: format!("\"{}\": {message}", socket.display()),
    })
}

async fn log_in(
    ssh: &mut client::Handle<Checker>,
    user: &str,
    credential: Credential<'_>,
) -> Result<(), Error> {
    let login = match credential {
        Credential::Password(password) => return give(ssh, user, password).await,
        Credential::Agent(agent) => return offer(ssh, user, agent).await,
        Credential::Key(key) => {
            let hash = rsa_hash(ssh).await?;
            ssh.authenticate_publickey(user, PrivateKeyWithHashAlg::new(key, hash))
                .await
        }
        Credential::Certificate(key, certificate) => {
            let hash = sha_2(ssh).await?;
            let key = PrivateKeyWithHashAlg::new(key, hash);
            ssh.authenticate_openssh_cert(user, key, *certificate).await
        }
    };
    match login {
        Ok(AuthResult::Success) => Ok(()),
        Ok(AuthResult::Failure { .. }) => Err(Error::Refused),
        Err(error) => Err(unreachable(&error)),
    }
}

async fn rsa_hash(ssh: &client::Handle<Checker>) -> Result<Option<HashAlg>, Error> {
    let best = ssh
        .best_supported_rsa_hash()
        .await
        .map_err(|error| unreachable(&error))?;
    Ok(best.unwrap_or(Some(HashAlg::Sha256)))
}

async fn sha_2(ssh: &client::Handle<Checker>) -> Result<Option<HashAlg>, Error> {
    Ok(rsa_hash(ssh).await?.or(Some(HashAlg::Sha256)))
}

async fn give(ssh: &mut client::Handle<Checker>, user: &str, password: &str) -> Result<(), Error> {
    let login = ssh
        .authenticate_password(user, password)
        .await
        .map_err(|error| unreachable(&error))?;
    match login {
        AuthResult::Success => Ok(()),
        AuthResult::Failure {
            partial_success: true,
            ..
        } => Err(Error::AskedForMore),
        AuthResult::Failure {
            remaining_methods: methods,
            ..
        } if methods.contains(&MethodKind::KeyboardInteractive)
            && !methods.contains(&MethodKind::Password) =>
        {
            answer(ssh, user, password).await
        }
        AuthResult::Failure { .. } => Err(Error::Refused),
    }
}

const REQUESTS_OF_A_LOGIN: usize = 5;

async fn answer(
    ssh: &mut client::Handle<Checker>,
    user: &str,
    password: &str,
) -> Result<(), Error> {
    let mut unsent = Some(password);
    let mut reply = ssh
        .authenticate_keyboard_interactive_start(user, None::<String>)
        .await;
    for _ in 0..REQUESTS_OF_A_LOGIN {
        let prompts = match reply.map_err(|error| unreachable(&error))? {
            Reply::Success => return Ok(()),
            Reply::Failure { .. } => return Err(Error::Refused),
            Reply::InfoRequest { prompts, .. } => prompts,
        };
        let answers = match prompts.as_slice() {
            [] => Vec::new(),
            [prompt] if !prompt.echo => {
                vec![unsent.take().ok_or(Error::AskedForMore)?.to_owned()]
            }
            _ => return Err(Error::AskedForMore),
        };
        reply = ssh.authenticate_keyboard_interactive_respond(answers).await;
    }
    Err(Error::AskedForMore)
}

const KEYS_OF_A_LOGIN: usize = 6;

async fn offer(
    ssh: &mut client::Handle<Checker>,
    user: &str,
    mut agent: Agent,
) -> Result<(), Error> {
    if let Some(binding) = ssh.agent_session_binding() {
        agent.bind_session(binding, false).await.ok();
    }
    let keys = agent
        .request_identities()
        .await
        .map_err(|error| Error::Agent {
            message: error.to_string(),
        })?;
    let hash = sha_2(ssh).await?;
    let mut refused = match keys.len() {
        0 => Error::Agent {
            message: "it has no key".to_owned(),
        },
        1..=KEYS_OF_A_LOGIN => Error::Refused,
        count => Error::Agent {
            message: format!(
                "the server refused its first {KEYS_OF_A_LOGIN} keys, and Conveyance tries no \
                 more of its {count}"
            ),
        },
    };
    for key in keys.into_iter().take(KEYS_OF_A_LOGIN) {
        let login = match key {
            AgentIdentity::PublicKey { key, .. } => {
                ssh.authenticate_publickey_with(user, key, hash, &mut agent)
                    .await
            }
            AgentIdentity::Certificate { certificate, .. } => {
                ssh.authenticate_certificate_with(user, certificate, hash, &mut agent)
                    .await
            }
        };
        match login {
            Ok(AuthResult::Success) => return Ok(()),
            Ok(AuthResult::Failure { .. }) => {}
            Err(AgentAuthError::Key(error)) => {
                refused = Error::Agent {
                    message: error.to_string(),
                };
            }
            Err(AgentAuthError::Send(_)) => break,
        }
    }
    Err(refused)
}

fn unreachable(error: &dyn std::error::Error) -> Error {
    Error::Unreachable {
        message: error.to_string(),
    }
}

impl Connection {
    pub(crate) async fn open(&self, path: &str) -> Result<File, Error> {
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

pub(crate) struct File {
    pub(crate) modified: Option<u32>,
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
    expected: Vec<KeyData>,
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
        let same = self.expected.contains(key);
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

    #[cfg(unix)]
    use redhaven_conveyance_test_sftp::{AgentKey, SshAgent};
    use redhaven_conveyance_test_sftp::{
        PASSPHRASE, PASSWORD, RSA_CERTIFICATE, RSA_KEY, SftpServer, USER,
    };

    use super::*;

    const TEXT: &str = "id,name\n1,Ada\n2,Grace\n";

    const ONE: &str = "ssh-ed25519 \
                       AAAAC3NzaC1lZDI1NTE5AAAAIKrzzVGW00j30kgbwiV+SrWqmPVocysNHH8gAVw0QOl4";
    const TWO: &str = "ssh-ed25519 \
                       AAAAC3NzaC1lZDI1NTE5AAAAICVXtCtqOil8qfg9BOR/urAkxe9wOFhvQ8l99/GSUWKN";
    const RSA: &str = "ssh-rsa \
                       AAAAB3NzaC1yc2EAAAADAQABAAABgQCbgPIbVustXchnpKpLwmPCpE2KNZEp06RB7xUUaNQaJ6CLMqxzT/fnBN3mT0iUmKwAxBDMbYPpFlBBZdIIydzVUgQr7YqhvMmgVRWjmyTQd0nucsFHJMNog1g2Zv/+L8J1WikgqRcH6I81LQg2lAc7qmRLg0VnTPNLetgZI84sm4gfhukF8Db6D614y8jt3CrLwven5vyGt/S0beHG1rhlZOldtBtwJqAopxuILgeU27QU9jNfRw2qXTqgPS5zgGS6Nxddxh+sxsJBrKyQRY4aCB1z4S4S0K4ZqrBX4nv1cP38AA+tpP5qfG/W8adSgLMqv8YfW9k+4S0OoExbGQbmYZ/PIau9rM+N/GIhU5Xg0Wo3D4ChLnjLhb159Lwdbc9BqHwFk+9/4WNzk53VZlgATvlvPeUZZZXFU7FmtdtbsvPow+5Mk8v5edutMOVHkeL5FEjgM8EyUClPGCj6hnAItKqKEfSRY5WYF3Ys8ICNsWwZNWVtLXf/FeIbY0YoK90=";

    async fn served() -> (SftpServer, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("people.csv"), TEXT).unwrap();
        (SftpServer::serve(root.path()).await, root)
    }

    fn server(served: &SftpServer, login: Login) -> Server {
        Server {
            host: "127.0.0.1".to_owned(),
            port: served.port,
            host_key: HostKey::Key(served.host_key.clone()),
            user: USER.to_owned(),
            login,
        }
    }

    fn known(served: &SftpServer, root: &tempfile::TempDir, line: &str) -> Server {
        let file = root.path().join("known_hosts");
        std::fs::write(&file, line).unwrap();
        let mut known = server(served, password());
        known.host_key = HostKey::KnownHosts(file);
        known
    }

    fn data(key: &str) -> KeyData {
        PublicKey::from_openssh(key).unwrap().into()
    }

    fn certified(served: &SftpServer, certificate: &str) -> Login {
        Login::Key {
            key: served.other_key.clone(),
            passphrase: None,
            certificate: Some(certificate.to_owned()),
        }
    }

    #[cfg(unix)]
    fn agent_key(key: &str) -> AgentKey {
        AgentKey {
            key: key.to_owned(),
            certificate: None,
            declines: false,
        }
    }

    #[cfg(unix)]
    async fn logged_in_by_agent(
        served: &SftpServer,
        root: &tempfile::TempDir,
        keys: Vec<AgentKey>,
    ) -> Result<Connection, Error> {
        let agent = SshAgent::serve(root.path(), keys);
        connect(&server(served, Login::Agent(agent.socket.clone()))).await
    }

    #[cfg(unix)]
    fn offers(served: &SftpServer) -> usize {
        served
            .logins()
            .iter()
            .filter(|login| login.starts_with("key "))
            .count()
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
            certificate: None,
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
            certificate: None,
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
            certificate: None,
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
        wrong.host_key = HostKey::Key(other.host_key.clone());

        let error = connect(&wrong).await.unwrap_err();

        assert!(
            matches!(&error, Error::OtherHostKey { presented } if *presented == served.host_key),
            "{error:?}"
        );
        assert_eq!(served.logins(), [""; 0]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_shows_the_host_key_that_the_source_expects_when_it_has_several() {
        let (served, _root) = served().await;
        let mut second = server(&served, password());
        second.host_key = HostKey::Key(served.second_host_key.clone());

        connect(&second).await.unwrap();
    }

    #[test]
    fn an_rsa_host_key_signs_with_sha_2_only_to_go_first() {
        let rsa = |hash| Algorithm::Rsa { hash };
        let algorithms = [rsa(Some(HashAlg::Sha512)), rsa(None), Algorithm::Ed25519];

        let signed = |key: &str| {
            algorithms
                .each_ref()
                .map(|algorithm| signs(&data(key), algorithm))
        };

        assert_eq!(signed(RSA), [true, false, false]);
        assert_eq!(signed(ONE), [false, false, true]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_with_a_key_in_the_known_hosts_file_is_known() {
        let (served, root) = served().await;
        for key in [&served.host_key, &served.second_host_key] {
            let line = format!("[127.0.0.1]:{} {key}\n", served.port);

            connect(&known(&served, &root, &line)).await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_with_another_key_than_the_known_hosts_file_is_refused_before_the_login() {
        let (served, root) = served().await;
        let name = format!("[127.0.0.1]:{}", served.port);
        let other = format!("{name} {ONE}\n");
        let revoked = format!("{other}{name} {0}\n@revoked * {0}\n", served.host_key);

        for line in [other, revoked] {
            let error = connect(&known(&served, &root, &line)).await.unwrap_err();

            assert!(
                matches!(&error, Error::OtherHostKey { presented } if *presented == served.host_key),
                "{error:?}"
            );
        }
        assert_eq!(served.logins(), [""; 0]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_known_hosts_file_stops_the_connection() {
        let (served, root) = served().await;
        let mut unknown = server(&served, password());
        unknown.host_key = HostKey::KnownHosts(root.path().join("missing"));

        let error = connect(&unknown).await.unwrap_err();

        assert!(
            matches!(error, Error::InvalidKnownHosts { .. }),
            "{error:?}"
        );
    }

    #[test]
    fn a_line_of_a_known_hosts_file_names_its_hosts_as_openssh_writes_them() {
        let hashed = "|1|Ms68gHol1bAfSUnOvJnWBCzlnFs=|bosiwPHpYg0joOJonnhL3rkRJSk=";
        let hashed_with_port = "|1|DLgANT+rtbbG99D01nE4pTRvvas=|o1SrICSTv6cASt3FhB9a3NZmhrk=";
        let cases = [
            ("sftp.example.com", 22, true),
            ("SFTP.example.com", 22, true),
            ("192.0.2.1,sftp.example.com", 22, true),
            ("*.example.com", 22, true),
            ("*", 22, true),
            ("sftp*", 22, true),
            ("sftp.example.com*", 22, true),
            ("sftp.example.co?", 22, true),
            (hashed, 22, true),
            ("[sftp.example.com]:2222", 2222, true),
            ("[*.example.com]:2222", 2222, true),
            (hashed_with_port, 2222, true),
            ("sftp.example.com", 2222, false),
            (hashed, 2222, false),
            ("[sftp.example.com]:2222", 22, false),
            (hashed_with_port, 22, false),
            ("example.com", 22, false),
            ("sftp.example.com.example.org", 22, false),
            ("sftp.example.com?", 22, false),
            ("*.example.org", 22, false),
            ("*.example.com,!sftp.example.com", 22, false),
            ("!sftp.example.com", 22, false),
            ("#,sftp.example.com", 22, false),
        ];

        for (hosts, port, named) in cases {
            let known = known_keys(&format!("{hosts} {ONE}"), "Sftp.Example.com", port);

            match known {
                Ok(keys) => assert_eq!((keys, named), (vec![data(ONE)], true), "{hosts} {port}"),
                Err(Error::UnknownHost { .. }) => assert!(!named, "{hosts} {port}"),
                Err(error) => panic!("{hosts} {port}: {error:?}"),
            }
        }
    }

    #[test]
    fn a_host_has_each_key_of_its_lines_in_the_known_hosts_file_that_no_line_revokes() {
        let lines = format!(
            "# The servers of the partners.\n\n@revoked * {TWO}\nsftp.example.com {ONE} a comment\n\
             sftp.example.com {TWO}\nsftp.example.com ssh-new AAAA\n  sftp.example.com\t{RSA}\n\
             www.example.com {TWO}\n@cert-authority *.example.com {TWO}\n"
        );

        let keys = known_keys(&lines, "sftp.example.com", 22).unwrap();

        assert_eq!(keys, [data(ONE), data(RSA)]);
    }

    #[test]
    fn a_host_with_only_a_revoked_key_or_a_certificate_authority_is_unknown() {
        for lines in [
            String::new(),
            format!("sftp.example.com {ONE}\n@revoked sftp.example.com {ONE}\n"),
            format!("@cert-authority sftp.example.com {ONE}\n"),
        ] {
            let error = known_keys(&lines, "sftp.example.com", 2222).unwrap_err();
            assert!(
                matches!(&error, Error::UnknownHost { name } if name == "[sftp.example.com]:2222"),
                "{lines}{error:?}"
            );

            let error = known_keys(&lines, "sftp.example.com", 22).unwrap_err();
            assert!(
                matches!(&error, Error::UnknownHost { name } if name == "sftp.example.com"),
                "{lines}{error:?}"
            );
        }
    }

    #[test]
    fn a_line_that_revokes_a_key_that_nobody_can_read_stops_the_connection() {
        let lines = format!("sftp.example.com {ONE}\n@revoked * ssh-ed25519 AAAA\n");

        let error = known_keys(&lines, "sftp.example.com", 22).unwrap_err();

        assert!(
            matches!(&error, Error::InvalidKnownHosts { message } if message.starts_with("its @revoked line 2 ")),
            "{error:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_host_key_that_is_no_public_key_is_refused_before_the_connection() {
        let mut wrong = server(&served().await.0, password());
        wrong.host_key = HostKey::Key("ssh-ed25519 not-a-key".to_owned());

        let error = connect(&wrong).await.unwrap_err();

        assert!(matches!(error, Error::InvalidHostKey { .. }), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_wrong_password_is_refused() {
        let (served, _root) = served().await;
        let login = Login::Password("wrong".to_owned());

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::Refused), "{error:?}");
        assert_eq!(served.logins(), ["password"], "a password is tried once");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_password_answers_the_hidden_prompt_of_a_server_without_the_password_method() {
        let (served, _root) = served().await;
        served.ask(&[&[], &[("Password: ", false)], &[]]);

        connect(&server(&served, password())).await.unwrap();

        let answered = format!("answer {PASSWORD}");
        assert_eq!(
            served.logins(),
            ["password", "keyboard-interactive", &answered]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_wrong_password_is_refused_as_an_answer() {
        let (served, _root) = served().await;
        served.ask(&[&[("Password: ", false)]]);
        let login = Login::Password("wrong".to_owned());

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::Refused), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_password_answers_no_prompt_that_shows_it_or_asks_for_more() {
        type Requests = &'static [&'static [(&'static str, bool)]];
        let answered = format!("answer {PASSWORD}");
        let shown: Requests = &[&[("Password: ", true)]];
        let two_at_once: Requests = &[&[("Password: ", false), ("Code: ", false)]];
        let two_in_turn: Requests = &[&[("Password: ", false)], &[("Code: ", false)]];
        let endless: Requests = &[&[] as &[(&str, bool)]; 50];
        for (requests, sent) in [
            (shown, vec![]),
            (two_at_once, vec![]),
            (two_in_turn, vec![answered]),
            (endless, vec![]),
        ] {
            let (served, _root) = served().await;
            served.ask(requests);

            let error = connect(&server(&served, password())).await.unwrap_err();

            assert!(matches!(error, Error::AskedForMore), "{error:?}");
            assert_eq!(served.logins()[2..], sent, "{requests:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_that_took_the_password_and_asks_for_more_gets_no_answer() {
        let (served, _root) = served().await;
        served.ask_after_the_password(&[&[("One-time code: ", false)]]);

        let error = connect(&server(&served, password())).await.unwrap_err();

        assert!(matches!(error, Error::AskedForMore), "{error:?}");
        assert_eq!(served.logins(), ["password"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_logs_in_with_the_certificate_of_a_private_key() {
        let (served, _root) = served().await;

        connect(&server(&served, certified(&served, &served.certificate)))
            .await
            .unwrap();

        assert_eq!(served.logins().last().unwrap(), "certificate");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_certificate_of_an_authority_that_the_server_does_not_know_is_refused() {
        let (served, _root) = served().await;
        let login = certified(&served, &served.other_certificate);

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(matches!(error, Error::Refused), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_certificate_that_is_none_is_refused_before_the_connection() {
        let (served, _root) = served().await;
        let login = certified(&served, &served.host_key);

        let error = connect(&server(&served, login)).await.unwrap_err();

        assert!(
            matches!(error, Error::InvalidCertificate { .. }),
            "{error:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_logs_in_with_the_first_key_of_an_agent_that_the_server_lets_in() {
        let (served, root) = served().await;
        let keys = [&served.other_key, &served.key, &served.other_key].map(|key| agent_key(key));

        logged_in_by_agent(&served, &root, keys.into())
            .await
            .unwrap();

        assert_eq!(offers(&served), 2, "{:?}", served.logins());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_logs_in_with_a_certificate_of_an_agent_after_a_key_that_it_declines() {
        let (served, root) = served().await;
        let mut declined = agent_key(&served.key);
        declined.declines = true;
        let mut certified = agent_key(&served.other_key);
        certified.certificate = Some(served.certificate.clone());

        logged_in_by_agent(&served, &root, vec![declined, certified])
            .await
            .unwrap();

        assert_eq!(served.logins().last().unwrap(), "certificate");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn an_rsa_key_signs_with_sha_1_only_without_a_certificate_or_an_agent_on_an_old_server() {
        let root = tempfile::tempdir().unwrap();
        let agent = SshAgent::serve(root.path(), vec![agent_key(RSA_KEY)]);
        let key = |certificate| Login::Key {
            key: RSA_KEY.to_owned(),
            passphrase: None,
            certificate,
        };
        let new = SftpServer::serve(root.path()).await;
        let old = SftpServer::serve_with_sha_1(root.path()).await;

        for served in [&new, &old] {
            for login in [
                key(None),
                key(Some(RSA_CERTIFICATE.to_owned())),
                Login::Agent(agent.socket.clone()),
            ] {
                connect(&server(served, login)).await.unwrap_err();
            }
        }

        let signed = |served: &SftpServer| {
            let mut logins = served.logins();
            logins.retain(|login| login.starts_with("key "));
            logins
        };
        assert_eq!(signed(&new), ["key rsa-sha2-512"; 3]);
        assert_eq!(
            signed(&old),
            ["key ssh-rsa", "key rsa-sha2-256", "key rsa-sha2-256"]
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_login_tries_six_keys_of_an_agent() {
        let (served, root) = served().await;
        let other = || agent_key(&served.other_key);
        let mut keys: Vec<_> = std::iter::repeat_with(other).take(6).collect();

        let six = logged_in_by_agent(&served, &root, keys).await.unwrap_err();

        assert!(matches!(six, Error::Refused), "{six:?}");
        assert_eq!(offers(&served), 6);

        let (served, root) = self::served().await;
        keys = std::iter::repeat_with(other).take(6).collect();
        keys.push(agent_key(&served.key));

        let seven = logged_in_by_agent(&served, &root, keys).await.unwrap_err();

        assert!(
            matches!(&seven, Error::Agent { message } if message.ends_with("no more of its 7")),
            "{seven:?}"
        );
        assert_eq!(offers(&served), 6);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn an_agent_that_gives_no_login_says_why() {
        let (served, root) = served().await;
        let mut declined = agent_key(&served.key);
        declined.declines = true;

        let missing = Login::Agent(root.path().join("missing.sock"));
        let missing = connect(&server(&served, missing)).await.unwrap_err();
        assert_eq!(served.logins(), [""; 0]);
        let empty = logged_in_by_agent(&served, &root, Vec::new())
            .await
            .unwrap_err();
        std::fs::remove_file(root.path().join("agent.sock")).unwrap();
        let declined = logged_in_by_agent(&served, &root, vec![declined])
            .await
            .unwrap_err();

        for (error, why) in [
            (missing, "missing.sock\": "),
            (empty, "it has no key"),
            (declined, "Agent failure"),
        ] {
            assert!(
                matches!(&error, Error::Agent { message } if message.contains(why)),
                "{error:?}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_key_that_the_server_does_not_know_is_refused() {
        let (served, _root) = served().await;
        let login = Login::Key {
            key: served.other_key.clone(),
            passphrase: None,
            certificate: None,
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
            certificate: None,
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
            host_key: HostKey::Key(served().await.0.host_key.clone()),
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
                certificate: Some("certificate".to_owned()),
            }
        );
        let agent = format!("{:?}", Login::Agent("agent.sock".into()));

        assert_eq!(
            [password, key, agent],
            ["Password(..)", "Key(..)", "Agent(..)"]
        );
    }
}
