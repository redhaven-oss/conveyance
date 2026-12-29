//! An SFTP server in the test's own process, for the tests of the SFTP source. Never published.
//!
//! It serves the files of a directory, to read only, to the user [`USER`], who logs in with the
//! password [`PASSWORD`], with the server's [`key`](SftpServer::key), or with its
//! [`certificate`](SftpServer::certificate). A server that [asks](SftpServer::ask) takes the
//! password by a keyboard-interactive login. A test changes a file in the directory, and the next
//! read sees the change. The server counts the bytes that it sent of the files, and keeps what
//! each login sent. On Unix, [`SshAgent`] is an SSH agent for the logins.

#![expect(
    clippy::unused_async_trait_impl,
    reason = "the handlers of russh and russh-sftp are async traits, and most of this server's \
              answers need no wait"
)]

#[cfg(unix)]
mod agent;

use std::collections::HashMap;
use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use russh::keys::ssh_key::certificate::{Builder, CertType};
use russh::keys::ssh_key::{Cipher, Kdf, LineEnding};
use russh::keys::{Algorithm, Certificate, EcdsaCurve, PrivateKey, PublicKey};
use russh::server::{
    Auth, ChannelOpenHandle, Msg, PublicKeyOffer, Response, Session, VerifiedPublicKey,
};
use russh::{Channel, ChannelId, MethodKind, MethodSet, Preferred};
use russh_sftp::protocol::{
    Attrs, Data, FileAttributes, Handle, OpenFlags, SftpHandle, SftpString, Status, StatusCode,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

#[cfg(unix)]
pub use self::agent::{AgentKey, SshAgent};

/// The user that the server lets in.
pub const USER: &str = "imports";

/// The password of [`USER`].
pub const PASSWORD: &str = "correct horse battery staple";

/// The passphrase of the server's [`encrypted_key`](SftpServer::encrypted_key).
pub const PASSPHRASE: &str = "tr0ub4dor&3";

/// An RSA private key that no server lets in, in the OpenSSH format. It is a constant, since a new
/// one takes seconds to make.
pub const RSA_KEY: &str = include_str!("rsa.key");

/// A user certificate of the [`RSA_KEY`], from an authority that no server knows.
pub const RSA_CERTIFICATE: &str = include_str!("rsa-cert.pub");

/// A running server. Dropping it stops it from taking new connections.
pub struct SftpServer {
    /// The port on 127.0.0.1.
    pub port: u16,
    /// The server's host key, as an OpenSSH public key.
    pub host_key: String,
    /// The server's second host key, an ECDSA key, as an OpenSSH public key.
    pub second_host_key: String,
    /// A private key of [`USER`], in the OpenSSH format.
    pub key: String,
    /// The same private key, encrypted with [`PASSPHRASE`], in the OpenSSH format.
    pub encrypted_key: String,
    /// A private key that the server doesn't let in, in the OpenSSH format.
    pub other_key: String,
    /// The [`other_key`](Self::other_key), encrypted with [`PASSPHRASE`], in the OpenSSH format.
    pub other_encrypted_key: String,
    /// A user certificate of the [`other_key`](Self::other_key), which lets [`USER`] in.
    pub certificate: String,
    /// A user certificate of the [`other_key`](Self::other_key) from an authority that the server
    /// doesn't know.
    pub other_certificate: String,
    asking: Arc<Mutex<Option<Asking>>>,
    logins: Arc<Mutex<Vec<String>>>,
    refusing: Arc<AtomicBool>,
    sent: Arc<AtomicU64>,
    connections: Arc<Mutex<Connections>>,
    accept: JoinHandle<()>,
}

impl SftpServer {
    /// Serves the files of `root`.
    ///
    /// # Panics
    ///
    /// When the server can't make its keys, or can't listen on a port of 127.0.0.1.
    pub async fn serve(root: impl Into<PathBuf>) -> Self {
        Self::start(root.into(), Preferred::DEFAULT).await
    }

    /// As [`serve`](Self::serve), for an old server that takes an RSA signature only with SHA-1.
    ///
    /// # Panics
    ///
    /// As [`serve`](Self::serve).
    pub async fn serve_with_sha_1(root: impl Into<PathBuf>) -> Self {
        let preferred = Preferred {
            key: vec![Algorithm::Ed25519, Algorithm::Rsa { hash: None }].into(),
            ..Preferred::DEFAULT
        };
        Self::start(root.into(), preferred).await
    }

    async fn start(root: PathBuf, preferred: Preferred) -> Self {
        let host = random_key();
        let second_host = PrivateKey::random(
            &mut rand::rng(),
            Algorithm::Ecdsa {
                curve: EcdsaCurve::NistP256,
            },
        )
        .expect("an ECDSA key is random");
        let user = random_key();
        let other = random_key();
        let authority = random_key();
        let mut config = russh::server::Config::default();
        config.keys = vec![host.clone(), second_host.clone()];
        config.preferred = preferred;
        config.auth_rejection_time = Duration::ZERO;
        config.auth_rejection_time_initial = Some(Duration::ZERO);
        let config = Arc::new(config);
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the server listens on a port of 127.0.0.1");
        let port = listener
            .local_addr()
            .expect("the listener has an address")
            .port();
        let asking = Arc::default();
        let logins = Arc::default();
        let refusing = Arc::new(AtomicBool::new(false));
        let sent = Arc::new(AtomicU64::new(0));
        let shared = Arc::new(Shared {
            root,
            user: user.public_key().clone(),
            authority: authority.public_key().clone(),
            asking: Arc::clone(&asking),
            logins: Arc::clone(&logins),
            refusing: Arc::clone(&refusing),
            sent: Arc::clone(&sent),
        });
        let connections = Arc::new(Mutex::new(Connections::default()));
        let accepted = Arc::clone(&connections);
        #[expect(
            clippy::disallowed_methods,
            reason = "the server needs no tenant: it serves files to the test"
        )]
        let accept = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let handler = Ssh {
                    shared: Arc::clone(&shared),
                    channels: HashMap::new(),
                    asked: 0,
                    answers: Vec::new(),
                };
                let config = Arc::clone(&config);
                let running = Arc::clone(&accepted);
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the server needs no tenant: it serves files to the test"
                )]
                let task = tokio::spawn(async move {
                    if let Ok(session) = russh::server::run_stream(config, socket, handler).await {
                        if let Ok(mut running) = running.lock() {
                            running.handles.push(session.handle());
                        }
                        session.await.ok();
                    }
                });
                if let Ok(mut accepted) = accepted.lock() {
                    accepted.tasks.push(task);
                }
            }
        });

        Self {
            port,
            host_key: public(host.public_key()),
            second_host_key: public(second_host.public_key()),
            key: openssh(&user),
            encrypted_key: encrypted(&user),
            other_key: openssh(&other),
            other_encrypted_key: encrypted(&other),
            certificate: certificate(&other, &authority),
            other_certificate: certificate(&other, &random_key()),
            asking,
            logins,
            refusing,
            sent,
            connections,
            accept,
        }
    }

    /// Drops each connection that the server has, as a server that restarts does, and returns
    /// once each has ended. The server takes new connections.
    pub async fn disconnect(&self) {
        let Connections { handles, tasks } = self
            .connections
            .lock()
            .map_or_default(|mut connections| std::mem::take(&mut *connections));
        for handle in handles {
            handle
                .disconnect(
                    russh::Disconnect::ByApplication,
                    "the server restarts".to_owned(),
                    String::new(),
                )
                .await
                .ok();
        }
        for task in tasks {
            task.await.ok();
        }
    }

    /// From now on, the server refuses the password method, and asks `requests` by a
    /// keyboard-interactive login, one after the other. Each is the prompts of one request, with
    /// whether the user sees the answer. The answers let [`USER`] in when they are the
    /// [`PASSWORD`], once.
    pub fn ask(&self, requests: &[&[(&'static str, bool)]]) {
        self.set_asking(requests, false);
    }

    /// As [`ask`](Self::ask), for a server that takes the password by the password method first.
    pub fn ask_after_the_password(&self, requests: &[&[(&'static str, bool)]]) {
        self.set_asking(requests, true);
    }

    fn set_asking(&self, requests: &[&[(&'static str, bool)]], after_the_password: bool) {
        if let Ok(mut asking) = self.asking.lock() {
            *asking = Some(Asking {
                requests: requests.iter().map(|prompts| prompts.to_vec()).collect(),
                after_the_password,
            });
        }
    }

    /// What each login sent, in order: `password`, `keyboard-interactive`, `answer` and the
    /// answer, `key` and the algorithm of its signature, or `certificate`.
    #[must_use]
    pub fn logins(&self) -> Vec<String> {
        self.logins.lock().map_or_default(|logins| logins.clone())
    }

    /// While `refusing`, the server fails each open and each read of a file, as a server that
    /// lost its disk does.
    pub fn refuse(&self, refusing: bool) {
        self.refusing.store(refusing, Ordering::SeqCst);
    }

    /// The bytes of files that the server sent since it started.
    #[must_use]
    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::SeqCst)
    }
}

impl Drop for SftpServer {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

fn random_key() -> PrivateKey {
    PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("an Ed25519 key is random")
}

fn openssh(key: &PrivateKey) -> String {
    key.to_openssh(LineEnding::LF)
        .expect("a private key has an OpenSSH form")
        .to_string()
}

/// The key, encrypted with one round of bcrypt instead of 32. Each server encrypts two keys as it
/// starts, which took more than a second of each test.
fn encrypted(key: &PrivateKey) -> String {
    let kdf = Kdf::Bcrypt {
        salt: vec![7; 16],
        rounds: 1,
    };
    openssh(
        &key.encrypt_with(Cipher::Aes256Ctr, kdf, 7, PASSPHRASE)
            .expect("a key is encrypted with its passphrase"),
    )
}

fn public(key: &PublicKey) -> String {
    key.to_openssh().expect("a public key has an OpenSSH form")
}

fn certificate(key: &PrivateKey, authority: &PrivateKey) -> String {
    let mut builder =
        Builder::new_with_random_nonce(&mut rand::rng(), key.public_key(), 0, u64::MAX >> 1)
            .expect("the certificate is valid at each time");
    builder
        .cert_type(CertType::User)
        .and_then(|builder| builder.key_id("the certificate of the tests"))
        .and_then(|builder| builder.valid_principal(USER))
        .expect("the certificate has each field once");
    builder
        .sign(authority)
        .and_then(|certificate| certificate.to_openssh())
        .expect("the authority signs the certificate")
}

/// The requests of a keyboard-interactive login.
#[derive(Clone)]
struct Asking {
    requests: Vec<Vec<(&'static str, bool)>>,
    after_the_password: bool,
}

/// The connections of the server: the handle of each session, and the task that runs it.
#[derive(Default)]
struct Connections {
    handles: Vec<russh::server::Handle>,
    tasks: Vec<JoinHandle<()>>,
}

struct Shared {
    root: PathBuf,
    user: PublicKey,
    authority: PublicKey,
    asking: Arc<Mutex<Option<Asking>>>,
    logins: Arc<Mutex<Vec<String>>>,
    refusing: Arc<AtomicBool>,
    sent: Arc<AtomicU64>,
}

impl Shared {
    fn refusing(&self) -> bool {
        self.refusing.load(Ordering::SeqCst)
    }

    fn asking(&self) -> Option<Asking> {
        self.asking.lock().ok().and_then(|asking| asking.clone())
    }

    fn login(&self, login: String) {
        if let Ok(mut logins) = self.logins.lock() {
            logins.push(login);
        }
    }

    fn path(&self, name: &[u8]) -> Option<PathBuf> {
        let name = std::str::from_utf8(name).ok()?;
        let relative = Path::new(name.trim_start_matches('/'));
        relative
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
            .then(|| self.root.join(relative))
    }
}

struct Ssh {
    shared: Arc<Shared>,
    channels: HashMap<ChannelId, Channel<Msg>>,
    asked: usize,
    answers: Vec<String>,
}

fn refused(partial_success: bool, methods: &[MethodKind]) -> Auth {
    Auth::Reject {
        proceed_with_methods: Some(MethodSet::from(methods)),
        partial_success,
    }
}

impl russh::server::Handler for Ssh {
    type Error = russh::Error;

    async fn auth_password(&mut self, user: &str, password: &str) -> Result<Auth, Self::Error> {
        self.shared.login("password".to_owned());
        let right = user == USER && password == PASSWORD;
        Ok(match self.shared.asking() {
            None if right => Auth::Accept,
            None => refused(
                false,
                &[
                    MethodKind::PublicKey,
                    MethodKind::Password,
                    MethodKind::KeyboardInteractive,
                ],
            ),
            Some(asking) => refused(
                right && asking.after_the_password,
                &[MethodKind::PublicKey, MethodKind::KeyboardInteractive],
            ),
        })
    }

    async fn auth_keyboard_interactive<'a>(
        &'a mut self,
        user: &str,
        _submethods: &str,
        response: Option<Response<'a>>,
    ) -> Result<Auth, Self::Error> {
        match response {
            None => self.shared.login("keyboard-interactive".to_owned()),
            Some(answers) => {
                for answer in answers {
                    let answer = String::from_utf8_lossy(&answer).into_owned();
                    self.shared.login(format!("answer {answer}"));
                    self.answers.push(answer);
                }
            }
        }
        let Some(asking) = self.shared.asking() else {
            return Ok(Auth::reject());
        };
        let prompts = asking.requests.get(self.asked);
        self.asked += 1;
        Ok(match prompts {
            Some(prompts) => Auth::Partial {
                name: "".into(),
                instructions: "".into(),
                prompts: prompts
                    .iter()
                    .map(|(prompt, shown)| ((*prompt).into(), *shown))
                    .collect(),
            },
            None if user == USER && self.answers == [PASSWORD] => Auth::Accept,
            None => Auth::reject(),
        })
    }

    async fn auth_publickey_offered(
        &mut self,
        _user: &str,
        offer: PublicKeyOffer<'_>,
    ) -> Result<Auth, Self::Error> {
        self.shared.login(format!("key {}", offer.algorithm));
        Ok(Auth::Accept)
    }

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<Auth, Self::Error> {
        Ok(
            if user == USER && key.public_key.key_data() == self.shared.user.key_data() {
                Auth::Accept
            } else {
                Auth::reject()
            },
        )
    }

    async fn auth_openssh_certificate(
        &mut self,
        user: &str,
        certificate: &Certificate,
    ) -> Result<Auth, Self::Error> {
        self.shared.login("certificate".to_owned());
        let known = certificate.signature_key() == self.shared.authority.key_data();
        let named = certificate
            .valid_principals()
            .iter()
            .any(|principal| principal == user);
        Ok(if known && named {
            Auth::Accept
        } else {
            Auth::reject()
        })
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.channels.insert(channel.id(), channel);
        reply.accept().await;
        Ok(())
    }

    async fn channel_eof(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.close(channel)
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        match self.channels.remove(&channel) {
            Some(open) if name == "sftp" => {
                session.channel_success(channel)?;
                let files = Files {
                    shared: Arc::clone(&self.shared),
                    open: HashMap::new(),
                    next: 0,
                };
                russh_sftp::server::run(open.into_stream(), files).await;
            }
            _ => session.channel_failure(channel)?,
        }
        Ok(())
    }
}

struct Files {
    shared: Arc<Shared>,
    open: HashMap<Vec<u8>, PathBuf>,
    next: u64,
}

impl Files {
    fn opened(&self, handle: &SftpHandle) -> Result<&PathBuf, StatusCode> {
        if self.shared.refusing() {
            return Err(StatusCode::Failure);
        }
        self.open.get(handle.as_bytes()).ok_or(StatusCode::Failure)
    }
}

fn attributes(id: u32, path: &Path) -> Result<Attrs, StatusCode> {
    let metadata = std::fs::metadata(path).map_err(|_| StatusCode::NoSuchFile)?;
    Ok(Attrs {
        id,
        attrs: FileAttributes::from(&metadata),
    })
}

impl russh_sftp::server::Handler for Files {
    type Error = StatusCode;

    fn unimplemented(&self) -> Self::Error {
        StatusCode::OpUnsupported
    }

    async fn open(
        &mut self,
        id: u32,
        filename: SftpString,
        pflags: OpenFlags,
        _attrs: FileAttributes,
    ) -> Result<Handle, Self::Error> {
        if self.shared.refusing() {
            return Err(StatusCode::Failure);
        }
        if pflags.bits() != OpenFlags::READ.bits() {
            return Err(StatusCode::PermissionDenied);
        }
        let path = self
            .shared
            .path(filename.as_bytes())
            .filter(|path| path.is_file())
            .ok_or(StatusCode::NoSuchFile)?;
        self.next += 1;
        let handle = self.next.to_string();
        self.open.insert(handle.clone().into_bytes(), path);
        Ok(Handle {
            id,
            handle: SftpString::from(handle).into(),
        })
    }

    async fn read(
        &mut self,
        id: u32,
        handle: SftpHandle,
        offset: u64,
        len: u32,
    ) -> Result<Data, Self::Error> {
        let path = self.opened(&handle)?;
        let mut file = std::fs::File::open(path).map_err(|_| StatusCode::NoSuchFile)?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|_| StatusCode::Failure)?;
        let mut data = Vec::new();
        file.take(u64::from(len))
            .read_to_end(&mut data)
            .map_err(|_| StatusCode::Failure)?;
        if data.is_empty() {
            return Err(StatusCode::Eof);
        }
        self.shared
            .sent
            .fetch_add(data.len() as u64, Ordering::SeqCst);
        Ok(Data { id, data })
    }

    async fn fstat(&mut self, id: u32, handle: SftpHandle) -> Result<Attrs, Self::Error> {
        let path = self.opened(&handle)?;
        attributes(id, path)
    }

    async fn stat(&mut self, id: u32, path: SftpString) -> Result<Attrs, Self::Error> {
        let path = self
            .shared
            .path(path.as_bytes())
            .ok_or(StatusCode::NoSuchFile)?;
        attributes(id, &path)
    }

    async fn close(&mut self, id: u32, handle: SftpHandle) -> Result<Status, Self::Error> {
        self.open.remove(handle.as_bytes());
        Ok(Status {
            id,
            status_code: StatusCode::Ok,
            error_message: "Ok".to_owned(),
            language_tag: "en-US".to_owned(),
        })
    }
}
