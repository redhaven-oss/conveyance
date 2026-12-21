//! An SFTP server in the test's own process, for the tests of the SFTP source. Never published.
//!
//! It serves the files of a directory, to read only, to the user [`USER`], who logs in with the
//! password [`PASSWORD`] or with the server's [`key`](SftpServer::key). A test changes a file in
//! the directory, and the next read sees the change. The server counts the bytes that it sent of
//! the files.

#![expect(
    clippy::unused_async_trait_impl,
    reason = "the handlers of russh and russh-sftp are async traits, and most of this server's \
              answers need no wait"
)]

use std::collections::HashMap;
use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use russh::keys::ssh_key::LineEnding;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{Auth, ChannelOpenHandle, Msg, Session, VerifiedPublicKey};
use russh::{Channel, ChannelId};
use russh_sftp::protocol::{
    Attrs, Data, FileAttributes, Handle, OpenFlags, SftpHandle, SftpString, Status, StatusCode,
};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// The user that the server lets in.
pub const USER: &str = "imports";

/// The password of [`USER`].
pub const PASSWORD: &str = "correct horse battery staple";

/// The passphrase of the server's [`encrypted_key`](SftpServer::encrypted_key).
pub const PASSPHRASE: &str = "tr0ub4dor&3";

/// A running server. Dropping it stops it from taking new connections.
pub struct SftpServer {
    /// The port on 127.0.0.1.
    pub port: u16,
    /// The server's host key, as an OpenSSH public key.
    pub host_key: String,
    /// A private key of [`USER`], in the OpenSSH format.
    pub key: String,
    /// The same private key, encrypted with [`PASSPHRASE`], in the OpenSSH format.
    pub encrypted_key: String,
    /// A private key that the server doesn't let in, in the OpenSSH format.
    pub other_key: String,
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
        let host = random_key();
        let user = random_key();
        let other = random_key();
        let config = Arc::new(russh::server::Config {
            keys: vec![host.clone()],
            auth_rejection_time: Duration::ZERO,
            auth_rejection_time_initial: Some(Duration::ZERO),
            ..russh::server::Config::default()
        });
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the server listens on a port of 127.0.0.1");
        let port = listener
            .local_addr()
            .expect("the listener has an address")
            .port();
        let refusing = Arc::new(AtomicBool::new(false));
        let sent = Arc::new(AtomicU64::new(0));
        let shared = Arc::new(Shared {
            root: root.into(),
            user: user.public_key().clone(),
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
            host_key: host
                .public_key()
                .to_openssh()
                .expect("a public key has an OpenSSH form"),
            key: openssh(&user),
            encrypted_key: openssh(
                &user
                    .encrypt(&mut rand::rng(), PASSPHRASE)
                    .expect("a key is encrypted with its passphrase"),
            ),
            other_key: openssh(&other),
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

/// The connections of the server: the handle of each session, and the task that runs it.
#[derive(Default)]
struct Connections {
    handles: Vec<russh::server::Handle>,
    tasks: Vec<JoinHandle<()>>,
}

struct Shared {
    root: PathBuf,
    user: PublicKey,
    refusing: Arc<AtomicBool>,
    sent: Arc<AtomicU64>,
}

impl Shared {
    fn refusing(&self) -> bool {
        self.refusing.load(Ordering::SeqCst)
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
}

impl russh::server::Handler for Ssh {
    type Error = russh::Error;

    async fn auth_password(&mut self, user: &str, password: &str) -> Result<Auth, Self::Error> {
        Ok(if user == USER && password == PASSWORD {
            Auth::Accept
        } else {
            Auth::reject()
        })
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
