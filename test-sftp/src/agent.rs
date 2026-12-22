//! An SSH agent in the test's own process.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use russh::keys::ssh_encoding::{Decode as _, Decoder, Encode as _};
use russh::keys::ssh_key::Signature;
use russh::keys::{Certificate, PrivateKey, signature::Signer as _};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;

const FAILURE: u8 = 5;
const SUCCESS: u8 = 6;
const REQUEST_IDENTITIES: u8 = 11;
const IDENTITIES_ANSWER: u8 = 12;
const SIGN_REQUEST: u8 = 13;
const SIGN_RESPONSE: u8 = 14;
const EXTENSION: u8 = 27;

/// A key of an [`SshAgent`].
pub struct AgentKey {
    /// The private key, in the OpenSSH format.
    pub key: String,
    /// The certificate that the agent offers for the key, in place of its public key.
    pub certificate: Option<String>,
    /// Whether the agent declines to sign with the key, as one that asks its user first does.
    pub declines: bool,
}

/// A running agent. As OpenSSH's agent does with a key for some hosts only, it shows its keys
/// once the client says which server the connection is for. Dropping it stops it from taking new
/// connections.
pub struct SshAgent {
    /// The path of the agent's Unix socket.
    pub socket: PathBuf,
    accept: JoinHandle<()>,
}

impl SshAgent {
    /// Serves `keys`, in their order, on a new socket in `directory`.
    ///
    /// # Panics
    ///
    /// When a key or a certificate isn't in the OpenSSH format, or the socket can't be made.
    #[must_use]
    pub fn serve(directory: &Path, keys: Vec<AgentKey>) -> Self {
        let keys: Arc<Vec<_>> = Arc::new(keys.into_iter().map(Held::from).collect());
        let socket = directory.join("agent.sock");
        let listener = UnixListener::bind(&socket).expect("the agent listens on its socket");
        #[expect(
            clippy::disallowed_methods,
            reason = "the agent needs no tenant: it signs the test's logins"
        )]
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let keys = Arc::clone(&keys);
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the agent needs no tenant: it signs the test's logins"
                )]
                tokio::spawn(async move { answer_each(stream, &keys).await });
            }
        });

        Self { socket, accept }
    }
}

impl Drop for SshAgent {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

struct Held {
    key: PrivateKey,
    blob: Vec<u8>,
    declines: bool,
}

impl From<AgentKey> for Held {
    fn from(held: AgentKey) -> Self {
        let key = PrivateKey::from_openssh(held.key).expect("the key is an OpenSSH private key");
        let blob = match held.certificate {
            None => key.public_key().to_bytes(),
            Some(certificate) => Certificate::from_openssh(&certificate)
                .and_then(|certificate| certificate.to_bytes()),
        };
        Self {
            blob: blob.expect("a public key and a certificate have a binary form"),
            key,
            declines: held.declines,
        }
    }
}

async fn answer_each(mut stream: UnixStream, keys: &[Held]) -> std::io::Result<()> {
    let mut bound = false;
    loop {
        let length = stream.read_u32().await?;
        let mut request = vec![0; length as usize];
        stream.read_exact(&mut request).await?;
        bound |= request.first() == Some(&EXTENSION);
        let answer = if bound { answer(&request, keys) } else { None };
        let answer = answer.unwrap_or_else(|| vec![FAILURE]);
        stream
            .write_u32(u32::try_from(answer.len()).unwrap_or_default())
            .await?;
        stream.write_all(&answer).await?;
    }
}

fn answer(request: &[u8], keys: &[Held]) -> Option<Vec<u8>> {
    let (kind, request) = request.split_first()?;
    let mut request = Decoder::from_bytes(request).ok()?;
    let mut answer = Vec::new();
    match *kind {
        EXTENSION => answer.push(SUCCESS),
        REQUEST_IDENTITIES => {
            answer.push(IDENTITIES_ANSWER);
            keys.len().encode(&mut answer).ok()?;
            for held in keys {
                held.blob.encode(&mut answer).ok()?;
                "a key of the tests".encode(&mut answer).ok()?;
            }
        }
        SIGN_REQUEST => {
            let blob = Vec::<u8>::decode(&mut request).ok()?;
            let data = Vec::<u8>::decode(&mut request).ok()?;
            let held = keys
                .iter()
                .find(|held| held.blob == blob && !held.declines)?;
            let signature: Signature = held.key.try_sign(&data).ok()?;
            answer.push(SIGN_RESPONSE);
            signature.encode_prefixed(&mut answer).ok()?;
        }
        _ => return None,
    }
    Some(answer)
}
