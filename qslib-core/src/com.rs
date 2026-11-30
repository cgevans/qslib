use bstr::{BString, ByteSlice};
use dashmap::DashMap;
use hmac::{Hmac, Mac};
use log::{error, trace, warn};
use md5::Md5;
type HmacMd5 = Hmac<Md5>;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio::{net::TcpStream, select};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamMap;

use crate::commands::{
    self, AccessLevel, CommandBuilder, ReceiveNextResponseError, ReceiveOkResponseError,
};
use crate::message_receiver::{MsgReceiveError, MsgRecv};
use crate::parser::Command;

use lazy_static::lazy_static;

lazy_static! {
    static ref BASE64: data_encoding::Encoding = {
        let mut dec = data_encoding::BASE64.specification();
        dec.ignore.push('\n');
        dec.encoding()
            .expect("Failed to create BASE64 encoding - this should never happen")
    };
    static ref FILTER_DATA_FILENAME_RE: regex::Regex =
        regex::Regex::new(r"S(\d+)_C(\d+)_T(\d+)_P(\d+)_M(\d)_X(\d)_filterdata\.xml$")
            .expect("Invalid regex");
    static ref FILTER_SET_RE: regex::Regex =
        regex::Regex::new(r"x(\d)-m(\d)").expect("Invalid regex");
}

#[cfg(feature = "tls")]
pub use tls::TlsConfig;

/// TLS connections: configuration, certificate verifiers and connect functions.
#[cfg(feature = "tls")]
mod tls {
    use super::{ConnectionError, ConnectionType, QSConnection};
    use rustls::{
        client::danger::HandshakeSignatureValid, client::danger::ServerCertVerified,
        client::danger::ServerCertVerifier, DigitallySignedStruct, Error as TLSError,
        SignatureScheme,
    };
    use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
    use std::fs::File;
    use std::io::BufReader;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::select;
    use tokio_rustls::rustls::{ClientConfig, RootCertStore};
    use tokio_rustls::TlsConnector;

    /// TLS configuration options for client certificate authentication
    #[derive(Debug, Clone, Default)]
    pub struct TlsConfig {
        /// Path to PEM file containing client certificate chain
        pub client_cert_path: Option<String>,
        /// Path to PEM file containing client private key (if separate from cert)
        pub client_key_path: Option<String>,
        /// Path to PEM file containing CA certificate(s) for server verification
        pub server_ca_path: Option<String>,
        /// Expected server name for TLS SNI and hostname verification.
        /// If None and server_ca_path is set, chain verification is performed but hostname is not checked.
        /// If None and server_ca_path is not set, no verification is performed (legacy behavior).
        pub tls_server_name: Option<String>,
    }

    impl TlsConfig {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn with_client_cert(mut self, cert_path: &str, key_path: Option<&str>) -> Self {
            self.client_cert_path = Some(cert_path.to_string());
            self.client_key_path = key_path.map(|s| s.to_string());
            self
        }

        pub fn with_server_ca(mut self, ca_path: &str) -> Self {
            self.server_ca_path = Some(ca_path.to_string());
            self
        }

        pub fn with_server_name(mut self, name: &str) -> Self {
            self.tls_server_name = Some(name.to_string());
            self
        }
    }

    #[derive(Debug)]
    pub(crate) struct NoVerifier;

    impl ServerCertVerifier for NoVerifier {
        fn verify_server_cert(
            &self,
            _end_entity: &rustls_pki_types::CertificateDer,
            _intermediates: &[rustls_pki_types::CertificateDer],
            _server_name: &ServerName,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, TLSError> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &rustls_pki_types::CertificateDer,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TLSError> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &rustls_pki_types::CertificateDer,
            _dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TLSError> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![
                SignatureScheme::RSA_PKCS1_SHA1,
                SignatureScheme::ECDSA_SHA1_Legacy,
                SignatureScheme::RSA_PKCS1_SHA256,
                SignatureScheme::ECDSA_NISTP256_SHA256,
                SignatureScheme::RSA_PKCS1_SHA384,
                SignatureScheme::ECDSA_NISTP384_SHA384,
                SignatureScheme::RSA_PKCS1_SHA512,
                SignatureScheme::ECDSA_NISTP521_SHA512,
                SignatureScheme::RSA_PSS_SHA256,
                SignatureScheme::RSA_PSS_SHA384,
                SignatureScheme::RSA_PSS_SHA512,
                SignatureScheme::ED25519,
                SignatureScheme::ED448,
            ]
        }
    }

    /// A certificate verifier that verifies the certificate chain against trusted roots
    /// but does not verify the server hostname.
    #[derive(Debug)]
    pub(crate) struct ChainOnlyVerifier {
        roots: Arc<RootCertStore>,
    }

    impl ChainOnlyVerifier {
        pub fn new(roots: Arc<RootCertStore>) -> Self {
            Self { roots }
        }
    }

    impl ServerCertVerifier for ChainOnlyVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &rustls_pki_types::CertificateDer,
            intermediates: &[rustls_pki_types::CertificateDer],
            _server_name: &ServerName,
            _ocsp_response: &[u8],
            now: UnixTime,
        ) -> Result<ServerCertVerified, TLSError> {
            // Parse the end entity certificate
            let cert = webpki::EndEntityCert::try_from(end_entity)
                .map_err(|_| TLSError::InvalidCertificate(rustls::CertificateError::BadEncoding))?;

            // Verify the certificate chain against our trusted roots
            cert.verify_for_usage(
                webpki::ALL_VERIFICATION_ALGS,
                &self.roots.roots,
                intermediates,
                now,
                webpki::KeyUsage::server_auth(),
                None, // No revocation checking
                None, // No budget limit
            )
            .map_err(|e| {
                TLSError::InvalidCertificate(match e {
                    webpki::Error::CertExpired { .. } => rustls::CertificateError::Expired,
                    webpki::Error::CertNotValidYet { .. } => rustls::CertificateError::NotValidYet,
                    webpki::Error::UnknownIssuer => rustls::CertificateError::UnknownIssuer,
                    webpki::Error::CertNotValidForName(..) => {
                        rustls::CertificateError::NotValidForName
                    }
                    _ => rustls::CertificateError::BadEncoding,
                })
            })?;

            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &rustls_pki_types::CertificateDer,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TLSError> {
            rustls::crypto::verify_tls12_signature(
                message,
                cert,
                dss,
                &rustls::crypto::ring::default_provider().signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &rustls_pki_types::CertificateDer,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, TLSError> {
            rustls::crypto::verify_tls13_signature(
                message,
                cert,
                dss,
                &rustls::crypto::ring::default_provider().signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            rustls::crypto::ring::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    impl QSConnection {
        pub async fn connect(
            host: &str,
            port: u16,
            connection_type: ConnectionType,
        ) -> Result<QSConnection, ConnectionError> {
            Self::connect_with_config(host, port, connection_type, TlsConfig::default()).await
        }

        pub async fn connect_with_config(
            host: &str,
            port: u16,
            connection_type: ConnectionType,
            tls_config: TlsConfig,
        ) -> Result<QSConnection, ConnectionError> {
            match connection_type {
                ConnectionType::SSL => Self::connect_ssl_with_config(host, port, tls_config).await,
                ConnectionType::TCP => Self::connect_tcp(host, port).await,
                ConnectionType::Auto => {
                    // If port is 7443, use SSL
                    // If port is 7000, use TCP
                    // Otherwise, try an SSL connection first, then fall back to TCP
                    if port == 7443 {
                        Self::connect_ssl_with_config(host, port, tls_config).await
                    } else if port == 7000 {
                        Self::connect_tcp(host, port).await
                    } else {
                        match Self::connect_ssl_with_config(host, port, tls_config.clone()).await {
                            Ok(conn) => Ok(conn),
                            Err(_) => Self::connect_tcp(host, port).await,
                        }
                    }
                }
            }
        }

        pub async fn connect_with_timeout(
            host: &str,
            port: u16,
            connection_type: ConnectionType,
            timeout: Duration,
        ) -> Result<QSConnection, ConnectionError> {
            Self::connect_with_timeout_and_config(
                host,
                port,
                connection_type,
                timeout,
                TlsConfig::default(),
            )
            .await
        }

        pub async fn connect_with_timeout_and_config(
            host: &str,
            port: u16,
            connection_type: ConnectionType,
            timeout: Duration,
            tls_config: TlsConfig,
        ) -> Result<QSConnection, ConnectionError> {
            select! {
                conn = Self::connect_with_config(host, port, connection_type, tls_config) => conn,
                _ = tokio::time::sleep(timeout) => Err(ConnectionError::Timeout),
            }
        }

        pub async fn connect_ssl(host: &str, port: u16) -> Result<QSConnection, ConnectionError> {
            Self::connect_ssl_with_config(host, port, TlsConfig::default()).await
        }

        pub async fn connect_ssl_with_config(
            host: &str,
            port: u16,
            tls_config: TlsConfig,
        ) -> Result<QSConnection, ConnectionError> {
            // Build root certificate store
            let root_cert_store = if let Some(ca_path) = &tls_config.server_ca_path {
                let mut store = RootCertStore::empty();
                let ca_file = File::open(ca_path).map_err(|e| {
                    ConnectionError::IOError(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("Failed to open CA file '{}': {}", ca_path, e),
                    ))
                })?;
                let mut ca_reader = BufReader::new(ca_file);
                let certs = rustls_pemfile::certs(&mut ca_reader)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| {
                        ConnectionError::IOError(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("Failed to parse CA certificates: {}", e),
                        ))
                    })?;
                for cert in certs {
                    store.add(cert).map_err(|e| {
                        ConnectionError::IOError(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("Failed to add CA certificate: {}", e),
                        ))
                    })?;
                }
                Arc::new(store)
            } else {
                Arc::new(RootCertStore::empty())
            };

            // Build client config with or without client auth
            let config = if let Some(cert_path) = &tls_config.client_cert_path {
                // Load client certificate chain
                let cert_file = File::open(cert_path).map_err(|e| {
                    ConnectionError::IOError(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("Failed to open client cert file '{}': {}", cert_path, e),
                    ))
                })?;
                let mut cert_reader = BufReader::new(cert_file);
                let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| {
                        ConnectionError::IOError(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("Failed to parse client certificates: {}", e),
                        ))
                    })?;

                // Load private key - from separate file or same file as cert
                let key_path = tls_config.client_key_path.as_ref().unwrap_or(cert_path);
                let key_file = File::open(key_path).map_err(|e| {
                    ConnectionError::IOError(std::io::Error::new(
                        std::io::ErrorKind::NotFound,
                        format!("Failed to open key file '{}': {}", key_path, e),
                    ))
                })?;
                let mut key_reader = BufReader::new(key_file);
                let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
                    .map_err(|e| {
                        ConnectionError::IOError(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("Failed to parse private key: {}", e),
                        ))
                    })?
                    .ok_or_else(|| {
                        ConnectionError::IOError(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("No private key found in '{}'", key_path),
                        ))
                    })?;

                ClientConfig::builder()
                    .with_root_certificates((*root_cert_store).clone())
                    .with_client_auth_cert(certs, key)
                    .map_err(|e| {
                        ConnectionError::IOError(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("Failed to configure client auth: {}", e),
                        ))
                    })?
            } else {
                ClientConfig::builder()
                    .with_root_certificates((*root_cert_store).clone())
                    .with_no_client_auth()
            };

            // Choose the appropriate certificate verifier:
            // - No CA file: NoVerifier (legacy, no verification)
            // - CA file + tls_server_name: default WebPki verification (chain + hostname)
            // - CA file + no tls_server_name: ChainOnlyVerifier (chain verification, no hostname check)
            let config =
                match (&tls_config.server_ca_path, &tls_config.tls_server_name) {
                    (None, _) => {
                        // No CA provided - disable all verification (legacy behavior)
                        let mut config = config;
                        config
                            .dangerous()
                            .set_certificate_verifier(Arc::new(NoVerifier));
                        config
                    }
                    (Some(_), None) => {
                        // CA provided but no server name - verify chain only, skip hostname
                        let mut config = config;
                        config.dangerous().set_certificate_verifier(Arc::new(
                            ChainOnlyVerifier::new(root_cert_store),
                        ));
                        config
                    }
                    (Some(_), Some(_)) => {
                        // CA and server name provided - use default verification (chain + hostname)
                        // The default verifier was already configured via with_root_certificates
                        config
                    }
                };

            // Determine the server name for SNI and (if applicable) hostname verification
            let sni_server_name = tls_config.tls_server_name.as_deref().unwrap_or(host);

            let connector = TlsConnector::from(Arc::new(config));
            let stream = TcpStream::connect((host, port)).await?;

            let c = connector
                .connect(ServerName::try_from(sni_server_name.to_string())?, stream)
                .await?;

            let mut connection = Self::start_session(c, host, port, ConnectionType::SSL).await?;
            connection.tls_config = tls_config;
            Ok(connection)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::TlsConfig;

        #[test]
        fn test_tls_config_builder() {
            let config = TlsConfig::new()
                .with_client_cert("/cert.pem", Some("/key.pem"))
                .with_server_ca("/ca.pem")
                .with_server_name("example.com");
            assert_eq!(config.client_cert_path, Some("/cert.pem".to_string()));
            assert_eq!(config.client_key_path, Some("/key.pem".to_string()));
            assert_eq!(config.server_ca_path, Some("/ca.pem".to_string()));
            assert_eq!(config.tls_server_name, Some("example.com".to_string()));
        }
    }
}

#[derive(Debug, Error)]
pub enum ConnectionError {
    #[cfg(feature = "tls")]
    #[error("TLS error: {0}")]
    TLSError(#[from] rustls::Error),
    #[error("IO error: {0}")]
    IOError(#[from] std::io::Error),
    #[cfg(feature = "tls")]
    #[error("Invalid DNS name: {0}")]
    InvalidDnsNameError(#[from] rustls_pki_types::InvalidDnsNameError),
    #[error("Timeout")]
    Timeout,
}

use crate::parser::{
    self, ErrorResponse, LogMessage, Message, MessageIdent, MessageResponse, OkResponse, Ready,
    Value,
};
use std::collections::HashMap;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{broadcast, mpsc, oneshot},
};

/// A command to send, the channel for its parsed replies, and optionally one
/// for the raw bytes of its final reply line.
type CommandRequest = (
    Message,
    mpsc::Sender<MessageResponse>,
    Option<oneshot::Sender<Vec<u8>>>,
);

type SessionReader = Box<dyn AsyncRead + Send + Unpin>;
type SessionWriter = Box<dyn AsyncWrite + Send + Unpin>;

pub struct QSConnectionInner {
    stream_read: SessionReader,
    stream_write: SessionWriter,
    pub receiver: MsgRecv,
    pub logchannels: Arc<DashMap<String, broadcast::Sender<LogMessage>>>,
    pub messagechannels: HashMap<MessageIdent, mpsc::Sender<MessageResponse>>,
    rawchannels: HashMap<MessageIdent, oneshot::Sender<Vec<u8>>>,
    pub commandchannel: mpsc::Receiver<CommandRequest>,
    next_ident: u32,
    buf: [u8; 1024],
}

#[derive(Error, Debug)]
pub enum QSConnectionError {
    #[error("Connection closed.")]
    ConnectionClosed,
    #[error("Message receive error: {0}")]
    MessageReceiveError(MsgReceiveError),
    #[error("IO error: {0}")]
    IOError(#[from] std::io::Error),
    #[error("QS error: {0}")]
    QS(String),
    #[error("Command error: {0}")]
    CommandError(#[from] ErrorResponse),
}

#[derive(Error, Debug)]
pub enum QSCommError {
    #[error("Command error: {0}")]
    CommandError(#[from] ErrorResponse),
    #[error("Connection error: {0}")]
    ConnectionError(#[from] QSConnectionError),
    #[error("QS error: {0}")]
    QS(String),
}

/// Extract the ident prefix from a response without parsing its body.
fn try_extract_ident(msg: &[u8]) -> Option<MessageIdent> {
    let mut input = msg;
    let kw_end = input.iter().position(|&c| c == b' ')?;
    input = &input[kw_end..];
    while let Some(&b' ') = input.first() {
        input = &input[1..];
    }
    MessageIdent::parse(&mut input).ok()
}

/// Find the command that a parse error reply is for.
///
/// When a command cannot be parsed, as when a `$(...)` or `$[...]` in it
/// fails, the instrument echoes the text and index of the previous command it
/// read rather than those of the failing one, followed by `[ParseError] --> `
/// and the failing command's text, which begins with its index. For the first
/// command of a connection there is no previous command, and the instrument
/// closes the connection without replying.
fn parse_error_reply(msg: &[u8]) -> Option<(MessageIdent, ErrorResponse)> {
    const MARKER: &[u8] = b"[ParseError] --> ";
    let start = msg.find(MARKER)?;
    let mut rest = &msg[start + MARKER.len()..];
    let ident = MessageIdent::parse(&mut rest).ok()?;
    if rest.first() != Some(&b' ') {
        return None;
    }
    let mut error = &msg[start..];
    Some((ident, ErrorResponse::parse(&mut error).ok()?))
}

impl QSConnectionInner {
    async fn handle_receive(&mut self, n: usize) -> Result<(), MsgReceiveError> {
        trace!(
            "Received data: {:?}",
            String::from_utf8_lossy(&self.buf[..n])
        );
        if n == 0 {
            return Ok(());
        }
        let _ = self.receiver.push_data(&self.buf[..n])?;
        'inner: loop {
            let msg = self.receiver.try_get_msg();
            match msg {
                Ok(Some(msg)) => {
                    let parsed_msg = MessageResponse::try_from(&msg[..]);
                    trace!("Received message: {:?}", parsed_msg);
                    let final_ident = match &parsed_msg {
                        Ok(MessageResponse::Ok { ident, .. })
                        | Ok(MessageResponse::Warning { ident, .. }) => Some(ident.clone()),
                        Ok(MessageResponse::CommandError { ident, .. }) => {
                            match parse_error_reply(&msg) {
                                Some((target, _)) if self.messagechannels.contains_key(&target) => {
                                    Some(target)
                                }
                                _ => Some(ident.clone()),
                            }
                        }
                        Err(_) => try_extract_ident(&msg),
                        _ => None,
                    };
                    if let Some(raw) = final_ident.and_then(|ident| self.rawchannels.remove(&ident))
                    {
                        let _ = raw.send(msg.to_vec());
                    }
                    match parsed_msg {
                        Ok(MessageResponse::Message(msg)) => {
                            if let Some(channel) = self.logchannels.get(&msg.topic) {
                                match channel.send(msg.clone()) {
                                    Ok(_) => (),
                                    Err(e) => {
                                        trace!("No topic listeners for: {:?}", e);
                                    }
                                }
                            }
                            if let Some(channel) = self.logchannels.get("*") {
                                match channel.send(msg.clone()) {
                                    Ok(_) => (),
                                    Err(e) => {
                                        trace!("No * listeners for: {:?}", e);
                                    }
                                }
                            }
                        }
                        Ok(MessageResponse::Next { ident }) => {
                            let ident_clone = ident.clone();
                            if let Some(channel) = self.messagechannels.get_mut(&ident) {
                                if channel.capacity() <= 1 {
                                    warn!(
                                        "Response channel near capacity for ident {:?}; dropping NEXT",
                                        ident_clone
                                    );
                                    continue;
                                }
                                match channel.try_send(MessageResponse::Next { ident }) {
                                    Ok(_) => {}
                                    Err(mpsc::error::TrySendError::Full(_)) => {
                                        warn!(
                                            "Response channel full for ident {:?}; dropping NEXT",
                                            ident_clone
                                        );
                                    }
                                    Err(mpsc::error::TrySendError::Closed(_)) => {
                                        // Receiver dropped, remove from HashMap to prevent leak
                                        self.messagechannels.remove(&ident_clone);
                                        trace!(
                                            "Removed channel for ident {:?} after send failure",
                                            ident_clone
                                        );
                                    }
                                }
                            } else {
                                trace!("No channel for message ident: {:?}", ident_clone);
                            }
                        }
                        Ok(MessageResponse::CommandError { ident, error }) => {
                            let (ident, error) = match parse_error_reply(&msg) {
                                Some((target, error))
                                    if self.messagechannels.contains_key(&target) =>
                                {
                                    (target, error)
                                }
                                _ => (ident, error),
                            };
                            let ident_clone = ident.clone();
                            if let Some(channel) = self.messagechannels.get_mut(&ident) {
                                if let Err(mpsc::error::TrySendError::Full(_)) =
                                    channel.try_send(MessageResponse::CommandError { ident, error })
                                {
                                    warn!(
                                        "Response channel full for ident {:?}; dropping error response",
                                        ident_clone
                                    );
                                }
                                self.messagechannels.remove(&ident_clone);
                            } else {
                                trace!("No channel for message ident: {:?}", ident_clone);
                            }
                        }
                        Ok(msg @ MessageResponse::Ok { .. })
                        | Ok(msg @ MessageResponse::Warning { .. }) => {
                            let ident_clone = match &msg {
                                MessageResponse::Ok { ident, .. }
                                | MessageResponse::Warning { ident, .. } => ident.clone(),
                                _ => unreachable!(),
                            };
                            if let Some(channel) = self.messagechannels.get_mut(&ident_clone) {
                                if let Err(mpsc::error::TrySendError::Full(_)) =
                                    channel.try_send(msg)
                                {
                                    warn!(
                                        "Response channel full for ident {:?}; dropping OK response",
                                        ident_clone
                                    );
                                }
                                self.messagechannels.remove(&ident_clone);
                            } else {
                                trace!("No channel for message ident: {:?}", ident_clone);
                            }
                        }
                        Err(e) => {
                            error!(
                                "Error receiving message: {:?} ({:?})",
                                e,
                                String::from_utf8_lossy(&msg)
                            );
                            if let Some(ident) = try_extract_ident(&msg) {
                                if let Some(channel) = self.messagechannels.get_mut(&ident) {
                                    let error = ErrorResponse {
                                        error: "ParseError".to_string(),
                                        args: crate::parser::ArgMap::new(),
                                        message: format!("Failed to parse server response: {}", e),
                                    };
                                    let _ = channel.try_send(MessageResponse::CommandError {
                                        ident: ident.clone(),
                                        error,
                                    });
                                    self.messagechannels.remove(&ident);
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("Error receiving message: {:?}", e);
                }
                Ok(None) => break 'inner,
            }
        }
        Ok(())
    }

    async fn inner_loop(&mut self) -> Result<(), QSConnectionError> {
        loop {
            let f_msg_to_send = self.commandchannel.recv();
            let f_data_to_receive = self.stream_read.read(&mut self.buf);

            select! {
                msg = f_msg_to_send => {
                    let Some((mut msg, tx, raw)) = msg else {
                        trace!("Outer channel is closed.");
                        break Ok(());
                    };
                    // Assign ident if not provided
                    msg.ident = match msg.ident {
                        Some(MessageIdent::Number(n)) => Some(MessageIdent::Number(n)),
                        Some(MessageIdent::String(s)) => Some(MessageIdent::String(s)),
                        None => {
                            let i = Some(MessageIdent::Number(self.next_ident));
                            self.next_ident = self.next_ident.wrapping_add(1);
                            i
                        }
                    };
                    let ident = msg.ident.as_ref().ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "Message ident is None"
                        )
                    })?.clone();

                    if self.messagechannels.contains_key(&ident) {
                        error!("Message ident collision detected: {:?}. This should not happen with auto-generated idents.", ident);
                    }
                    if let Some(raw) = raw {
                        self.rawchannels.insert(ident.clone(), raw);
                    }
                    self.messagechannels.insert(ident, tx);

                    let mut bytes = Vec::new();
                    if msg.content.is_some() {
                        msg.write_bytes(&mut bytes)?;
                        self.stream_write.write_all(&bytes).await?;
                    }
                }
                n = f_data_to_receive => {
                    let n = n?;
                    if n == 0 {
                        trace!("Connection closed by peer (EOF).");
                        break Ok(());
                    }
                    trace!("Receiving data");
                    self.handle_receive(n)
                        .await
                        .map_err(QSConnectionError::MessageReceiveError)?;
                }
            }
        }
    }
}

pub struct QSConnection {
    pub task: JoinHandle<Result<(), QSConnectionError>>,
    pub commandchannel: mpsc::Sender<CommandRequest>,
    pub connection_type: ConnectionType,
    pub host: String,
    pub port: u16,
    pub logchannels: Arc<DashMap<String, broadcast::Sender<LogMessage>>>,
    pub ready_message: Ready,
    pub initial_timeout: Duration,
    pub next_to_ok_timeout: Duration,
    #[cfg(feature = "tls")]
    tls_config: TlsConfig,
}

#[derive(Debug, Error)]
pub enum RestartMachineError {
    #[error(transparent)]
    Command(#[from] CommandError<ErrorResponse>),
    #[error("Timed out waiting for the instrument to answer SCPI after reboot")]
    ReadinessTimeout,
}

pub struct ResponseReceiver {
    receiver: mpsc::Receiver<MessageResponse>,
    initial_timeout: Option<Duration>,
    next_to_ok_timeout: Option<Duration>,
}

/// Time allowed for AbortRun to complete its synchronous instrument cleanup.
pub const ABORT_RUN_TIMEOUT: Duration = Duration::from_secs(120);

impl ResponseReceiver {
    pub async fn recv(&mut self) -> Option<MessageResponse> {
        self.receiver.recv().await
    }

    /// Receive one message within the connection's initial timeout.
    pub async fn recv_initial(&mut self) -> Result<MessageResponse, ReceiveOkResponseError> {
        let initial = self
            .initial_timeout
            .ok_or(ReceiveOkResponseError::ConnectionClosed)?;
        match timeout(initial, self.recv()).await {
            Ok(Some(msg)) => Ok(msg),
            Ok(None) => Err(ReceiveOkResponseError::ConnectionClosed),
            Err(_) => Err(ReceiveOkResponseError::Timeout),
        }
    }

    async fn receive_terminal_within(
        &mut self,
        deadline: Duration,
    ) -> Result<Result<OkResponse, ErrorResponse>, ReceiveOkResponseError> {
        match timeout(deadline, async {
            loop {
                match self.recv().await {
                    Some(MessageResponse::Ok { message, .. })
                    | Some(MessageResponse::Warning { message, .. }) => return Ok(Ok(message)),
                    Some(MessageResponse::CommandError { error, .. }) => return Ok(Err(error)),
                    Some(MessageResponse::Next { .. }) => continue,
                    Some(MessageResponse::Message(message)) => {
                        return Err(ReceiveOkResponseError::UnexpectedMessage(message))
                    }
                    None => return Err(ReceiveOkResponseError::ConnectionClosed),
                }
            }
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err(ReceiveOkResponseError::Timeout),
        }
    }

    /// Get the OK or error response from the machine, ignoring NEXT messages.
    /// Uses connection's default timeouts: initial_timeout for first response, next_to_ok_timeout after NEXT.
    pub async fn get_response(
        &mut self,
    ) -> Result<Result<OkResponse, ErrorResponse>, ReceiveOkResponseError> {
        let initial = self
            .initial_timeout
            .ok_or(ReceiveOkResponseError::ConnectionClosed)?;
        let next_to_ok = self
            .next_to_ok_timeout
            .ok_or(ReceiveOkResponseError::ConnectionClosed)?;

        // Wait for first message (NEXT or OK/Error) with initial timeout
        let first_msg = match timeout(initial, self.recv()).await {
            Ok(Some(msg)) => msg,
            Ok(None) => return Err(ReceiveOkResponseError::ConnectionClosed),
            Err(_) => return Err(ReceiveOkResponseError::Timeout),
        };

        match first_msg {
            MessageResponse::Ok { ident: _, message }
            | MessageResponse::Warning { ident: _, message } => Ok(Ok(message)),
            MessageResponse::CommandError { ident: _, error } => Ok(Err(error)),
            MessageResponse::Next { .. } => self.receive_terminal_within(next_to_ok).await,
            MessageResponse::Message(message) => {
                Err(ReceiveOkResponseError::UnexpectedMessage(message))
            }
        }
    }

    /// Get the OK or error response with a single timeout, ignoring connection defaults.
    /// Times out if OK/Error is not received within the specified timeout.
    pub async fn get_response_with_timeout(
        &mut self,
        timeout_duration: Duration,
    ) -> Result<Result<OkResponse, ErrorResponse>, ReceiveOkResponseError> {
        self.receive_terminal_within(timeout_duration).await
    }

    /// Get the OK or error response with custom timeouts for initial wait and post-NEXT wait.
    pub async fn get_response_with_next_and_ok_timeout(
        &mut self,
        initial: Duration,
        next_to_ok: Duration,
    ) -> Result<Result<OkResponse, ErrorResponse>, ReceiveOkResponseError> {
        // Wait for first message (NEXT or OK/Error) with initial timeout
        let first_msg = match timeout(initial, self.recv()).await {
            Ok(Some(msg)) => msg,
            Ok(None) => return Err(ReceiveOkResponseError::ConnectionClosed),
            Err(_) => return Err(ReceiveOkResponseError::Timeout),
        };

        match first_msg {
            MessageResponse::Ok { ident: _, message }
            | MessageResponse::Warning { ident: _, message } => Ok(Ok(message)),
            MessageResponse::CommandError { ident: _, error } => Ok(Err(error)),
            MessageResponse::Next { .. } => self.receive_terminal_within(next_to_ok).await,
            MessageResponse::Message(message) => {
                Err(ReceiveOkResponseError::UnexpectedMessage(message))
            }
        }
    }
}

impl CommandBuilder for String {
    const COMMAND: &'static [u8] = b"";
    type Response = String;
    type Error = ErrorResponse;
    fn to_bytes(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }

    fn write_command(&self, bytes: &mut impl std::io::Write) -> Result<(), QSConnectionError> {
        bytes.write_all(self.as_bytes())?;
        Ok(())
    }
}

impl CommandBuilder for &str {
    const COMMAND: &'static [u8] = b"";
    type Response = String;
    type Error = ErrorResponse;
    fn to_bytes(&self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl CommandBuilder for &[u8] {
    const COMMAND: &'static [u8] = b"";
    type Response = String;
    type Error = ErrorResponse;
    fn to_bytes(&self) -> Vec<u8> {
        self.to_vec()
    }
}

#[derive(Debug, Error)]
pub enum SendCommandError {
    #[error("IO error: {0}")]
    IOError(#[from] std::io::Error),
    #[error("Connection closed: {0}")]
    ConnectionClosed(String),
}

// `From<CoreError> for PyErr` conversions. The orphan rule requires these to
// live in the crate that defines the error type; they are used by the pyo3
// bindings in the `qslib` crate as well as by any pymethods here.
#[cfg(feature = "python")]
impl From<ConnectionError> for pyo3::PyErr {
    fn from(e: ConnectionError) -> Self {
        pyo3::exceptions::PyValueError::new_err(e.to_string())
    }
}

#[cfg(feature = "python")]
impl From<QSConnectionError> for pyo3::PyErr {
    fn from(e: QSConnectionError) -> Self {
        pyo3::exceptions::PyValueError::new_err(e.to_string())
    }
}

#[cfg(feature = "python")]
impl From<SendCommandError> for pyo3::PyErr {
    fn from(e: SendCommandError) -> Self {
        pyo3::exceptions::PyValueError::new_err(e.to_string())
    }
}

fn invalid_tunnel_handshake(message: impl Into<String>) -> ConnectionError {
    ConnectionError::IOError(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    ))
}

fn validate_http_field(value: &str, field: &str) -> Result<(), ConnectionError> {
    if value.is_empty()
        || !value.is_ascii()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(invalid_tunnel_handshake(format!(
            "{field} is not safe for an HTTP header"
        )));
    }
    Ok(())
}

fn validate_tunnel_response(headers: &[u8]) -> Result<(), ConnectionError> {
    let text = std::str::from_utf8(headers)
        .map_err(|_| invalid_tunnel_handshake("tunnel response headers are not UTF-8"))?;
    let mut lines = text
        .strip_suffix("\r\n\r\n")
        .ok_or_else(|| invalid_tunnel_handshake("incomplete tunnel response headers"))?
        .split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let mut status = status_line.split_ascii_whitespace();
    if status.next() != Some("HTTP/1.1") || status.next() != Some("101") {
        return Err(ConnectionError::IOError(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            format!("qslib-server did not open SCPI tunnel (response: {status_line:?})"),
        )));
    }

    let mut connection_upgrade = false;
    let mut protocol_upgrade = false;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| invalid_tunnel_handshake("malformed tunnel response header"))?;
        if name.eq_ignore_ascii_case("connection") {
            connection_upgrade |= value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"));
        } else if name.eq_ignore_ascii_case("upgrade") {
            protocol_upgrade |= value.trim().eq_ignore_ascii_case("qslib-scpi");
        }
    }
    if !connection_upgrade || !protocol_upgrade {
        return Err(invalid_tunnel_handshake(
            "tunnel response is missing the required upgrade headers",
        ));
    }
    Ok(())
}

impl QSConnection {
    pub async fn send_command(
        &self,
        command: impl CommandBuilder,
    ) -> Result<ResponseReceiver, SendCommandError> {
        let msg = Message {
            ident: None,
            content: Some(command.to_bytes().into()),
        };
        // Convert message to bytes for logging
        let mut bytes = Vec::new();
        msg.write_bytes(&mut bytes)?;
        trace!("Sending: {}", String::from_utf8_lossy(&bytes));
        self.submit_message(msg, None).await
    }

    pub async fn expect_ident(
        &self,
        ident: MessageIdent,
    ) -> Result<ResponseReceiver, SendCommandError> {
        self.submit_message(
            Message {
                ident: Some(ident),
                content: None,
            },
            None,
        )
        .await
    }

    pub async fn send_command_bytes(
        &self,
        bytes: impl Into<BString>,
    ) -> Result<ResponseReceiver, SendCommandError> {
        self.submit_message(
            Message {
                ident: None,
                content: Some(bytes.into()),
            },
            None,
        )
        .await
    }

    /// Send a command, and also receive the unparsed bytes of its final reply
    /// line (`OK`, `WARNing` or `ERRor`), as received.
    pub async fn send_command_bytes_with_raw_reply(
        &self,
        bytes: impl Into<BString>,
    ) -> Result<(ResponseReceiver, oneshot::Receiver<Vec<u8>>), SendCommandError> {
        let (raw_tx, raw_rx) = oneshot::channel();
        let receiver = self
            .submit_message(
                Message {
                    ident: None,
                    content: Some(bytes.into()),
                },
                Some(raw_tx),
            )
            .await?;
        Ok((receiver, raw_rx))
    }

    async fn submit_message(
        &self,
        msg: Message,
        raw: Option<oneshot::Sender<Vec<u8>>>,
    ) -> Result<ResponseReceiver, SendCommandError> {
        let command = msg.content.as_ref().and_then(|bytes| {
            bytes
                .split(u8::is_ascii_whitespace)
                .find(|word| !word.is_empty())
        });
        let initial_timeout =
            if command.is_some_and(|name| name.eq_ignore_ascii_case(commands::AbortRun::COMMAND)) {
                self.initial_timeout.max(ABORT_RUN_TIMEOUT)
            } else {
                self.initial_timeout
            };
        let (tx, rx) = mpsc::channel(64);
        self.commandchannel
            .send((msg, tx, raw))
            .await
            .map_err(|e| SendCommandError::ConnectionClosed(format!("{:?}", e)))?;
        Ok(ResponseReceiver {
            receiver: rx,
            initial_timeout: Some(initial_timeout),
            next_to_ok_timeout: Some(self.next_to_ok_timeout),
        })
    }

    pub async fn connect_tcp(host: &str, port: u16) -> Result<QSConnection, ConnectionError> {
        let stream = TcpStream::connect((host, port)).await?;
        Self::start_session(stream, host, port, ConnectionType::TCP).await
    }

    /// Connect to a QuantStudio through a `qslib-server` SCPI tunnel.
    ///
    /// Performs the `qslib-scpi` HTTP upgrade, then starts a plaintext SCPI
    /// session over the tunnel.
    pub async fn connect_server_tunnel(
        server_host: &str,
        server_port: u16,
        token: Option<&str>,
    ) -> Result<QSConnection, ConnectionError> {
        const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
        validate_http_field(server_host, "server host")?;
        if let Some(token) = token {
            validate_http_field(token, "bearer token")?;
        }

        let mut stream = timeout(
            HANDSHAKE_TIMEOUT,
            TcpStream::connect((server_host, server_port)),
        )
        .await
        .map_err(|_| ConnectionError::Timeout)??;

        let mut req = format!(
            "GET /api/v1/scpi/tunnel HTTP/1.1\r\nHost: {server_host}:{server_port}\r\n\
             Connection: Upgrade\r\nUpgrade: qslib-scpi\r\n"
        );
        if let Some(t) = token {
            req.push_str("Authorization: Bearer ");
            req.push_str(t);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await?;
        stream.flush().await?;

        // Read one byte at a time so bytes from the following SCPI greeting
        // remain in the socket.
        let headers = timeout(HANDSHAKE_TIMEOUT, async {
            let mut headers = Vec::with_capacity(256);
            let mut one = [0u8; 1];
            loop {
                if stream.read(&mut one).await? == 0 {
                    return Err(ConnectionError::IOError(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "qslib-server closed connection during SCPI tunnel upgrade",
                    )));
                }
                headers.push(one[0]);
                if headers.ends_with(b"\r\n\r\n") {
                    return Ok(headers);
                }
                if headers.len() > 8192 {
                    return Err(ConnectionError::IOError(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "qslib-server tunnel response headers too large",
                    )));
                }
            }
        })
        .await
        .map_err(|_| ConnectionError::Timeout)??;
        validate_tunnel_response(&headers)?;

        timeout(
            HANDSHAKE_TIMEOUT,
            Self::start_session(stream, server_host, server_port, ConnectionType::TCP),
        )
        .await
        .map_err(|_| ConnectionError::Timeout)?
    }

    /// Read READY from an established stream and start the SCPI session.
    async fn start_session<S>(
        mut stream: S,
        host: &str,
        port: u16,
        connection_type: ConnectionType,
    ) -> Result<QSConnection, ConnectionError>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (com_tx, com_rx) = mpsc::channel(100);
        let logchannels = Arc::new(DashMap::new());

        // Read ready message using MsgRecv for proper framing
        let mut receiver = MsgRecv::new();
        let mut b = [0; 1024];
        loop {
            let n = stream.read(&mut b).await?;
            if n == 0 {
                return Err(ConnectionError::Timeout);
            }
            if receiver.push_data(&b[..n]).map_err(|error| {
                ConnectionError::IOError(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to receive ready message: {error}"),
                ))
            })? {
                break;
            }
        }
        let ready_bytes = receiver
            .try_get_msg()
            .map_err(|e| {
                ConnectionError::IOError(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to receive ready message: {}", e),
                ))
            })?
            .ok_or(ConnectionError::Timeout)?;
        trace!("Ready message: {:?}", String::from_utf8_lossy(&ready_bytes));
        let msg = parser::Ready::parse(&mut ready_bytes.as_slice()).map_err(|e| {
            ConnectionError::IOError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Failed to parse ready message: {}", e),
            ))
        })?;
        trace!("Ready message: {:?}", msg);
        if let Err(warning) = msg.validate_capabilities() {
            warn!("{}", warning);
        }

        let (r, w) = tokio::io::split(stream);

        let mut qsi = QSConnectionInner {
            stream_read: Box::new(r),
            stream_write: Box::new(w),
            next_ident: 0,
            // Preserve bytes read beyond READY.
            receiver,
            logchannels: logchannels.clone(),
            messagechannels: HashMap::new(),
            rawchannels: HashMap::new(),
            commandchannel: com_rx,
            buf: [0; 1024],
        };

        Ok(QSConnection {
            task: tokio::spawn(async move {
                let result = qsi.inner_loop().await;
                // Close log subscriptions.
                qsi.logchannels.clear();
                result
            }),
            commandchannel: com_tx,
            logchannels,
            ready_message: msg,
            connection_type,
            host: host.to_string(),
            port,
            initial_timeout: Duration::from_secs(30),
            next_to_ok_timeout: Duration::from_secs(600),
            #[cfg(feature = "tls")]
            tls_config: TlsConfig::default(),
        })
    }

    pub async fn subscribe_log(
        &self,
        topics: &[&str],
    ) -> Result<StreamMap<String, BroadcastStream<LogMessage>>, CommandError<ErrorResponse>> {
        self.subscribe_log_with_options(topics, false).await
    }

    pub async fn subscribe_log_with_options(
        &self,
        topics: &[&str],
        timestamp: bool,
    ) -> Result<StreamMap<String, BroadcastStream<LogMessage>>, CommandError<ErrorResponse>> {
        // Install local receivers before SUBS+ so an immediate publication is
        // not lost, but do not report success until InstrumentServer replies.
        let mut s = StreamMap::new();
        for &topic in topics {
            if !self.logchannels.contains_key(topic) {
                let (tx, _) = broadcast::channel(100);
                self.logchannels.insert(topic.to_string(), tx);
            }
            if let Some(channel) = self.logchannels.get(topic) {
                s.insert(topic.to_string(), BroadcastStream::new(channel.subscribe()));
            }
        }
        if !topics.is_empty() {
            let cmd = crate::commands::Subscribe::topics(topics).with_timestamp(timestamp);
            let mut response = cmd.send(self).await?;
            response.receive_response().await??;
        }
        Ok(s)
    }

    /// Check if the connection is still active.
    ///
    /// This works by checking if the task is still running. If the connection
    /// is hanging, this might return true.
    pub async fn is_connected(&self) -> bool {
        !self.task.is_finished()
    }

    /// Restart InstrumentServer and the Android interface. Requires Controller access.
    pub async fn restart_system(
        &self,
        response_timeout: Option<Duration>,
    ) -> Result<(), CommandError<ErrorResponse>> {
        self.send_restart(commands::RestartSystem, response_timeout)
            .await
    }

    /// Reboot the instrument's computer. Requires Controller access.
    ///
    /// With a timeout, wait for this session to close and verify that a fresh
    /// direct SCPI session answers a query within the same timeout.
    pub async fn restart_machine(&self, wait: Option<Duration>) -> Result<(), RestartMachineError> {
        let restart = async {
            self.send_restart(commands::RestartMachine, wait).await?;
            if wait.is_some() {
                self.commandchannel.closed().await;
                self.wait_for_scpi().await;
            }
            Ok(())
        };
        match wait {
            Some(duration) => timeout(duration, restart)
                .await
                .map_err(|_| RestartMachineError::ReadinessTimeout)?,
            None => restart.await,
        }
    }

    async fn send_restart(
        &self,
        command: impl CommandBuilder,
        response_timeout: Option<Duration>,
    ) -> Result<(), CommandError<ErrorResponse>> {
        let mut response = self.send_command(command).await?;
        let reply = match response_timeout {
            Some(duration) => response.get_response_with_timeout(duration).await,
            None => response.get_response().await,
        };
        match reply {
            Ok(Ok(_)) | Err(ReceiveOkResponseError::ConnectionClosed) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(error) => Err(error.into()),
        }
    }

    async fn wait_for_scpi(&self) {
        const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
        loop {
            #[cfg(feature = "tls")]
            let connect = Self::connect_with_config(
                &self.host,
                self.port,
                self.connection_type,
                self.tls_config.clone(),
            );
            #[cfg(not(feature = "tls"))]
            let connect = Self::connect_tcp(&self.host, self.port);

            if let Ok(Ok(connection)) = timeout(ATTEMPT_TIMEOUT, connect).await {
                let probe = async {
                    let mut reply = commands::AccessLevelQuery.send(&connection).await?;
                    Ok::<_, CommandError<ErrorResponse>>(reply.receive_response().await??)
                };
                if matches!(timeout(ATTEMPT_TIMEOUT, probe).await, Ok(Ok(_))) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Send QUIT command to the server for a clean disconnect.
    /// This is best-effort: errors are silently ignored since we're disconnecting anyway.
    pub async fn disconnect(&self) {
        if let Ok(mut rx) = self.send_command_bytes(b"QUIT".as_bstr()).await {
            // Try to get the response, but don't wait long
            let _ = timeout(Duration::from_secs(2), rx.recv()).await;
        }
    }

    /// Deterministically terminate this connection and its receive task.
    ///
    /// Unlike [`disconnect`](Self::disconnect), this consumes the connection,
    /// closes the command channel, and waits for the socket-owning task to
    /// finish.  A peer which does not honour `QUIT` cannot keep shutdown
    /// waiting indefinitely: after two seconds the task is aborted, which
    /// drops both socket halves and wakes every outstanding response receiver.
    pub async fn close(self) {
        self.disconnect().await;
        let QSConnection {
            task,
            commandchannel,
            ..
        } = self;
        drop(commandchannel);

        let mut task = task;
        if timeout(Duration::from_secs(2), &mut task).await.is_err() {
            task.abort();
            let _ = task.await;
        }
    }

    pub async fn get_exp_file(&self, path: &str) -> Result<Vec<u8>, CommandError<ErrorResponse>> {
        let cmd = format!("EXP:READ? -encoding=base64 {}", path);
        let mut reply = self.send_command_bytes(cmd.as_bytes().as_bstr()).await?;
        let mut reply = reply.get_response().await??;

        let x = match reply
            .args
            .pop()
            .ok_or(CommandError::InternalError(anyhow::anyhow!(
                "Invalid response"
            )))? {
            Value::XmlString { value, .. } => value,
            _ => {
                return Err(CommandError::InternalError(anyhow::anyhow!(
                    "Invalid response"
                )))
            }
        };
        BASE64
            .decode(&x)
            .map_err(|e| CommandError::InternalError(anyhow::anyhow!("Invalid response: {}", e)))
    }

    pub async fn get_sds_file(
        &self,
        path: &str,
        runtitle: Option<String>,
    ) -> Result<Vec<u8>, CommandError<ErrorResponse>> {
        let runtitle = match runtitle {
            Some(rt) => rt,
            None => self.get_run_title().await?,
        };
        self.get_exp_file(&format!("{}/apldbio/sds/{}", runtitle, path))
            .await
    }

    pub async fn get_expfile_list(
        &self,
        glob: &str,
    ) -> Result<Vec<String>, CommandError<ErrorResponse>> {
        let cmd = format!("EXP:LIST? {}", glob);
        let mut reply = self.send_command_bytes(cmd.as_bytes().as_bstr()).await?;
        let mut reply = reply.get_response().await??;

        let x = match reply
            .args
            .pop()
            .ok_or(CommandError::InternalError(anyhow::anyhow!(
                "Invalid response"
            )))? {
            Value::XmlString { value, .. } => value,
            _ => {
                return Err(CommandError::InternalError(anyhow::anyhow!(
                    "Invalid response"
                )))
            }
        };
        Ok(x.to_string()
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// Get the current run title from the machine
    pub async fn get_run_title(&self) -> Result<String, CommandError<ErrorResponse>> {
        let mut response = self.send_command_bytes(b"RUNTitle?".as_bstr()).await?;
        let response = response.get_response().await??;

        if response.args.is_empty() {
            return Err(CommandError::InternalError(anyhow::anyhow!(
                "No run title returned"
            )));
        }
        let title = response
            .args
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" ");
        Ok(title.trim_matches('"').to_string())
    }

    pub async fn get_current_run_name(
        &self,
    ) -> Result<Option<String>, CommandError<ErrorResponse>> {
        let title = self.get_run_title().await?;
        Ok((title != "-").then_some(title))
    }

    /// Query the estimated remaining run time in seconds.
    ///
    /// Uses the machine's `REMainingTime?` (`max(0, RunEstimate - RunTime)`).
    /// Returns `Ok(None)` when no estimate is available (e.g. not running, or
    /// the machine returns `"-"`).
    pub async fn get_run_remaining_time(&self) -> Result<Option<i64>, CommandError<ErrorResponse>> {
        let mut response = commands::RemainingTimeQuery.send(self).await?;
        Ok(response.receive_response().await??.0)
    }

    pub async fn get_running_protocol_string(&self) -> Result<String, CommandError<ErrorResponse>> {
        // Check if there's an active run
        let run_name = self.get_current_run_name().await?;
        if run_name.is_none() {
            return Err(CommandError::InternalError(anyhow::anyhow!(
                "No protocol is currently running"
            )));
        }

        // Get protocol content
        let mut response = self
            .send_command_bytes(b"PROT? ${Protocol}".as_bstr())
            .await?;
        let response = response.get_response().await??;
        let protocol_content = response
            .args
            .first()
            .ok_or_else(|| {
                CommandError::InternalError(anyhow::anyhow!("No protocol content returned"))
            })?
            .to_string();

        // Get protocol name, volume, and runmode
        let mut response = self
            .send_command_bytes(b"RET ${Protocol} ${SampleVolume} ${RunMode}".as_bstr())
            .await?;
        let response = response.get_response().await??;
        let parts: Vec<String> = response.args.iter().map(|v| v.to_string()).collect();

        running_protocol_string(&parts, &protocol_content)
    }

    // In [8]: m.run_command("TBC:SETT?")
    // Out[8]: '-Zone1=25 -Zone2=25 -Zone3=25 -Zone4=25 -Zone5=25 -Zone6=25 -Fan1=44 -Cover=105'
    pub async fn get_current_temperature_setpoints(
        &self,
    ) -> Result<(Vec<f64>, Vec<f64>, f64), CommandError<ErrorResponse>> {
        let mut response = self.send_command_bytes(b"TBC:SETT?".as_bstr()).await?;
        let response = response.get_response().await??;
        let setpoints = response.options;
        let zones: Result<Vec<f64>, _> = setpoints
            .iter()
            .filter(|(s, _v)| s.starts_with("Zone"))
            .map(|(_s, v)| {
                v.clone().try_into_f64().map_err(|e| {
                    CommandError::InternalError(anyhow::anyhow!(
                        "Failed to parse zone temperature: {}",
                        e
                    ))
                })
            })
            .collect();
        let fans: Result<Vec<f64>, _> = setpoints
            .iter()
            .filter(|(s, _v)| s.starts_with("Fan"))
            .map(|(_s, v)| {
                v.clone().try_into_f64().map_err(|e| {
                    CommandError::InternalError(anyhow::anyhow!(
                        "Failed to parse fan temperature: {}",
                        e
                    ))
                })
            })
            .collect();
        let cover = setpoints
            .iter()
            .filter(|(s, _v)| s.starts_with("Cover"))
            .map(|(_s, v)| v.clone().try_into_f64())
            .next()
            .ok_or_else(|| {
                CommandError::InternalError(anyhow::anyhow!(
                    "No Cover temperature found in response"
                ))
            })?
            .map_err(|e| {
                CommandError::InternalError(anyhow::anyhow!(
                    "Failed to parse cover temperature: {}",
                    e
                ))
            })?;
        Ok((zones?, fans?, cover))
    }

    pub async fn set_access_level(
        &self,
        level: AccessLevel,
    ) -> Result<(), CommandError<ErrorResponse>> {
        commands::AccessLevelSet::new(level)
            .send(self)
            .await?
            .receive_response()
            .await??;
        Ok(())
    }

    /// Authenticate with the machine using HMAC-MD5 challenge-response.
    ///
    /// A rejected password is returned as `CommandError::CommandError`.
    pub async fn authenticate(&self, password: &str) -> Result<(), CommandError<ErrorResponse>> {
        // The challenge is 32 hex digits. One made only of digits, with at most
        // one `e`, is parsed as a number and its text is lost, so ask for
        // another; each CHAL? replaces the previous challenge.
        const CHALLENGE_ATTEMPTS: usize = 5;
        let mut challenge = None;
        for _ in 0..CHALLENGE_ATTEMPTS {
            let response = self
                .send_command_bytes(b"CHAL?")
                .await?
                .get_response()
                .await??;
            match response.args.first() {
                Some(Value::String(s)) | Some(Value::QuotedString(s)) => {
                    challenge = Some(s.clone());
                    break;
                }
                Some(Value::Int(_)) | Some(Value::Float(_)) => continue,
                other => {
                    return Err(CommandError::InternalError(anyhow::anyhow!(
                        "Unexpected challenge: {:?}",
                        other
                    )))
                }
            }
        }
        let challenge = challenge.ok_or_else(|| {
            CommandError::InternalError(anyhow::anyhow!(
                "No usable challenge after {} attempts",
                CHALLENGE_ATTEMPTS
            ))
        })?;

        let mut mac = HmacMd5::new_from_slice(password.as_bytes())
            .map_err(|e| CommandError::InternalError(anyhow::anyhow!("HMAC error: {}", e)))?;
        mac.update(challenge.as_bytes());
        let auth_response = hex::encode(mac.finalize().into_bytes());

        let auth_cmd = Command::new("AUTH").with_arg(auth_response);
        self.send_command(auth_cmd).await?.get_response().await??;
        Ok(())
    }

    /// Authenticate and set access level in one call.
    pub async fn authenticate_and_set_access_level(
        &self,
        password: &str,
        level: AccessLevel,
    ) -> Result<(), CommandError<ErrorResponse>> {
        self.authenticate(password).await?;
        self.set_access_level(level).await?;
        Ok(())
    }

    pub async fn get_access_level(
        &self,
    ) -> anyhow::Result<AccessLevel, CommandError<ErrorResponse>> {
        let response = commands::AccessLevelQuery
            .send(self)
            .await?
            .receive_response()
            .await??;
        Ok(response)
    }

    /// Abort the current run.
    ///
    /// When `AbortRun` fails in one of the ways described in
    /// [`abort_failed_after_run_aborted`], this waits up to
    /// [`RUN_CONTROL_CONFIRM_TIMEOUT`] for the run to end and then carries
    /// out the cleanup the macro skipped ([`Self::finish_abort_cleanup`]);
    /// if the run does not end, the instrument's error is returned.
    pub async fn abort_current_run(
        &self,
    ) -> Result<Result<(), ErrorResponse>, CommandError<ErrorResponse>> {
        self.abort_run("${RunTitle}").await
    }

    /// Abort the run `run_title`, as [`Self::abort_current_run`] does.
    pub async fn abort_run(
        &self,
        run_title: &str,
    ) -> Result<Result<(), ErrorResponse>, CommandError<ErrorResponse>> {
        let mut response = commands::AbortRun(run_title.to_string()).send(self).await?;
        let error = match response.receive_response().await? {
            Ok(()) => return Ok(Ok(())),
            Err(error) => error,
        };
        if !abort_failed_after_run_aborted(&error.to_string()) {
            return Ok(Err(error));
        }
        let deadline = tokio::time::Instant::now() + RUN_CONTROL_CONFIRM_TIMEOUT;
        while self.get_current_run_name().await?.is_some() {
            if tokio::time::Instant::now() >= deadline {
                return Ok(Err(error));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        warn!("AbortRun failed after the run stopped ({error}); finishing its cleanup");
        self.finish_abort_cleanup().await?;
        Ok(Ok(()))
    }

    /// qslib's own cleanup after an `AbortRun` that failed as described in
    /// [`abort_failed_after_run_aborted`]: clear the background-run ROI
    /// context and abort every remaining flag.
    ///
    /// This is what the end of `AbortRun` does in firmware 1.6.1, and is done
    /// on every version. In 1.3.2 and 1.5.1, `AbortRun` does neither (1.5.1
    /// aborts only the `POSTCOLLECT` flag after the run's). Each flag is given
    /// at most 10 seconds, since `FLAG- -abort` otherwise waits without limit
    /// for the aborted command to finish.
    pub async fn finish_abort_cleanup(&self) -> Result<(), CommandError<ErrorResponse>> {
        self.run_raw(b"VAR- -ignoremissing roicontext").await?;
        let flags = self.run_raw(b"FLAG*").await?.to_bytes();
        for flag in String::from_utf8_lossy(&flags).split_whitespace() {
            // Single quotes keep the instrument from expanding names such as
            // `runflag-<run>-${selfbranch}`.
            self.run_raw(format!(
                "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout '{flag}'"
            ))
            .await?;
        }
        Ok(())
    }

    async fn run_raw(
        &self,
        command: impl Into<BString>,
    ) -> Result<OkResponse, CommandError<ErrorResponse>> {
        Ok(self
            .send_command_bytes(command)
            .await?
            .get_response()
            .await??)
    }

    /// Stop the current run at the end of its current cycle.
    ///
    /// The instrument acknowledges `StopRun` with `NEXT` and replies `OK`
    /// only when the run has stopped, which can be long after. This returns
    /// once the instrument shows that the stop has been requested
    /// ([`commands::StopRequestedQuery`]) or that no run is in progress, and
    /// fails if neither happens within [`RUN_CONTROL_CONFIRM_TIMEOUT`].
    pub async fn stop_current_run(
        &self,
    ) -> Result<Result<(), ErrorResponse>, CommandError<ErrorResponse>> {
        self.stop_run("${RunTitle}").await
    }

    /// Stop the run `run_title`, as [`Self::stop_current_run`] does.
    pub async fn stop_run(
        &self,
        run_title: &str,
    ) -> Result<Result<(), ErrorResponse>, CommandError<ErrorResponse>> {
        let mut response = commands::StopRun(run_title.to_string()).send(self).await?;
        match response.receive_next().await {
            Ok(Ok(())) | Err(ReceiveNextResponseError::UnexpectedOk(_)) => {}
            Ok(Err(error)) | Err(ReceiveNextResponseError::UnexpectedError(error)) => {
                return Ok(Err(error))
            }
            Err(ReceiveNextResponseError::Timeout) => {
                return Err(ReceiveOkResponseError::Timeout.into())
            }
            Err(ReceiveNextResponseError::ConnectionClosed) => {
                return Err(ReceiveOkResponseError::ConnectionClosed.into())
            }
            Err(ReceiveNextResponseError::UnexpectedMessage(message)) => {
                return Err(ReceiveOkResponseError::UnexpectedMessage(message).into())
            }
        }
        let deadline = tokio::time::Instant::now() + RUN_CONTROL_CONFIRM_TIMEOUT;
        loop {
            if self.get_current_run_name().await?.is_none()
                || commands::StopRequestedQuery
                    .send(self)
                    .await?
                    .receive_response()
                    .await??
                    .0
            {
                return Ok(Ok(()));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(CommandError::InternalError(anyhow::anyhow!(
                    "the instrument acknowledged StopRun but did not show the stop as requested"
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// How long the run-control methods of [`QSConnection`] wait for the
/// instrument's run state to confirm a command.
pub const RUN_CONTROL_CONFIRM_TIMEOUT: Duration = Duration::from_secs(30);

/// Whether an `AbortRun` error is one the instrument gives after the run has
/// been aborted, without reaching the end of the macro:
///
/// - an internal error from the macro's `TBC:UNHOLD`, which comes after the
///   run's flag is aborted. When the hold it cancels ends at the same moment,
///   `TBC:UNHOLD` tries to cancel the hold's timer after the timer has fired
///   and been removed, and raises a `KeyError`. This is a race in the
///   instrument's firmware, made likelier by short holds.
/// - `NoSuchFlag`, when the run stops itself at the end of a cycle after
///   `AbortRun` has set `RunControl` but before it aborts the run's flag.
pub fn abort_failed_after_run_aborted(message: &str) -> bool {
    message.contains("Internal error") || message.contains("NoSuchFlag")
}

#[derive(Debug, Error)]
pub enum CommandError<T: From<ErrorResponse>> {
    #[error("Error sending command: {0}")]
    SendCommandError(
        #[source]
        #[from]
        SendCommandError,
    ),
    #[error("Error parsing response: {0}")]
    ParseResponseError(
        #[source]
        #[from]
        ReceiveOkResponseError,
    ),
    #[error("Command error: {0}")]
    CommandError(
        #[source]
        #[from]
        T,
    ),
    #[error("Internal error: {0}")]
    InternalError(#[source] anyhow::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionType {
    SSL,
    TCP,
    Auto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FilterDataFilename {
    pub filterset: FilterPair,
    pub stage: u32,
    pub cycle: u32,
    pub step: u32,
    pub point: u32,
}

impl std::fmt::Display for FilterDataFilename {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "S{:02}_C{:03}_T{:02}_P{:04}_M{}_X{}_filterdata.xml",
            self.stage, self.cycle, self.step, self.point, self.filterset.em, self.filterset.ex
        )
    }
}

impl FilterDataFilename {
    pub fn from_string(s: &str) -> Result<Self, QSConnectionError> {
        let caps = FILTER_DATA_FILENAME_RE.captures(s).ok_or_else(|| {
            QSConnectionError::QS("Invalid filter data filename format".to_string())
        })?;

        Ok(Self {
            stage: caps[1]
                .parse()
                .map_err(|_| QSConnectionError::QS("Invalid stage number".to_string()))?,
            cycle: caps[2]
                .parse()
                .map_err(|_| QSConnectionError::QS("Invalid cycle number".to_string()))?,
            step: caps[3]
                .parse()
                .map_err(|_| QSConnectionError::QS("Invalid step number".to_string()))?,
            point: caps[4]
                .parse()
                .map_err(|_| QSConnectionError::QS("Invalid point number".to_string()))?,
            filterset: FilterPair::from_string(&format!("x{}-m{}", &caps[6], &caps[5]))?,
        })
    }

    pub fn is_same_point(&self, other: &FilterDataFilename) -> bool {
        self.stage == other.stage
            && self.cycle == other.cycle
            && self.step == other.step
            && self.point == other.point
    }
}

impl TryFrom<FilterDataFilename> for String {
    type Error = QSConnectionError;

    fn try_from(value: FilterDataFilename) -> Result<Self, Self::Error> {
        Ok(value.to_string())
    }
}

/// Excitation and emission filter numbers from a filter data file name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FilterPair {
    pub em: u8,
    pub ex: u8,
}

impl FilterPair {
    pub fn from_string(s: &str) -> Result<Self, QSConnectionError> {
        let caps = FILTER_SET_RE
            .captures(s)
            .ok_or_else(|| QSConnectionError::QS("Invalid filter set format".to_string()))?;

        Ok(Self {
            ex: caps[1].parse().map_err(|_| {
                QSConnectionError::QS("Invalid excitation filter number".to_string())
            })?,
            em: caps[2]
                .parse()
                .map_err(|_| QSConnectionError::QS("Invalid emission filter number".to_string()))?,
        })
    }
}
impl std::fmt::Display for FilterPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "x{}-m{}", self.ex, self.em)
    }
}

/// Build a `PROT` command from the `RET ${Protocol} ${SampleVolume} ${RunMode}`
/// reply fields and the protocol body.
fn running_protocol_string(
    parts: &[String],
    protocol_content: &str,
) -> Result<String, CommandError<ErrorResponse>> {
    let [protocol_name, sample_volume, run_mode] = parts else {
        return Err(CommandError::InternalError(anyhow::anyhow!(
            "Could not read the running protocol name, sample volume and run mode \
             (RET command returned {} values instead of 3)",
            parts.len()
        )));
    };
    Ok(commands::running_protocol_command(
        protocol_name,
        sample_volume,
        run_mode,
        protocol_content,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    /// Serve CHAL? with `challenges` in turn, and accept AUTH only for the
    /// HMAC of the last challenge sent.
    async fn auth_server(challenges: Vec<&'static str>, password: &'static str) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            stream
                .write_all(
                    b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n",
                )
                .await
                .unwrap();
            let mut challenges = challenges.into_iter();
            let mut current = None;
            let mut line = String::new();
            while stream.read_line(&mut line).await.unwrap() > 0 {
                let (id, command) = line.trim_end().split_once(' ').unwrap();
                let reply = if command == "CHAL?" {
                    let challenge = challenges.next().unwrap();
                    current = Some(challenge);
                    format!("OK {id} {challenge}\n")
                } else if let Some(digest) = command.strip_prefix("AUTH ") {
                    let mut mac = HmacMd5::new_from_slice(password.as_bytes()).unwrap();
                    mac.update(current.unwrap().as_bytes());
                    if digest == hex::encode(mac.finalize().into_bytes()) {
                        format!("OK {id}\n")
                    } else {
                        format!("ERRor {id} [AuthError] Authentication failed\n")
                    }
                } else {
                    format!("OK {id}\n")
                };
                stream.write_all(reply.as_bytes()).await.unwrap();
                line.clear();
            }
        });
        port
    }

    /// Answer each command with the line `reply` gives for it, where `{id}`
    /// is replaced by the command's identifier; record the commands.
    async fn scripted_server(
        reply: impl Fn(&str) -> String + Send + 'static,
    ) -> (u16, Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let commands = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = commands.clone();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            stream
                .write_all(
                    b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n",
                )
                .await
                .unwrap();
            let mut line = String::new();
            while stream.read_line(&mut line).await.unwrap() > 0 {
                let (id, command) = line.trim_end().split_once(' ').unwrap();
                recorded.lock().unwrap().push(command.to_string());
                let reply = reply(command).replace("{id}", id);
                stream.write_all(reply.as_bytes()).await.unwrap();
                line.clear();
            }
        });
        (port, commands)
    }

    #[tokio::test]
    async fn abort_run_finishes_cleanup_after_failing_once_the_run_is_aborted() {
        for error in [
            "Internal error: <quote.error>KeyError</quote.error>",
            "[NoSuchFlag] --> No flag is currently pending",
        ] {
            let (port, commands) = scripted_server(move |command| match command {
                command if command.starts_with("AbortRun") => format!("ERRor {{id}} {error}\n"),
                "RUNTitle?" => "OK {id} -\n".to_string(),
                "FLAG*" => "OK {id} covermotion runflag-x-${selfbranch}\n".to_string(),
                _ => "OK {id}\n".to_string(),
            })
            .await;
            let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
            assert!(matches!(connection.abort_current_run().await, Ok(Ok(()))));
            let commands = commands.lock().unwrap();
            assert_eq!(
                commands
                    .iter()
                    .filter(|command| command.starts_with("AbortRun"))
                    .count(),
                1
            );
            assert_eq!(
                commands[commands.len() - 4..],
                [
                    "VAR- -ignoremissing roicontext",
                    "FLAG*",
                    "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout 'covermotion'",
                    "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout 'runflag-x-${selfbranch}'",
                ]
            );
        }
    }

    #[tokio::test]
    async fn abort_run_returns_other_errors_without_cleanup() {
        let (port, commands) = scripted_server(|command| match command {
            command if command.starts_with("AbortRun") => {
                "ERRor {id} [NotRunning] No such run\n".to_string()
            }
            _ => "OK {id}\n".to_string(),
        })
        .await;
        let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        match connection.abort_current_run().await {
            Ok(Err(error)) => assert_eq!(error.error, "NotRunning"),
            other => panic!("unexpected result: {other:?}"),
        }
        assert_eq!(*commands.lock().unwrap(), ["AbortRun ${RunTitle}"]);
    }

    #[tokio::test]
    async fn stop_run_returns_once_the_stop_is_requested() {
        // The instrument replies OK only at the end of the cycle; here never.
        let (port, commands) = scripted_server(|command| match command {
            command if command.starts_with("StopRun") => "NEXT {id}\n".to_string(),
            "RUNTitle?" => "OK {id} run1\n".to_string(),
            "RET ${RunControl:--}" => "OK {id} Stopped\n".to_string(),
            _ => "OK {id}\n".to_string(),
        })
        .await;
        let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        let stopped = timeout(Duration::from_secs(5), connection.stop_current_run())
            .await
            .unwrap();
        assert!(matches!(stopped, Ok(Ok(()))), "{stopped:?}");
        assert_eq!(
            *commands.lock().unwrap(),
            ["StopRun ${RunTitle}", "RUNTitle?", "RET ${RunControl:--}"]
        );
    }

    #[tokio::test]
    async fn stop_run_returns_a_rejection() {
        let (port, _) = scripted_server(|command| match command {
            command if command.starts_with("StopRun") => {
                "ERRor {id} [NotRunning] No such run\n".to_string()
            }
            _ => "OK {id}\n".to_string(),
        })
        .await;
        let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        match connection.stop_current_run().await {
            Ok(Err(error)) => assert_eq!(error.error, "NotRunning"),
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_authenticate_replaces_numeric_challenges() {
        let numeric = [
            "00012345678901234567890123456789",
            "12345e7890123456789012345678901",
        ];
        for challenge in numeric {
            let value = Value::parse(&mut challenge.as_bytes()).unwrap();
            assert!(matches!(value, Value::Float(_)), "{challenge}: {value:?}");
        }
        let port = auth_server(
            vec![numeric[0], numeric[1], "0a12345678901234567890123456789f"],
            "secret",
        )
        .await;
        let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        connection.authenticate("secret").await.unwrap();
    }

    #[tokio::test]
    async fn test_authenticate_wrong_password_is_command_error() {
        let port = auth_server(vec!["0a12345678901234567890123456789f"], "secret").await;
        let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        match connection.authenticate("wrong").await {
            Err(CommandError::CommandError(error)) => assert_eq!(error.error, "AuthError"),
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[test]
    fn running_protocol_string_quotes_name() {
        let parts = ["my protocol", "25", "standard"].map(String::from);
        let prot = running_protocol_string(&parts, "STAGE 1 S <multiline.stage>").unwrap();
        assert_eq!(
            prot,
            "PROT -volume=25 -runmode=standard \"my protocol\" <multiline.protocol>\n\
             STAGE 1 S <multiline.stage>\n</multiline.protocol>"
        );
        let parts = ["plain_name", "25", "standard"].map(String::from);
        assert!(running_protocol_string(&parts, "")
            .unwrap()
            .starts_with("PROT -volume=25 -runmode=standard plain_name <multiline.protocol>"));
    }

    #[test]
    fn running_protocol_string_requires_three_fields() {
        for parts in [
            vec!["only", "two"],
            vec!["my", "protocol", "25", "standard"],
        ] {
            let parts: Vec<String> = parts.into_iter().map(String::from).collect();
            assert!(running_protocol_string(&parts, "").is_err());
        }
    }

    #[tokio::test]
    async fn greeting_read_preserves_following_response_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream
                .write_all(
                    b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\nOK 0 ",
                )
                .await
                .unwrap();

            let mut command = Vec::new();
            loop {
                let mut byte = [0_u8; 1];
                assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
                command.push(byte[0]);
                if byte[0] == b'\n' {
                    break;
                }
            }
            assert_eq!(command, b"0 TEST\n");
            stream.write_all(b"done\n").await.unwrap();
        });

        let connection = QSConnection::connect_tcp("127.0.0.1", address.port())
            .await
            .unwrap();
        let mut response = connection.send_command_bytes(b"TEST").await.unwrap();
        let response = response
            .get_response_with_timeout(Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.args[0].to_string(), "done");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn raw_reply_is_the_final_line_as_received() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream
                .write_all(
                    b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n",
                )
                .await
                .unwrap();
            let mut byte = [0_u8; 1];
            while stream.read(&mut byte).await.unwrap() == 1 && byte[0] != b'\n' {}
            stream
                .write_all(b"NEXT 0\nOK 0 Closed 007 1.50\n")
                .await
                .unwrap();
        });

        let connection = QSConnection::connect_tcp("127.0.0.1", address.port())
            .await
            .unwrap();
        let (mut response, raw) = connection
            .send_command_bytes_with_raw_reply(b"TEST")
            .await
            .unwrap();
        response
            .get_response_with_timeout(Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw.await.unwrap(), b"OK 0 Closed 007 1.50\n");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn abort_waits_beyond_the_ordinary_first_reply_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream
                .write_all(
                    b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n",
                )
                .await
                .unwrap();
            let mut stream = BufReader::new(stream);
            for command in ["AbortRun sample", "aBoRtRuN ${RunTitle}"] {
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let (id, sent_command) = line.trim_end().split_once(' ').unwrap();
                assert_eq!(sent_command, command);
                tokio::time::sleep(Duration::from_millis(50)).await;
                stream
                    .get_mut()
                    .write_all(format!("OK {id}\n").as_bytes())
                    .await
                    .unwrap();
            }
        });

        let mut connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        connection.initial_timeout = Duration::from_millis(10);
        connection.abort_run("sample").await.unwrap().unwrap();
        let mut raw = connection
            .send_command_bytes(b"aBoRtRuN ${RunTitle}")
            .await
            .unwrap();
        assert_eq!(raw.initial_timeout, Some(ABORT_RUN_TIMEOUT));
        raw.get_response().await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn abort_reply_after_a_message_with_an_object_repr_is_delivered() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream
                .write_all(
                    b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n",
                )
                .await
                .unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let (id, _) = line.trim_end().split_once(' ').unwrap();
            stream
                .get_mut()
                .write_all(
                    format!(
                        "MESSage Error 1795573759.736 Exception occured in abort action <built-in method release of thread.lock object at 0x1651b258>(){{}}: [error] release unlocked lock\nOK {id}\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            // Keep the connection open, as the instrument does.
            let mut rest = String::new();
            let _ = stream.read_line(&mut rest).await;
        });

        let connection = QSConnection::connect_tcp("127.0.0.1", port).await.unwrap();
        let mut response = connection
            .send_command_bytes(b"AbortRun sample")
            .await
            .unwrap();
        response
            .get_response_with_timeout(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        connection.close().await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn server_tunnel_uses_the_versioned_authenticated_route() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut byte = [0_u8; 1];
            while !request.ends_with(b"\r\n\r\n") {
                assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
                request.push(byte[0]);
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /api/v1/scpi/tunnel HTTP/1.1\r\n"));
            assert!(request.contains("Authorization: Bearer tunnel-secret\r\n"));
            stream
                .write_all(
                    b"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: qslib-scpi\r\n\r\nREADy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n",
                )
                .await
                .unwrap();

            let mut command = Vec::new();
            loop {
                assert_eq!(stream.read(&mut byte).await.unwrap(), 1);
                command.push(byte[0]);
                if byte[0] == b'\n' {
                    break;
                }
            }
            assert_eq!(command, b"0 TEST\n");
            stream.write_all(b"OK 0 tunnelled\n").await.unwrap();
        });

        let connection =
            QSConnection::connect_server_tunnel("127.0.0.1", address.port(), Some("tunnel-secret"))
                .await
                .unwrap();
        let mut response = connection.send_command_bytes(b"TEST").await.unwrap();
        let response = response
            .get_response_with_timeout(Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.args[0].to_string(), "tunnelled");
        connection.close().await;
        server.await.unwrap();
    }

    #[test]
    fn server_tunnel_response_requires_exact_status_and_upgrade_headers() {
        assert!(validate_tunnel_response(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: keep-alive, Upgrade\r\nUpgrade: qslib-scpi\r\n\r\n"
        )
        .is_ok());
        assert!(validate_tunnel_response(
            b"HTTP/1.1 200 text containing 101 here\r\nConnection: Upgrade\r\nUpgrade: qslib-scpi\r\n\r\n"
        )
        .is_err());
        assert!(validate_tunnel_response(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: keep-alive\r\nUpgrade: qslib-scpi\r\n\r\n"
        )
        .is_err());
    }

    #[tokio::test]
    async fn server_tunnel_rejects_header_injection_before_connecting() {
        let error = match QSConnection::connect_server_tunnel(
            "127.0.0.1\r\nX-Injected: yes",
            7500,
            Some("token"),
        )
        .await
        {
            Ok(_) => panic!("unsafe host was accepted"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("not safe"));

        let error =
            match QSConnection::connect_server_tunnel("127.0.0.1", 7500, Some("token\r\ninjected"))
                .await
            {
                Ok(_) => panic!("unsafe token was accepted"),
                Err(error) => error,
            };
        assert!(error.to_string().contains("not safe"));
    }

    #[test]
    fn test_filter_data_filename_roundtrip() {
        let filename = "S01_C001_T01_P0001_M4_X1_filterdata.xml";
        let parsed = FilterDataFilename::from_string(filename).unwrap();
        assert_eq!(parsed.stage, 1);
        assert_eq!(parsed.cycle, 1);
        assert_eq!(parsed.step, 1);
        assert_eq!(parsed.point, 1);
        assert_eq!(parsed.filterset.em, 4);
        assert_eq!(parsed.filterset.ex, 1);
        assert_eq!(parsed.to_string(), filename);
    }

    #[test]
    fn test_filter_data_filename_invalid() {
        assert!(FilterDataFilename::from_string("not_a_valid_filename.xml").is_err());
        assert!(FilterDataFilename::from_string("").is_err());
    }

    #[test]
    fn test_filter_data_filename_is_same_point() {
        let f1 =
            FilterDataFilename::from_string("S01_C001_T01_P0001_M4_X1_filterdata.xml").unwrap();
        let f2 =
            FilterDataFilename::from_string("S01_C001_T01_P0001_M5_X2_filterdata.xml").unwrap();
        assert!(f1.is_same_point(&f2));
    }

    #[test]
    fn test_filter_data_filename_different_point() {
        let f1 =
            FilterDataFilename::from_string("S01_C001_T01_P0001_M4_X1_filterdata.xml").unwrap();
        let f2 =
            FilterDataFilename::from_string("S01_C002_T01_P0001_M4_X1_filterdata.xml").unwrap();
        assert!(!f1.is_same_point(&f2));
    }

    #[test]
    fn test_filter_set_roundtrip() {
        let fs = FilterPair::from_string("x1-m4").unwrap();
        assert_eq!(fs.ex, 1);
        assert_eq!(fs.em, 4);
        assert_eq!(fs.to_string(), "x1-m4");
    }

    #[test]
    fn test_filter_set_invalid() {
        assert!(FilterPair::from_string("bad").is_err());
        assert!(FilterPair::from_string("").is_err());
        assert!(FilterPair::from_string("x-m").is_err());
    }

    #[test]
    fn test_filter_data_filename_display() {
        let fdf = FilterDataFilename {
            stage: 2,
            cycle: 15,
            step: 3,
            point: 42,
            filterset: FilterPair { em: 4, ex: 1 },
        };
        assert_eq!(
            format!("{}", fdf),
            "S02_C015_T03_P0042_M4_X1_filterdata.xml"
        );
    }
}
