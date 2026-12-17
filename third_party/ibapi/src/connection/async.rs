//! Asynchronous connection implementation

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use log::{debug, info};
use prost::Message;
use tokio::sync::{broadcast, Mutex};

use super::common::{
    parse_connection_time, parse_raw_message, require_protobuf_support, AccountInfo, ConnectionHandler, ConnectionProtocol, StartupHandshakeContext,
    StartupMessage,
};
use super::ConnectionMetadata;
use crate::errors::Error;
use crate::messages::{encode_protobuf_message, encode_raw_length, IncomingMessages, Notice, OutgoingMessages, ResponseMessage, PROTOBUF_MSG_ID};
use crate::proto::{ConfigRequest, ConfigResponse, ErrorMessage};
use crate::trace;
use crate::transport::common::{FibonacciBackoff, MAX_RECONNECT_ATTEMPTS};
use crate::transport::r#async::{AsyncStream, AsyncTcpSocket};
use crate::transport::recorder::MessageRecorder;

type Response = Result<ResponseMessage, Error>;

#[derive(Default)]
pub(crate) struct SessionPolicy {
    pub(crate) terminal_notice: Option<fn(i32) -> bool>,
    pub(crate) private: bool,
}

// Reserved for the handshake, before the client starts allocating request IDs.
const READ_ONLY_CONFIG_REQUEST_ID: i32 = 0;

fn private_request_allowed(data: &[u8]) -> bool {
    use OutgoingMessages::*;
    const ALLOWED: &[OutgoingMessages] = &[
        ReqConfig,
        RequestManagedAccounts,
        RequestCurrentTime,
        RequestMarketDataType,
        RequestContractData,
        CancelContractData,
        RequestSecurityDefinitionOptionalParameters,
        RequestMarketData,
        CancelMarketData,
        RequestScannerParameters,
        RequestScannerSubscription,
        CancelScannerSubscription,
        RequestMarketDepth,
        CancelMarketDepth,
        RequestHistoricalData,
        CancelHistoricalData,
        RequestHistoricalTicks,
        CancelHistoricalTicks,
    ];
    data.first_chunk::<4>().is_some_and(|header| {
        let code = i32::from_be_bytes(*header);
        ALLOWED.iter().any(|kind| *kind as i32 + PROTOBUF_MSG_ID == code)
    })
}

fn private_notice(message: ResponseMessage) -> Result<ResponseMessage, Error> {
    let mut notice = ErrorMessage::decode(message.require_proto()?)?;
    // These overloaded codes need more than the numeric code for finance's
    // historical request classifications. Emit only fixed descriptions.
    let text = notice.error_msg.take().unwrap_or_default().to_ascii_lowercase();
    let known = ["pacing", "expired", "permission", "not subscribed", "query returned no data", "no data"];
    notice.error_msg = if matches!(notice.error_code, Some(162 | 165 | 166)) {
        Some(known.into_iter().filter(|kind| text.contains(kind)).collect::<Vec<_>>().join(", "))
    } else {
        None
    };
    notice.advanced_order_reject_json = None;
    Ok(ResponseMessage::from_protobuf(IncomingMessages::Error as i32, notice.encode_to_vec()))
}

/// Asynchronous connection to TWS, generic over the underlying `AsyncStream`.
/// The default `AsyncTcpSocket` is the production wiring; tests can substitute
/// an in-memory stream to drive the bus deterministically.
pub struct AsyncConnection<S: AsyncStream = AsyncTcpSocket> {
    pub(crate) client_id: i32,
    pub(crate) socket: S,
    pub(crate) connection_metadata: Mutex<ConnectionMetadata>,
    pub(crate) server_version_cache: AtomicI32,
    pub(crate) recorder: MessageRecorder,
    pub(crate) connection_handler: ConnectionHandler,
    /// Optional typed-message callback supplied via [`ClientBuilder::startup_callback`].
    /// Fires on initial handshake *and* every auto-reconnect handshake.
    startup_callback: Option<Arc<dyn Fn(StartupMessage) + Send + Sync>>,
    /// Fan-out for unrouted notices. Shared with the bus (the bus reads via
    /// `self.connection.notice_sender`) and any pre-bound `NoticeStream` the
    /// user obtained from `ClientBuilder::connect_with_notice_stream`.
    pub(crate) notice_sender: broadcast::Sender<Notice>,
    pub(crate) session_policy: SessionPolicy,
}

impl<S: AsyncStream> std::fmt::Debug for AsyncConnection<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncConnection")
            .field("client_id", &self.client_id)
            .field("server_version_cache", &self.server_version_cache.load(Ordering::Acquire))
            .field("startup_callback", &self.startup_callback.is_some())
            .finish()
    }
}

impl AsyncConnection<AsyncTcpSocket> {
    /// Create a connection from explicit pieces handed in by the builder.
    ///
    /// `notice_sender` is shared with any pre-bound `NoticeStream`; the builder
    /// allocates the broadcast channel before calling here. Persists across
    /// reconnects.
    pub(crate) async fn with_pieces(
        address: &str,
        client_id: i32,
        tcp_no_delay: bool,
        session_policy: SessionPolicy,
        startup_callback: Option<Arc<dyn Fn(StartupMessage) + Send + Sync>>,
        notice_sender: broadcast::Sender<Notice>,
    ) -> Result<Self, Error> {
        let socket = AsyncTcpSocket::connect(address, tcp_no_delay).await?;
        let recorder = if session_policy.private {
            MessageRecorder::new(false, String::new())
        } else {
            MessageRecorder::from_env()
        };
        let mut connection = Self::with_socket(socket, client_id, startup_callback, notice_sender, recorder);
        connection.session_policy = session_policy;
        connection.establish_connection().await?;
        Ok(connection)
    }
}

impl<S: AsyncStream> AsyncConnection<S> {
    pub(crate) fn with_socket(
        socket: S,
        client_id: i32,
        startup_callback: Option<Arc<dyn Fn(StartupMessage) + Send + Sync>>,
        notice_sender: broadcast::Sender<Notice>,
        recorder: MessageRecorder,
    ) -> Self {
        Self {
            client_id,
            socket,
            connection_metadata: Mutex::new(ConnectionMetadata {
                client_id,
                ..Default::default()
            }),
            server_version_cache: AtomicI32::new(0),
            recorder,
            connection_handler: ConnectionHandler::default(),
            startup_callback,
            notice_sender,
            session_policy: SessionPolicy::default(),
        }
    }

    /// Build a connection over an arbitrary `AsyncStream` without performing
    /// the handshake. For tests; the production path uses `with_pieces` which
    /// runs `establish_connection` immediately after construction.
    #[cfg(test)]
    pub(crate) fn stubbed(socket: S, client_id: i32) -> Self {
        let (notice_sender, _) = broadcast::channel(crate::transport::r#async::BROADCAST_CHANNEL_CAPACITY);
        Self::with_socket(socket, client_id, None, notice_sender, MessageRecorder::new(false, String::new()))
    }

    /// Pin a post-handshake server version on a stubbed connection so
    /// `parse_raw_message` sees frames in the binary-text-payload / proto
    /// regime without going through `establish_connection`.
    #[cfg(test)]
    pub(crate) fn set_server_version_for_test(&self, server_version: i32) {
        self.server_version_cache.store(server_version, Ordering::Release);
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn replay(socket: S, client_id: i32, server_version: i32) -> Self {
        let (notices, _) = broadcast::channel(crate::transport::r#async::BROADCAST_CHANNEL_CAPACITY);
        let connection = Self::with_socket(socket, client_id, None, notices, MessageRecorder::new(false, String::new()));
        connection.server_version_cache.store(server_version, Ordering::Release);
        connection
    }

    fn handshake_context(&self) -> StartupHandshakeContext<'_> {
        StartupHandshakeContext {
            startup: self.startup_callback.as_deref(),
            notice_sink: &self.notice_sender,
        }
    }

    /// Get a copy of the connection metadata
    pub async fn connection_metadata(&self) -> ConnectionMetadata {
        let mut metadata = self.connection_metadata.lock().await.clone();
        metadata.server_version = self.server_version_cache.load(Ordering::Acquire);
        metadata
    }

    /// Get the server version (lock-free; cached after handshake)
    pub(crate) fn server_version(&self) -> i32 {
        self.server_version_cache.load(Ordering::Acquire)
    }

    /// Reconnect to TWS with fibonacci backoff. Replays the handshake and
    /// re-fires the persisted startup / notice callbacks.
    pub async fn reconnect(&self) -> Result<(), Error> {
        let mut backoff = FibonacciBackoff::new(30);

        for i in 0..MAX_RECONNECT_ATTEMPTS {
            let next_delay = backoff.next_delay();
            info!("next reconnection attempt in {next_delay:#?}");

            self.socket.sleep(next_delay).await;

            match self.socket.reconnect().await {
                Ok(_) => {
                    info!("reconnected !!!");
                    self.reset_connection_metadata().await;
                    self.establish_connection().await?;
                    return Ok(());
                }
                Err(e) => {
                    info!("reconnection attempt {}/{} failed: {e}", i + 1, MAX_RECONNECT_ATTEMPTS);
                }
            }
        }

        Err(Error::ConnectionFailed)
    }

    async fn reset_connection_metadata(&self) {
        self.server_version_cache.store(0, Ordering::Release);

        let mut connection_metadata = self.connection_metadata.lock().await;
        *connection_metadata = ConnectionMetadata {
            client_id: self.client_id,
            ..Default::default()
        };
    }

    /// Establish connection to TWS
    pub(crate) async fn establish_connection(&self) -> Result<(), Error> {
        self.handshake().await?;
        require_protobuf_support(self.server_version())?;
        self.start_api().await?;
        self.receive_account_info().await?;
        if self.session_policy.private && self.server_version() >= crate::server_versions::CONFIG {
            self.check_read_only_config().await?;
        }
        Ok(())
    }

    async fn check_read_only_config(&self) -> Result<(), Error> {
        let request = ConfigRequest {
            req_id: Some(READ_ONLY_CONFIG_REQUEST_ID),
        };
        let data = encode_protobuf_message(OutgoingMessages::ReqConfig as i32, &request.encode_to_vec());
        self.write_message(&data).await?;
        loop {
            let message = self.read_message().await?;
            match message.message_type() {
                IncomingMessages::ConfigResponse => {
                    let config = ConfigResponse::decode(message.require_proto()?)?;
                    if config.req_id == Some(READ_ONLY_CONFIG_REQUEST_ID) {
                        return Ok(());
                    }
                }
                IncomingMessages::Error => {
                    let notice = Notice::from(&message);
                    if self.session_policy.terminal_notice.is_some_and(|matches| matches(notice.code)) {
                        return Err(Error::Notice(notice));
                    }
                    let error = ErrorMessage::decode(message.require_proto()?)?;
                    if error.id == Some(READ_ONLY_CONFIG_REQUEST_ID) {
                        // This gateway does not expose its setting to this client.
                        return Ok(());
                    }
                    self.handshake_context().notice_sink.deliver(notice);
                }
                _ => {}
            }
        }
    }

    /// Write a protobuf message to the connection
    pub(crate) async fn write_message(&self, data: &[u8]) -> Result<(), Error> {
        if self.session_policy.private {
            if !private_request_allowed(data) {
                return Err(Error::InvalidArgument("IB_PRIVATE_REQUEST_REJECTED".into()));
            }
        } else {
            self.recorder.record_request(data);
            debug!("-> {:?}", data);
        }

        self.write_raw(data).await
    }

    /// Read a message from the connection
    pub(crate) async fn read_message(&self) -> Response {
        let data = self.socket.read_message().await?;

        let (message, trace_str) = parse_raw_message(&data, !self.session_policy.private)?;

        if self.session_policy.private {
            match message.message_type() {
                IncomingMessages::Error => return private_notice(message),
                IncomingMessages::ConfigResponse => {
                    let config = ConfigResponse::decode(message.require_proto()?)?;
                    if config.api.and_then(|api| api.settings).and_then(|settings| settings.read_only_api) == Some(false) {
                        return Err(Error::WritableApi);
                    }
                    let response = ConfigResponse {
                        req_id: config.req_id,
                        ..Default::default()
                    };
                    return Ok(ResponseMessage::from_protobuf(
                        IncomingMessages::ConfigResponse as i32,
                        response.encode_to_vec(),
                    ));
                }
                _ => {}
            }
            return Ok(message);
        }

        if let Some(raw_string) = trace_str {
            if log::log_enabled!(log::Level::Debug) {
                trace::record_response(raw_string).await;
            }
        }

        self.recorder.record_response(&message);

        Ok(message)
    }

    /// Write raw bytes with a length prefix
    pub(crate) async fn write_raw(&self, data: &[u8]) -> Result<(), Error> {
        let packet = encode_raw_length(data);
        self.socket.write_all(&packet).await?;
        Ok(())
    }

    // sends server handshake
    pub(crate) async fn handshake(&self) -> Result<(), Error> {
        let handshake = self.connection_handler.format_handshake();
        debug!("-> handshake: {handshake:?}");

        self.socket.write_all(&handshake).await?;

        // Read handshake response as raw text, bypassing parse_raw_message
        // which would misinterpret it as binary when server_version >= PROTOBUF (on reconnect).
        let ack: Result<ResponseMessage, Error> = match self.socket.read_message().await {
            Ok(data) => {
                let raw_string = String::from_utf8_lossy(&data).into_owned();
                Ok(ResponseMessage::from(&raw_string))
            }
            Err(err) => Err(err),
        };

        let mut connection_metadata = self.connection_metadata.lock().await;

        match ack {
            Ok(mut response) => {
                let handshake_data = self.connection_handler.parse_handshake_response(&mut response)?;
                self.server_version_cache.store(handshake_data.server_version, Ordering::Release);

                let (time, tz) = parse_connection_time(&handshake_data.server_time)?;
                connection_metadata.connection_time = time;
                connection_metadata.time_zone = tz;
            }
            Err(Error::Io(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(Error::ConnectionRejected(format!(
                    "server may be rejecting connections from this host: {err}"
                )));
            }
            Err(err) => {
                return Err(err);
            }
        }
        Ok(())
    }

    // asks server to start processing messages
    pub(crate) async fn start_api(&self) -> Result<(), Error> {
        let server_version = self.server_version();
        let data = self.connection_handler.format_start_api(self.client_id, server_version);
        self.write_raw(&data).await?;
        Ok(())
    }

    // Fetches next order id and managed accounts.
    pub(crate) async fn receive_account_info(&self) -> Result<(), Error> {
        let mut account_info = AccountInfo::default();

        let mut attempts = 0;
        const MAX_ATTEMPTS: i32 = 100;
        let ctx = self.handshake_context();
        let server_version = self.server_version();
        loop {
            let mut message = self.read_message().await?;
            if message.message_type() == crate::messages::IncomingMessages::Error {
                if let Some(matches) = self.session_policy.terminal_notice {
                    let notice = Notice::from(&message);
                    if matches(notice.code) {
                        return Err(Error::Notice(notice));
                    }
                }
            }
            let info = self.connection_handler.parse_account_info(server_version, &mut message, &ctx)?;

            // Merge received info
            if info.next_order_id.is_some() {
                account_info.next_order_id = info.next_order_id;
            }
            if info.managed_accounts.is_some() {
                account_info.managed_accounts = info.managed_accounts;
            }

            attempts += 1;
            if (account_info.next_order_id.is_some() && account_info.managed_accounts.is_some()) || attempts > MAX_ATTEMPTS {
                break;
            }
        }

        // Update connection metadata
        let mut connection_metadata = self.connection_metadata.lock().await;
        if let Some(next_order_id) = account_info.next_order_id {
            connection_metadata.next_order_id = next_order_id;
        }
        if let Some(managed_accounts) = account_info.managed_accounts {
            connection_metadata.managed_accounts = managed_accounts;
        }

        Ok(())
    }
}
