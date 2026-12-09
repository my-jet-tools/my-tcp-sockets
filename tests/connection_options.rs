//! Server/client options: dead disconnect timeout, send buffer limit, send backpressure.
//! Real sockets on 127.0.0.1; the peer is a bare tokio stream, so the test decides
//! whether it writes, reads or stays silent.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use my_tcp_sockets::{
    socket_reader::{ReadingTcpContractFail, SocketReader},
    tcp_connection::{TcpConnectionStates, TcpSocketConnection},
    SocketEventCallback, TcpClient, TcpClientSocketSettings, TcpContract, TcpSerializerFactory,
    TcpSerializerState, TcpServer, TcpServerBuilder, TcpSocketSerializer, TcpWriteBuffer,
    TlsSettings,
};
use rust_extensions::{date_time::DateTimeAsMicroseconds, Logger};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};

// ---------- protocol: i32 length + bytes ----------

#[derive(Debug)]
struct Frame(Vec<u8>);

impl TcpContract for Frame {
    fn is_ping(&self) -> bool {
        false
    }

    fn is_pong(&self) -> bool {
        false
    }
}

struct State;

impl TcpSerializerState<Frame> for State {
    fn is_tcp_contract_related_to_metadata(&self, _: &Frame) -> bool {
        false
    }

    fn apply_tcp_contract(&mut self, _: &Frame) {}
}

struct Serializer;

#[async_trait]
impl TcpSocketSerializer<Frame, State> for Serializer {
    fn serialize(&self, out: &mut impl TcpWriteBuffer, contract: &Frame, _: &State) {
        out.write_byte_array(&contract.0);
    }

    fn get_ping(&self, _: Option<Duration>) -> Frame {
        Frame(Vec::new())
    }

    async fn deserialize<TSocketReader: Send + Sync + 'static + SocketReader>(
        &mut self,
        socket_reader: &mut TSocketReader,
        _: &State,
    ) -> Result<Frame, ReadingTcpContractFail> {
        Ok(Frame(socket_reader.read_byte_array().await?))
    }
}

struct Factory;

#[async_trait]
impl TcpSerializerFactory<Frame, Serializer, State> for Factory {
    async fn create_serializer(&self) -> Serializer {
        Serializer
    }

    async fn create_serializer_state(&self) -> State {
        State
    }
}

type Connection = TcpSocketConnection<Frame, Serializer, State>;

enum Event {
    Connected(Arc<Connection>),
    Payload,
    Disconnected,
}

#[derive(Clone)]
struct Callback {
    events: mpsc::UnboundedSender<Event>,
    /// Set on the connection when a payload arrives, the way a FIX acceptor does on Logon.
    timeout_on_payload: Option<Option<Duration>>,
}

#[async_trait]
impl SocketEventCallback<Frame, Serializer, State> for Callback {
    async fn connected(&mut self, connection: Arc<Connection>) {
        let _ = self.events.send(Event::Connected(connection));
    }

    async fn disconnected(&mut self, _: Arc<Connection>) {
        let _ = self.events.send(Event::Disconnected);
    }

    async fn payload(&mut self, connection: &Arc<Connection>, _: Frame) {
        if let Some(timeout) = self.timeout_on_payload {
            connection.set_dead_disconnect_timeout(timeout);
        }

        let _ = self.events.send(Event::Payload);
    }
}

#[derive(Default)]
struct TestLogger {
    warnings: Mutex<Vec<String>>,
}

impl TestLogger {
    fn warnings(&self) -> Vec<String> {
        self.warnings.lock().unwrap().clone()
    }
}

impl Logger for TestLogger {
    fn write_info(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}

    fn write_warning(&self, _: String, message: String, _: Option<HashMap<String, String>>) {
        self.warnings.lock().unwrap().push(message);
    }

    fn write_error(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}

    fn write_fatal_error(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}

    fn write_debug_info(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}
}

// ---------- harness ----------

const WAIT: Duration = Duration::from_secs(5);
const SHORT_TIMEOUT: Duration = Duration::from_millis(300);
/// Several times SHORT_TIMEOUT: long enough to see that nothing closes the connection.
const QUIET_PERIOD: Duration = Duration::from_millis(1500);

struct Events(mpsc::UnboundedReceiver<Event>);

impl Events {
    async fn next(&mut self, within: Duration) -> Option<Event> {
        tokio::time::timeout(within, self.0.recv()).await.ok().flatten()
    }

    async fn connected(&mut self) -> Arc<Connection> {
        match self.next(WAIT).await {
            Some(Event::Connected(connection)) => connection,
            _ => panic!("no connection"),
        }
    }

    async fn payload(&mut self) {
        assert!(matches!(self.next(WAIT).await, Some(Event::Payload)), "no payload");
    }

    async fn disconnected_within(&mut self, within: Duration) -> bool {
        matches!(self.next(within).await, Some(Event::Disconnected))
    }
}

fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn events(timeout_on_payload: Option<Option<Duration>>) -> (Callback, Events) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let callback = Callback {
        events: sender,
        timeout_on_payload,
    };
    (callback, Events(receiver))
}

/// Starts a server and connects a bare peer to it.
async fn start(
    configure: impl FnOnce(TcpServerBuilder) -> TcpServerBuilder,
    timeout_on_payload: Option<Option<Duration>>,
) -> (TcpServer, Arc<TestLogger>, Events, TcpStream) {
    let addr = free_addr();
    let server = configure(TcpServer::builder("test-server", addr)).build();
    let logger = Arc::new(TestLogger::default());
    let (callback, events) = events(timeout_on_payload);

    server
        .start(
            Arc::new(Factory),
            callback,
            Arc::new(TcpConnectionStates::default()),
            logger.clone(),
        )
        .await;

    let peer = connect_with_retries(addr).await;
    (server, logger, events, peer)
}

async fn connect_with_retries(addr: SocketAddr) -> TcpStream {
    for _ in 0..250 {
        if let Ok(stream) = TcpStream::connect(addr).await {
            return stream;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("can not connect to {}", addr);
}

async fn send_frame(peer: &mut TcpStream, payload: &[u8]) {
    peer.write_all(&(payload.len() as i32).to_le_bytes())
        .await
        .unwrap();
    peer.write_all(payload).await.unwrap();
}

/// The peer does not read, so the socket fills up and the writer gets stuck.
/// Sends until more than `bytes` are pending.
async fn fill_send_buffer_above(connection: &Connection, bytes: usize) {
    let frame = Frame(vec![0; 64 * 1024]);
    for _ in 0..10_000 {
        if connection.pending_send_bytes() > bytes {
            return;
        }
        assert!(connection.send(&frame) > 0, "connection closed while filling");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the send buffer never filled up");
}

fn an_hour_from_now() -> DateTimeAsMicroseconds {
    DateTimeAsMicroseconds::new(DateTimeAsMicroseconds::now().unix_microseconds + 3_600_000_000)
}

// ---------- dead disconnect timeout ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_new_keeps_the_20_seconds_timeout() {
    let addr = free_addr();
    let server = TcpServer::new("test-server".to_string(), addr);
    let (callback, mut events) = events(None);
    server
        .start(
            Arc::new(Factory),
            callback,
            Arc::new(TcpConnectionStates::default()),
            Arc::new(TestLogger::default()),
        )
        .await;
    let _peer = connect_with_retries(addr).await;

    let connection = events.connected().await;

    assert_eq!(
        connection.get_dead_disconnect_timeout(),
        Some(Duration::from_secs(20))
    );
    assert!(connection.is_dead(an_hour_from_now()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn short_timeout_closes_a_silent_connection() {
    let (_server, _, mut events, _peer) =
        start(|builder| builder.dead_disconnect_timeout(Some(SHORT_TIMEOUT)), None).await;
    let connection = events.connected().await;

    assert!(events.disconnected_within(WAIT).await);
    assert!(!connection.is_connected());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn none_does_not_close_a_silent_connection() {
    let (_server, _, mut events, mut peer) =
        start(|builder| builder.dead_disconnect_timeout(None), None).await;
    let connection = events.connected().await;

    assert!(!events.disconnected_within(QUIET_PERIOD).await);
    assert!(connection.is_connected());
    assert_eq!(connection.get_dead_disconnect_timeout(), None);
    assert!(!connection.is_dead(an_hour_from_now()));

    // the server has not closed its side either
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_millis(100), peer.read(&mut buf)).await;
    assert!(read.is_err(), "the server closed the socket: {:?}", read);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_turned_off_after_the_first_packet() {
    // 300 ms until "Logon", then the application watches the peer itself
    let (_server, _, mut events, mut peer) = start(
        |builder| builder.dead_disconnect_timeout(Some(SHORT_TIMEOUT)),
        Some(None),
    )
    .await;
    let connection = events.connected().await;

    send_frame(&mut peer, b"logon").await;
    events.payload().await;

    assert!(!events.disconnected_within(QUIET_PERIOD).await);
    assert!(connection.is_connected());
    assert_eq!(connection.get_dead_disconnect_timeout(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_turned_off_from_another_task_during_a_read() {
    let (_server, _, mut events, _peer) = start(
        |builder| builder.dead_disconnect_timeout(Some(Duration::from_millis(500))),
        None,
    )
    .await;
    let connection = events.connected().await;

    // the read loop is waiting with the 500 ms deadline by now
    tokio::time::sleep(Duration::from_millis(100)).await;
    connection.set_dead_disconnect_timeout(None);

    assert!(!events.disconnected_within(QUIET_PERIOD).await);
    assert!(connection.is_connected());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_turned_on_from_another_task_during_a_read() {
    let (_server, _, mut events, _peer) =
        start(|builder| builder.dead_disconnect_timeout(None), None).await;
    let connection = events.connected().await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!connection.is_dead(DateTimeAsMicroseconds::now()));

    connection.set_dead_disconnect_timeout(Some(SHORT_TIMEOUT));

    assert!(connection.is_dead(an_hour_from_now()));
    assert!(events.disconnected_within(WAIT).await);
    assert!(!connection.is_connected());
}

// ---------- send buffer limit ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exceeding_max_send_buffer_size_closes_the_connection() {
    const MAX: usize = 1024 * 1024;

    let (_server, logger, mut events, _peer) = start(
        |builder| builder.max_send_buffer_size(Some(MAX)),
        None,
    )
    .await;
    let connection = events.connected().await;

    // the peer never reads: the socket fills up, then the library buffer
    let frame = Frame(vec![0; 64 * 1024]);
    let mut queued = 0;
    let mut overflowed = false;
    for _ in 0..10_000 {
        let sent = connection.send(&frame);
        if sent == 0 {
            overflowed = true;
            break;
        }
        queued += sent;
        assert!(connection.pending_send_bytes() <= MAX);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    assert!(overflowed, "{} bytes queued without an overflow", queued);
    assert!(!connection.is_connected());
    assert_eq!(connection.pending_send_bytes(), 0);
    assert_eq!(connection.send(&frame), 0);

    // send_timeout is the default 30 s: the stuck write is abandoned, not waited for
    assert!(events.disconnected_within(WAIT).await);

    // the background job of the connection writes it, maybe a moment after disconnected()
    let logged = tokio::time::timeout(WAIT, async {
        while !logger
            .warnings()
            .iter()
            .any(|message| message.contains("Send buffer overflow"))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(logged.is_ok(), "{:?}", logger.warnings());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_max_send_buffer_size_the_buffer_is_not_limited() {
    let (_server, _, mut events, _peer) = start(|builder| builder, None).await;
    let connection = events.connected().await;

    fill_send_buffer_above(&connection, 4 * 1024 * 1024).await;

    assert!(connection.is_connected());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_max_send_buffer_size_closes_the_connection() {
    struct Settings(String);

    #[async_trait]
    impl TcpClientSocketSettings for Settings {
        async fn get_host_port(&self) -> Option<String> {
            Some(self.0.clone())
        }

        async fn get_tls_settings(&self) -> Option<TlsSettings> {
            None
        }
    }

    const MAX: usize = 1024 * 1024;

    // a server that accepts and never reads
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let mut streams = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            streams.push(stream);
        }
    });

    let client = TcpClient::new("test-client".to_string(), Arc::new(Settings(addr.to_string())))
        .set_reconnect_timeout(Duration::from_millis(50))
        .set_disconnect_timeout(Duration::from_secs(60))
        .set_max_send_buffer_size(Some(MAX));

    let (callback, mut events) = events(None);
    client
        .start::<Frame, Serializer, State, Factory, Callback>(
            Arc::new(Factory),
            callback,
            Arc::new(TestLogger::default()),
        )
        .await;
    let connection = events.connected().await;

    let frame = Frame(vec![0; 64 * 1024]);
    let mut overflowed = false;
    for _ in 0..10_000 {
        if connection.send(&frame) == 0 {
            overflowed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    assert!(overflowed);
    assert!(!connection.is_connected());
    assert!(events.disconnected_within(WAIT).await);

    client.stop().await;
    accepted.abort();
}

// ---------- wait_send_buffer_below ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_send_buffer_below_wakes_after_writes() {
    const THRESHOLD: usize = 256 * 1024;

    let (_server, _, mut events, mut peer) = start(|builder| builder, None).await;
    let connection = events.connected().await;

    fill_send_buffer_above(&connection, 1024 * 1024).await;

    // the peer does not read: nothing moves, and dropping the waiter is fine
    let waited = tokio::time::timeout(
        Duration::from_millis(200),
        connection.wait_send_buffer_below(THRESHOLD),
    )
    .await;
    assert!(waited.is_err(), "returned with {} pending", connection.pending_send_bytes());

    // the peer starts reading: the writes go through and wake the waiter
    let reader = tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        while let Ok(read) = peer.read(&mut buf).await {
            if read == 0 {
                break;
            }
        }
    });

    tokio::time::timeout(WAIT, connection.wait_send_buffer_below(THRESHOLD))
        .await
        .expect("wait_send_buffer_below did not wake up after the writes");

    assert!(connection.pending_send_bytes() < THRESHOLD);
    assert!(connection.is_connected());

    tokio::time::timeout(WAIT, connection.wait_send_buffer_below(1))
        .await
        .expect("the buffer was not written out");
    assert_eq!(connection.pending_send_bytes(), 0);

    reader.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_send_buffer_below_wakes_when_the_peer_closes() {
    let (_server, _, mut events, peer) = start(|builder| builder, None).await;
    let connection = events.connected().await;

    fill_send_buffer_above(&connection, 1024 * 1024).await;

    let waiter = {
        let connection = connection.clone();
        tokio::spawn(async move { connection.wait_send_buffer_below(1).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiter.is_finished());

    drop(peer);

    tokio::time::timeout(WAIT, waiter)
        .await
        .expect("wait_send_buffer_below did not wake up on close")
        .unwrap();

    assert!(!connection.is_connected());
    assert_eq!(connection.pending_send_bytes(), 0);
    assert!(events.disconnected_within(WAIT).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_send_buffer_below_wakes_when_the_application_disconnects() {
    // the stuck write holds the socket until send_timeout, then disconnect goes through
    let (_server, _, mut events, _peer) = start(
        |builder| builder.send_timeout(Duration::from_millis(500)),
        None,
    )
    .await;
    let connection = events.connected().await;

    fill_send_buffer_above(&connection, 1024 * 1024).await;

    let waiter = {
        let connection = connection.clone();
        tokio::spawn(async move { connection.wait_send_buffer_below(1).await })
    };

    connection.disconnect().await;

    tokio::time::timeout(WAIT, waiter)
        .await
        .expect("wait_send_buffer_below did not wake up on disconnect")
        .unwrap();

    assert!(!connection.is_connected());
    assert_eq!(connection.pending_send_bytes(), 0);

    // a closed connection does not make anyone wait
    tokio::time::timeout(Duration::from_millis(100), connection.wait_send_buffer_below(1))
        .await
        .expect("waited on a closed connection");
}

// ---------- unix socket server ----------

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unix_socket_server_builder_applies_the_options() {
    use my_tcp_sockets::unix_socket_server::UnixSocketServer;

    let path = std::env::temp_dir().join(format!(
        "my-tcp-sockets-test-{}.sock",
        std::process::id()
    ));
    let path = path.to_str().unwrap().to_string();

    let server = UnixSocketServer::builder("test-unix-server", path.clone())
        .dead_disconnect_timeout(Some(SHORT_TIMEOUT))
        .max_send_buffer_size(Some(1024 * 1024))
        .build();
    let (callback, mut events) = events(None);
    server
        .start(
            Arc::new(Factory),
            callback,
            Arc::new(TcpConnectionStates::default()),
            Arc::new(TestLogger::default()),
        )
        .await;

    let mut peer = None;
    for _ in 0..250 {
        if let Ok(stream) = tokio::net::UnixStream::connect(&path).await {
            peer = Some(stream);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _peer = peer.expect("can not connect to the unix socket");

    let connection = events.connected().await;
    assert_eq!(connection.get_dead_disconnect_timeout(), Some(SHORT_TIMEOUT));
    assert!(events.disconnected_within(WAIT).await);

    let _ = std::fs::remove_file(&path);
}
