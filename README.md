# my-tcp-sockets

Async TCP server/client building blocks for Tokio with pluggable serialization, ping/pong health checks, reconnecting clients, and optional TLS or Unix Domain Sockets.

## Features
- Event-driven callbacks for connect/disconnect/payload handling.
- Your own protocol via `TcpSocketSerializer` + `TcpSerializerState`.
- Built-in ping/pong (`TcpContract::is_pong`) and send helpers (`send`, `send_many`, `send_bytes`, `send_ping`).
- Client auto-reconnect, configurable timeouts, and per-connection statistics.
- Server settings through a builder: silence timeout (or none), send timeout, send buffer limit.
- Send backpressure: `pending_send_bytes()` and `wait_send_buffer_below()`.
- Optional TLS support with `with-tls` feature; Unix Domain Sockets on Unix.

## Add to Cargo.toml
```toml
[dependencies]
my-tcp-sockets = { git = "https://github.com/my-jet-tools/my-tcp-sockets.git", tag = "0.1.12" }
# Enable TLS if needed
# my-tcp-sockets = { git = "https://github.com/my-jet-tools/my-tcp-sockets.git", tag = "0.1.12", features = ["with-tls"] }
```

## Core concepts
- **`TcpContract`**: Your message type. `is_pong(&self) -> bool` lets the keep-alive loop spot pong replies and measure the round trip; `is_ping(&self) -> bool` marks incoming pings. Both are always delivered to `payload()`. Outgoing pings are produced by the serializer's `get_ping(latency)`.
- **`TcpSocketSerializer`**: Serializes contracts to bytes and deserializes from a socket reader. Provides `get_ping(latency)` for keep-alive — `latency` is the round trip of the previous ping/pong, so the ping can carry it to the other side (see "Passing latency to the server").
- **`TcpSerializerState`**: Per-connection state that can be updated by incoming contracts. Use `is_tcp_contract_related_to_metadata()` to filter which contracts update state, and `apply_tcp_contract()` to mutate it.
- **`TcpSerializerFactory`**: Creates serializer and state instances for each new connection.
- **`SocketEventCallback`**: Async hooks for `connected()`, `payload()`, `disconnected()` events. All three take `&mut self`.
- **`TcpServer`**: Accepts incoming TCP connections. Requires `ApplicationStates` and `Logger` from `rust_extensions`. Configured with `TcpServer::builder` (see "Server settings").
- **`TcpClient`**: Connects to a remote server with auto-reconnect. Requires `TcpClientSocketSettings` to provide host/port and optional TLS.
- **`UnixSocketServer`** (Unix only, `my_tcp_sockets::unix_socket_server::UnixSocketServer`): Same as `TcpServer` but listens on a Unix Domain Socket.
- **`TcpWriteBuffer`**: Trait for writing bytes. Provides helpers: `write_byte()`, `write_i32()`, `write_u64()`, `write_byte_array()`, `write_pascal_string()`, etc.
- **`SocketReader`**: Symmetric read-side trait with matching `read_byte()`, `read_i32()`, `read_byte_array()`, `read_buf()`, etc.
- **`ConnectionId`** (alias for `i32`): Globally unique identifier assigned per `TcpSocketConnection` from a process-wide counter, so IDs do not repeat across reconnects or across server/client instances inside the same process. Available as `connection.id`.

## Send helpers are synchronous

`send`, `send_many`, `send_bytes` and `send_ping` are plain `fn`s returning `usize`: the number of bytes queued, `0` if the connection is closed (or has just been closed by the send buffer limit, see "Send buffer and backpressure"). They serialize into the connection's send buffer and return at once; a background task of the connection writes the buffer to the socket. No `.await`, and nothing in them waits for the socket:

```rust
connection.send(&contract);
connection.send_bytes(&payload);
connection.send_many(&batch);
```

## Minimal protocol example
```rust
use std::time::Duration;

use async_trait::async_trait;
use my_tcp_sockets::{
    socket_reader::ReadingTcpContractFail, socket_reader::SocketReader, TcpContract,
    TcpSerializerFactory, TcpSerializerState, TcpSocketSerializer, TcpWriteBuffer,
};

#[derive(Clone, Debug)]
struct Chat {
    text: String,
}

impl TcpContract for Chat {
    fn is_ping(&self) -> bool {
        self.text == "PING"
    }

    fn is_pong(&self) -> bool {
        self.text == "PONG"
    }
}

#[derive(Clone, Default)]
struct ChatState;
impl TcpSerializerState<Chat> for ChatState {
    fn is_tcp_contract_related_to_metadata(&self, _contract: &Chat) -> bool {
        false
    }
    fn apply_tcp_contract(&mut self, _contract: &Chat) {}
}

struct ChatSerializer;
#[async_trait]
impl TcpSocketSerializer<Chat, ChatState> for ChatSerializer {
    fn serialize(&self, out: &mut impl TcpWriteBuffer, contract: &Chat, _state: &ChatState) {
        // TcpWriteBuffer provides many helpers:
        // write_byte(), write_i16(), write_u16(), write_i32(), write_u32(),
        // write_i64(), write_u64(), write_bool(), write_byte_array(),
        // write_pascal_string(), serialize_list_of_arrays(), etc.
        out.write_byte_array(contract.text.as_bytes());
    }

    fn get_ping(&self, _latency: Option<Duration>) -> Chat {
        Chat { text: "PING".into() }
    }

    async fn deserialize<TR: SocketReader + Send + Sync + 'static>(
        &mut self,
        reader: &mut TR,
        _state: &ChatState,
    ) -> Result<Chat, ReadingTcpContractFail> {
        // SocketReader provides matching read methods:
        // read_byte(), read_i32(), read_u32(), read_i64(), read_u64(),
        // read_bool(), read_byte_array(), read_buf(), etc.
        let bytes = reader.read_byte_array().await?;
        let text = String::from_utf8(bytes).unwrap_or_default();
        Ok(Chat { text })
    }
}

struct ChatFactory;
#[async_trait]
impl TcpSerializerFactory<Chat, ChatSerializer, ChatState> for ChatFactory {
    async fn create_serializer(&self) -> ChatSerializer {
        ChatSerializer
    }
    async fn create_serializer_state(&self) -> ChatState {
        ChatState::default()
    }
}
```

**Serialization helpers**: `TcpWriteBuffer` and `SocketReader` provide symmetric read/write methods for common types. Use `write_byte_array()` / `read_byte_array()` for length-prefixed byte arrays, `write_pascal_string()` for length-prefixed strings (max 255 bytes), or implement custom framing.

## Handling socket events

`SocketEventCallback` hooks all receive `&mut self`, so your implementation can mutate internal state (counters, caches, per-connection maps) without extra synchronisation.

```rust
use std::sync::Arc;
use async_trait::async_trait;
use my_tcp_sockets::{SocketEventCallback, tcp_connection::TcpSocketConnection};

#[derive(Clone)]
struct Echo;

#[async_trait]
impl SocketEventCallback<Chat, ChatSerializer, ChatState> for Echo {
    async fn connected(
        &mut self,
        connection: Arc<TcpSocketConnection<Chat, ChatSerializer, ChatState>>,
    ) {
        connection.send(&Chat { text: "hello".into() });
    }

    async fn payload(
        &mut self,
        connection: &Arc<TcpSocketConnection<Chat, ChatSerializer, ChatState>>,
        contract: Chat,
    ) {
        // Echo back every message
        connection.send(&contract);
    }

    async fn disconnected(
        &mut self,
        _connection: Arc<TcpSocketConnection<Chat, ChatSerializer, ChatState>>,
    ) {
        // clean up resources if needed
    }
}
```

Callback bounds:
- `TcpServer` / `UnixSocketServer`: `SocketEventCallback + Send + Clone + 'static` — the server clones the callback per accepted connection.
- `TcpClient`: `SocketEventCallback + Send + 'static` — the client owns a single callback instance for the reconnect loop. `Sync` is **not** required in either case.

The read loop of a connection runs the callbacks: while `payload()` is running, the next packet is not read.

## TcpSocketConnection — full method surface

All of the following are available on `Arc<TcpSocketConnection<...>>` you receive in the callbacks. Methods marked async must be `.await`-ed.

| Method | Sig | Notes |
|--------|-----|-------|
| `id: ConnectionId`, `addr: Option<SocketAddress>` | fields | Connection id and, for server connections, the peer address. |
| `is_connected(&self) -> bool` | sync | False once the connection is closed. A closed connection drops outgoing messages: `send*` return `0`. |
| `disconnect(&self) -> bool` | async | Closes the socket. Returns `true` if it actually transitioned from connected → disconnected. A write in progress is finished first (at most `send_timeout`). |
| `send(&self, contract: &TContract) -> usize` | sync | Serializes through the configured `TcpSocketSerializer` into the send buffer. |
| `send_many(&self, contracts: &[TContract]) -> usize` | sync | Batched variant of `send`. |
| `send_bytes(&self, payload: &[u8]) -> usize` | sync | Bypasses the serializer; queues a pre-encoded frame. |
| `send_ping(&self) -> usize` | sync | Built from the serializer's `get_ping(latency)`, where `latency` is `statistics().get_ping_pong_duration()`. The client's keep-alive loop calls this for you. |
| `send_and_await_next_payload(&self, contract, timeout, is_my_type) -> Result<TContract, String>` | async | Sends `contract` and returns the next incoming contract for which `is_my_type` is true. See "Request/response". |
| `pending_send_bytes(&self) -> usize` | sync | Bytes taken by `send*` and not yet written to the socket. See "Send buffer and backpressure". |
| `wait_send_buffer_below(&self, bytes: usize)` | async | Returns once `pending_send_bytes() < bytes` or the connection is closed. |
| `get_dead_disconnect_timeout(&self) -> Option<Duration>` | sync | Silence after which the connection is closed; `None` — never. |
| `set_dead_disconnect_timeout(&self, value: Option<Duration>)` | sync | Changes it for this live connection. See "Who watches the peer". |
| `is_dead(&self, now: DateTimeAsMicroseconds) -> bool` | sync | True if nothing was received for longer than the dead disconnect timeout; always false with `None`. |
| `set_connection_name(&self, name: String)` | async | Updates the human-readable name used in logs. |
| `update_incoming_packet_to_state(&self, contract: &TContract)` | sync | Manually feed an inbound contract into the per-connection `TcpSerializerState` used by `send*`. The library does this automatically when `is_tcp_contract_related_to_metadata` returns `true`. |
| `get_log_context(&self)` | async | Returns the connection's logging key/value map. |
| `update_read_thread_status(&self, status)` / `get_read_thread_status(&self)` | sync | Used by the dead-connection detector. |
| `statistics(&self) -> &ConnectionStatistics` | sync | See "Connection statistics" below. |

## Running a server
```rust
use std::{net::SocketAddr, sync::Arc};
use my_tcp_sockets::TcpServer;

let server = TcpServer::new("chat-server".to_string(), "0.0.0.0:7000".parse::<SocketAddr>()?);

// Provide your own ApplicationStates + Logger implementations from rust_extensions
let app_states = /* Arc<dyn ApplicationStates> */ todo!();
let logger = /* Arc<dyn Logger> */ todo!();

server
    .start(
        Arc::new(ChatFactory),
        Echo, // callback passed by value; must be Clone
        app_states,
        logger,
    )
    .await;
```

### Server settings
`TcpServer::builder(name, addr)` sets up the server and every connection it accepts. `TcpServer::new(name, addr)` is the builder with the defaults.

```rust
use std::time::Duration;
use my_tcp_sockets::TcpServer;

let server = TcpServer::builder("fix-acceptor", "0.0.0.0:9880".parse()?)
    .dead_disconnect_timeout(Some(Duration::from_secs(20)))
    .send_timeout(Duration::from_secs(30))
    .max_send_payload_size(3 * 1024 * 1024)
    .max_send_buffer_size(Some(64 * 1024 * 1024))
    .build();
```

| Builder method | Default | Meaning |
|----------------|---------|---------|
| `dead_disconnect_timeout(Option<Duration>)` | `Some(20 s)` | Silence after which a connection is closed. `None` — the library never closes a connection for silence. See "Who watches the peer". |
| `send_timeout(Duration)` | 30 s | Timeout of one write to the socket; the connection is closed when it runs out. |
| `max_send_payload_size(usize)` | 3 MiB | The most bytes written to the socket at once. Panics on 0. |
| `max_send_buffer_size(Option<usize>)` | `None` | The most bytes one connection may hold queued and not yet written. `None` — no limit. See "Send buffer and backpressure". |

`UnixSocketServer::builder(name, path)` has the same methods.

## Who watches the peer: dead disconnect timeout

**Server.** With `dead_disconnect_timeout(Some(t))` a connection is closed after `t` of silence, in two ways: every read gives up after `t`, and the dead-connection detector (it looks every 5 seconds) closes a connection whose `is_dead(now)` is true — nothing received for longer than `t`. `None` turns off both: a silent connection stays open until the peer closes it or the application calls `disconnect()`. Use it when the protocol has its own liveness check — e.g. a FIX session sends a TestRequest after 1.5 × HeartBtInt of silence and disconnects after 2.4 × HeartBtInt, and never disconnects when HeartBtInt = 0.

**Changing it on a live connection.** `set_dead_disconnect_timeout(Option<Duration>)` applies at once: to `is_dead`, to the next reads, and to the read in progress (its deadline is counted from the moment that read started, so a timeout shorter than the silence so far closes the connection right away). Typical use — keep the timeout until the session is established, then hand liveness over to the session:

```rust
let server = TcpServer::builder("fix-acceptor", addr)
    .dead_disconnect_timeout(Some(Duration::from_secs(20))) // until Logon
    .build();

// in SocketEventCallback::payload, when Logon is accepted:
connection.set_dead_disconnect_timeout(None); // HeartBtInt is watched by the session from now on
```

It can be called from any task, not only from the callbacks.

**Client.** `TcpClient` sends a ping every `seconds_to_ping` (default 3) and closes the connection after `disconnect_timeout` of silence (default 9 s, `set_disconnect_timeout`). A client connection supports `set_dead_disconnect_timeout` too.

**Closing.** Once a connection is closed — by `disconnect()`, a write error, a read timeout or the send buffer limit — the read in progress is abandoned and `disconnected()` is called. It does not wait for the peer to close its side.

## Send buffer and backpressure

`send*` never wait: if the peer reads slower than you send, the bytes pile up in the connection's send buffer.

- **`pending_send_bytes()`** — bytes taken by `send*` and not yet written to the socket: the queue plus the rest of the chunk being written now. `0` once the connection is closed. The same number is in `statistics().pending_to_send_buffer_size`.
- **`wait_send_buffer_below(bytes).await`** — returns once `pending_send_bytes() < bytes`, at once if it already is, and at once if the connection is closed. It is woken by every write to the socket, not by a timer, and it is cancel-safe (fine inside `select!` or `timeout`). `wait_send_buffer_below(1)` waits until everything is written; `0` waits for the close only.
- **`max_send_buffer_size(Some(n))`** (server builder) / **`set_max_send_buffer_size(Some(n))`** (client) — when a send leaves more than `n` bytes pending, the connection is closed, a warning is logged and that send returns `0`. Everything queued is dropped. A write stuck on a peer that does not read is abandoned, so `disconnected()` comes right away.

The limit protects the process from running out of memory; it is not flow control. Flow control is the application's job, and it has to happen **before** `send`: once a contract is serialized (a FIX MsgSeqNum assigned, for instance) it can not be taken back. A typical quote pump keeps only the latest quote per symbol and sends while the socket keeps up:

```rust
const HIGH_WATER: usize = 256 * 1024;

while connection.is_connected() {
    // returns at once while the socket keeps up
    connection.wait_send_buffer_below(HIGH_WATER).await;

    // whatever piled up meanwhile, one quote per symbol (waits for at least one)
    let quotes = latest_quotes.take().await;
    connection.send_many(&quotes);
}
```

## Running a client
```rust
use std::{sync::Arc, time::Duration};
use async_trait::async_trait;
use my_tcp_sockets::{TcpClient, TcpClientSocketSettings, TlsSettings};

struct StaticSettings {
    addr: String,
    tls: Option<TlsSettings>,
}

#[async_trait]
impl TcpClientSocketSettings for StaticSettings {
    async fn get_host_port(&self) -> Option<String> {
        Some(self.addr.clone())
    }
    async fn get_tls_settings(&self) -> Option<TlsSettings> {
        self.tls.clone()
    }
}

let client = TcpClient::new(
    "chat-client".to_string(),
    Arc::new(StaticSettings {
        addr: "127.0.0.1:7000".into(),
        tls: None, // or Some(TlsSettings::new("example.com".into()))
    }),
)
.set_seconds_to_ping(5)                            // Send ping every 5 seconds
.set_disconnect_timeout(Duration::from_secs(15))   // Disconnect if no data for 15s
.set_reconnect_timeout(Duration::from_secs(3))     // Wait 3s between reconnect attempts
.set_send_timeout(Duration::from_secs(30))         // Timeout of one write to the socket
.set_max_send_payload_size(3 * 1024 * 1024)        // The most bytes written at once
.set_max_send_buffer_size(Some(64 * 1024 * 1024)); // Close when more is pending; None - no limit

let logger = /* Arc<dyn Logger> */ todo!();
client
    .start::<Chat, ChatSerializer, ChatState, ChatFactory, Echo>(
        Arc::new(ChatFactory),
        Echo, // callback passed by value; single instance per client
        logger,
    )
    .await;

// Shutdown client completely (no further reconnect attempts).
client.stop().await;
```

| Setter | Default |
|--------|---------|
| `set_seconds_to_ping(usize)` | 3 |
| `set_disconnect_timeout(Duration)` | 9 s |
| `set_reconnect_timeout(Duration)` | 3 s (also the delay before the first connect) |
| `set_send_timeout(Duration)` | 30 s |
| `set_max_send_payload_size(usize)` | 3 MiB |
| `set_max_send_buffer_size(Option<usize>)` | `None` |

**Note**: If `get_host_port()` returns `None`, the client will skip that connection attempt and retry after `reconnect_timeout`. This is useful for dynamic configuration where the endpoint might not be available yet.

**Note**: `try_disconnect_current_connection()` does nothing in this version — the client does not keep a handle of its current connection. To drop the socket, keep the connection you get in `connected()` and call `connection.disconnect().await`; the reconnect loop re-establishes it.

### TLS on the client (feature `with-tls`)
When `get_tls_settings()` returns `Some(TlsSettings { server_name, accept_invalid_certs })`, the client performs a rustls TLS handshake over the freshly opened TCP stream (using the bundled root certificate store from `my_tls::ROOT_CERT_STORE`) and wraps the read/write halves as `MaybeTls{Read,Write}Stream::Tls`. Handshake failures are logged and the reconnect loop retries after `reconnect_timeout`. Returning `None` keeps the connection plain TCP. TLS requires the `with-tls` feature; without it `get_tls_settings()` is ignored at build time.

`TlsSettings::new(server_name)` builds settings with full certificate validation. Set `accept_invalid_certs: true` to connect to an endpoint whose certificate is self-signed, expired or issued for another hostname, **when that endpoint is trusted out-of-band**. This accepts ANY server certificate and skips handshake signature verification as well, so a man-in-the-middle is not detected — never enable it for endpoints you do not trust by other means.

```rust
let tls = TlsSettings {
    server_name: "fix.example.com".into(),
    accept_invalid_certs: true,
};
```

## Unix Domain Socket server (Unix only)
```rust
use std::sync::Arc;
use my_tcp_sockets::unix_socket_server::UnixSocketServer;

let unix_server = UnixSocketServer::new(
    "my-unix-server",
    "/tmp/my-socket.sock"  // or "~/.my-socket" for home directory
);
// or UnixSocketServer::builder(name, path)...build() - the same settings as TcpServer::builder

let app_states = /* Arc<dyn ApplicationStates> */ todo!();
let logger = /* Arc<dyn Logger> */ todo!();

unix_server
    .start(
        Arc::new(ChatFactory),
        Echo, // callback passed by value; must be Clone
        app_states,
        logger,
    )
    .await;
```

Clients can connect to Unix sockets by using a path starting with `/` or `~` in `get_host_port()`.

## Advanced usage

### Sending multiple messages
```rust
// Send multiple contracts in one batch
let messages = vec![
    Chat { text: "msg1".into() },
    Chat { text: "msg2".into() },
    Chat { text: "msg3".into() },
];
let queued_bytes = connection.send_many(&messages);

// Send raw bytes (bypasses serializer)
let raw_data = b"raw bytes";
connection.send_bytes(raw_data);
```

### Request/response
`send_and_await_next_payload` covers a simple request/response:

```rust
let reply = connection
    .send_and_await_next_payload(&request, Duration::from_secs(3), |contract| {
        matches!(contract, MyContract::Reply { .. })
    })
    .await?;
```

How it behaves:
- It returns the next incoming contract (pings and pongs excluded) for which `is_my_type` is true. The reply does not go to `payload()`.
- While a call is waiting, incoming contracts that do not match are **dropped** — they do not reach `payload()` either.
- Concurrent calls are served in order: only the oldest waiting call is matched against an incoming contract.
- When `timeout` runs out, the connection is disconnected and `Err` is returned. `Err("Not Connected")` if the connection is already closed.

When requests overlap and replies come in any order, or other traffic must not be lost meanwhile, correlate by id yourself:

```rust
// Pseudocode — adapt to your contract.
struct ActiveRequests {
    map: ahash::AHashMap<u64, TaskCompletion<MyContract, String>>,
}

// 1. Register the awaiter, keyed by your correlation id (cl_ord_id, request_id, …).
let mut completion = TaskCompletion::<MyContract, String>::new();
let awaiter = completion.get_awaiter();
active_requests.lock().await.map.insert(req_id, completion);

// 2. Fire the request.
connection.send_bytes(&bytes);

// 3. Wait with a timeout you control.
let result = tokio::time::timeout(Duration::from_secs(3), awaiter.get_result()).await;

// 4. In SocketEventCallback::payload, look up the completion by req_id and call set_ok(...).
//    In SocketEventCallback::disconnected, drain the map and set_panic on each so awaiters wake up.
```

### Connection statistics
```rust
use std::sync::atomic::Ordering;

let stats = connection.statistics();

// Check connection timing
let connected_at = stats.connected;
let last_send = stats.last_send_moment.as_date_time();
let last_receive = stats.last_receive_moment.as_date_time();

// Monitor throughput
let total_received = stats.total_received.load(Ordering::Relaxed);
let total_sent = stats.total_sent.load(Ordering::Relaxed);
let received_per_sec = stats.received_per_sec.get_value();
let sent_per_sec = stats.sent_per_sec.get_value();

// Bytes queued and not yet written - the same as connection.pending_send_bytes()
let pending = stats.pending_to_send_buffer_size.load(Ordering::Relaxed);

// Ping/pong round-trip time
if let Some(rtt) = stats.get_ping_pong_duration() {
    println!("Round-trip time: {:?}", rtt);
}
```

### Passing latency to the server
Only the side that sends pings (`TcpClient`) can measure the round trip. Each keep-alive ping is built with `get_ping(latency)`, where `latency` is the round trip of the previous ping/pong (`None` until the first pong arrives). Put it into the ping contract and the server learns the connection's latency from the next ping:

```rust
fn get_ping(&self, latency: Option<Duration>) -> MyContract {
    match latency {
        Some(latency) => MyContract::PingWithLatency(latency),
        None => MyContract::Ping,
    }
}
```

On the server, handle `PingWithLatency` in `payload()` like a regular ping (reply with a pong) and keep the latency wherever you need it. Remember to return `true` from `is_ping()` for both variants.

### State management with incoming packets
When a contract affects connection state (e.g., authentication, session setup), the library automatically calls `apply_tcp_contract` on your state if `is_tcp_contract_related_to_metadata` returns `true` — and it does so **before** dispatching the contract to `payload()`. You can also update state manually:

```rust
#[async_trait]
impl SocketEventCallback<Chat, ChatSerializer, ChatState> for Echo {
    async fn payload(
        &mut self,
        connection: &Arc<TcpSocketConnection<Chat, ChatSerializer, ChatState>>,
        contract: Chat,
    ) {
        // Manually feed a contract into per-connection state (rarely needed).
        connection.update_incoming_packet_to_state(&contract);

        connection.send(&contract);
    }
}
```

### Thread statistics monitoring
```rust
// TcpServer / UnixSocketServer expose it as a field; every connection has it too
let stats = &server.threads_statistics; // or &connection.threads_statistics

let read_threads = stats.read_threads.get();
let ping_threads = stats.ping_threads.get();
let active_connections = stats.connections_objects.get();
```

## Error handling

### Deserialization errors
If `deserialize()` returns `ReadingTcpContractFail`, the connection is automatically closed and the `disconnected()` callback is invoked. Common causes:
- Socket closed unexpectedly
- Invalid protocol data
- Timeout during read (the dead disconnect timeout, see "Who watches the peer")

### Send errors
- `send()`, `send_many()`, `send_bytes()` return the number of bytes queued (`0` if the connection is closed at the time of the call).
- These methods do not return `Result` — a closed connection drops the message. Check `connection.is_connected()` before sending if delivery matters.
- Each write to the socket has a timeout (`send_timeout`, 30 s by default); the connection is dropped (and the reconnect loop kicks in for `TcpClient`) if the write side stalls.
- With `max_send_buffer_size` set, a send that leaves more pending bytes than the limit closes the connection and returns `0`.

### Connection lifecycle
- **Server**: Connections are accepted in a background task. If `ApplicationStates::is_shutting_down()` returns `true`, new connections are rejected.
- **Client**: If `get_host_port()` returns `None`, the client skips that attempt and retries after `reconnect_timeout`. Useful for dynamic configuration.
- Silent connections are closed after the dead disconnect timeout (server: 20 s by default, `None` — never; client: `disconnect_timeout`, kept alive by its pings). The connection is closed and `disconnected()` is called.

## Tips
- To drop a client's socket, call `disconnect().await` on the connection from `connected()`; the reconnect loop reconnects.
- On Unix you can also connect via Unix Domain Sockets; enable `with-tls` for TLS.
- Inspect `threads_statistics` to monitor read/write threads and active connections.
- Connection statistics are updated automatically; access them via `connection.statistics()`.
- Ping/pong round-trip time is measured automatically when `is_pong()` returns `true` for a received contract.
- If `TcpSerializerState::is_tcp_contract_related_to_metadata` returns `true`, the contract is applied to state before calling `payload()`.
- Always check `connection.is_connected()` before sending if you need to handle disconnections gracefully.
- Use `send_many()` for batch operations; it's more efficient than multiple `send()` calls.

## Real-world usage: My Service Bus SDK
`my-service-bus-sdk` builds on `my-tcp-sockets` to keep a long-lived TCP channel to the bus, serialize custom contracts, and auto-reconnect with backoff. Key patterns you can mirror ([repo](https://github.com/MyJetTools/my-service-bus-sdk)):
- Wrap `TcpClient` behind a settings trait to supply `host:port` (optionally TLS) from dynamic config.
- Use a serializer/state pair to map your bus contract to bytes and detect `PONG` replies for keep-alive.
- Run a background client loop; on disconnect, retries continue publishing when connectivity returns.
- Implement callbacks to process inbound payloads (e.g., dispatch bus messages to subscribers) and to clean up on disconnect.
- Create higher-level helpers (publishers/subscribers) atop `send`, `send_many`, and ping/pong so application code never touches sockets directly.

## Real-world usage: My NoSQL SDK
`my-no-sql-sdk` also layers on `my-tcp-sockets` to stream data partitions over TCP with reconnect and contract-level serialization ([repo](https://github.com/my-jet-tools/my-no-sql-sdk)):
- Wraps `TcpClient` behind a settings provider that yields `host:port` for the NoSQL gateway, keeping connection details outside business logic.
- Uses custom serializer/state to encode partitions, rows, and sync markers; `TcpContract::is_pong` participates in the same ping/pong keep-alive.
- Runs a background loop to resubscribe partitions after reconnects so consumers keep receiving updates without manual intervention.
- Builds higher-level primitives (writers/readers) atop socket callbacks, so application code interacts with domain objects instead of raw TCP frames.
