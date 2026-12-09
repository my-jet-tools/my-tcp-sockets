use std::time::Duration;

use crate::tcp_connection::{assert_max_send_payload_size, TcpConnectionOptions};

use super::UnixSocketServer;

/// Settings of a [`UnixSocketServer`] and of every connection it accepts.
/// Built by [`UnixSocketServer::builder`]; the defaults are those of [`UnixSocketServer::new`].
pub struct UnixSocketServerBuilder {
    name: String,
    unix_socket_addr: String,
    options: TcpConnectionOptions,
}

impl UnixSocketServerBuilder {
    pub(crate) fn new(name: String, unix_socket_addr: String) -> Self {
        Self {
            name,
            unix_socket_addr,
            options: TcpConnectionOptions::server_defaults(),
        }
    }

    /// Silence after which a connection is closed: the timeout of every read and the
    /// limit of `is_dead`. `None` turns both off, and the application watches the peer
    /// itself. Default: `Some(20 s)`.
    /// A live connection can change it with `TcpSocketConnection::set_dead_disconnect_timeout`.
    pub fn dead_disconnect_timeout(mut self, value: Option<Duration>) -> Self {
        self.options.dead_disconnect_timeout = value;
        self
    }

    /// Timeout of one write to the socket; the connection is closed when it runs out.
    /// Default: 30 s.
    pub fn send_timeout(mut self, value: Duration) -> Self {
        self.options.send_timeout = value;
        self
    }

    /// The most bytes written to the socket at once. Default: 3 MiB.
    /// Panics on 0.
    pub fn max_send_payload_size(mut self, value: usize) -> Self {
        assert_max_send_payload_size(value);
        self.options.max_send_payload_size = value;
        self
    }

    /// The most bytes one connection may hold queued by `send*` and not yet written to the
    /// socket. When a send goes over it, the connection is closed, a warning is logged and
    /// the send returns 0. `None` - no limit. Default: `None`.
    pub fn max_send_buffer_size(mut self, value: Option<usize>) -> Self {
        self.options.max_send_buffer_size = value;
        self
    }

    pub fn build(self) -> UnixSocketServer {
        UnixSocketServer::from_builder(self.name, self.unix_socket_addr, self.options)
    }
}
