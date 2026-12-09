pub mod socket_reader;
pub mod tcp_connection;
mod tcp_server;
mod tcp_socket_serializer;
mod types;
pub use tcp_server::{TcpServer, TcpServerBuilder};
mod socket_event_callback;
mod tcp_sockets_settings;

pub use socket_event_callback::*;
pub use tcp_socket_serializer::*;
pub use tcp_sockets_settings::*;
pub use types::ConnectionId;
mod tcp_contract;
pub use tcp_contract::*;
mod threads_statistics;
pub use threads_statistics::*;
mod tcp_write_buffer;
pub use tcp_write_buffer::*;
mod tcp_client;
pub use tcp_client::*;

#[cfg(all(not(unix), not(feature = "with-tls")))]
mod no_tls_no_unix_sockets;
#[cfg(all(not(unix), not(feature = "with-tls")))]
pub use no_tls_no_unix_sockets::*;

#[cfg(unix)]
pub mod unix_socket_server;

#[cfg(any(feature = "with-tls", unix))]
mod with_tls_or_unix_socket;
#[cfg(any(feature = "with-tls", unix))]
pub use with_tls_or_unix_socket::*;

mod socket_address;
pub use socket_address::*;


static CURRENT_CONNECTION_ID: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);