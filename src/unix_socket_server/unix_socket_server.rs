use std::sync::Arc;

use rust_extensions::{ApplicationStates, Logger};

use crate::{
    tcp_connection::TcpConnectionOptions, SocketEventCallback, TcpContract, TcpSerializerFactory,
    TcpSerializerState, TcpSocketSerializer, ThreadsStatistics,
};

use super::UnixSocketServerBuilder;

pub struct UnixSocketServer {
    unix_socket_addr: Arc<String>,
    name: Arc<String>,
    connection_options: TcpConnectionOptions,
    pub threads_statistics: Arc<ThreadsStatistics>,
}

impl UnixSocketServer {
    /// A server with the default settings: see [`UnixSocketServerBuilder`].
    pub fn new(name: impl Into<String>, unix_socket_addr: impl Into<String>) -> Self {
        Self::builder(name, unix_socket_addr).build()
    }

    pub fn builder(
        name: impl Into<String>,
        unix_socket_addr: impl Into<String>,
    ) -> UnixSocketServerBuilder {
        UnixSocketServerBuilder::new(name.into(), unix_socket_addr.into())
    }

    pub(crate) fn from_builder(
        name: String,
        unix_socket_addr: String,
        connection_options: TcpConnectionOptions,
    ) -> Self {
        Self {
            name: Arc::new(name),
            unix_socket_addr: Arc::new(unix_socket_addr),
            connection_options,
            threads_statistics: Arc::new(ThreadsStatistics::default()),
        }
    }

    pub async fn start<
        TContract,
        TSerializer,
        TSerializerState,
        TTcpSerializerStateFactory,
        TSocketCallback,
    >(
        &self,
        serializer_metadata_factory: Arc<TTcpSerializerStateFactory>,
        socket_callback: TSocketCallback,
        app_states: Arc<dyn ApplicationStates + Send + Sync + 'static>,
        logger: Arc<dyn Logger + Send + Sync + 'static>,
    ) where
        TSerializer: TcpSocketSerializer<TContract, TSerializerState> + Send + Sync + 'static,
        TContract: TcpContract + Send + Sync + 'static,
        TSerializerState: TcpSerializerState<TContract> + Send + Sync + 'static,
        TTcpSerializerStateFactory:
            TcpSerializerFactory<TContract, TSerializer, TSerializerState> + Send + Sync + 'static,
        TSocketCallback:
            SocketEventCallback<TContract, TSerializer, TSerializerState> + Send +  Clone + 'static,
    {
        let threads_statistics = self.threads_statistics.clone();
        tokio::spawn(super::accept_unix_socket_connections_loop(
            self.unix_socket_addr.clone(),
            socket_callback,
            self.name.clone(),
            self.connection_options,
            app_states,
            logger,
            threads_statistics,
            serializer_metadata_factory,
        ));
    }
}
