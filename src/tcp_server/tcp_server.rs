use std::{net::SocketAddr, sync::Arc};

use rust_extensions::{ApplicationStates, Logger};

use crate::{
    tcp_connection::TcpConnectionOptions, SocketEventCallback, TcpContract, TcpSerializerFactory,
    TcpSerializerState, TcpSocketSerializer, ThreadsStatistics,
};

use super::TcpServerBuilder;

pub struct TcpServer {
    addr: SocketAddr,
    name: Arc<String>,
    connection_options: TcpConnectionOptions,
    pub threads_statistics: Arc<ThreadsStatistics>,
}

impl TcpServer {
    /// A server with the default settings: see [`TcpServerBuilder`].
    pub fn new(name: String, addr: SocketAddr) -> Self {
        Self::builder(name, addr).build()
    }

    pub fn builder(name: impl Into<String>, addr: SocketAddr) -> TcpServerBuilder {
        TcpServerBuilder::new(name.into(), addr)
    }

    pub(crate) fn from_builder(
        name: String,
        addr: SocketAddr,
        connection_options: TcpConnectionOptions,
    ) -> Self {
        Self {
            name: Arc::new(name),
            addr,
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
            SocketEventCallback<TContract, TSerializer, TSerializerState> + Send +  Clone+ 'static,
    {
        let threads_statistics = self.threads_statistics.clone();
        tokio::spawn(super::accept_tcp_connections_loop(
            self.addr,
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
