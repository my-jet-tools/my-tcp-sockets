use std::{
    collections::HashMap,
    future::Future,
    pin::pin,
    sync::{
        atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering},
        Arc, Weak,
    },
    task::Poll,
};

use rust_extensions::{
    background_executor::{BackgroundExecutor, BackgroundJob, RepeatIteration},
    Logger,
};
use tokio::sync::{Mutex, Notify};

use crate::{TcpSerializerState, TcpSocketSerializer};

use super::{
    tcp_connection::TcpThreadStatus, BufferToSendWrapper, ConnectionStatistics, TcpBufferChunk,
    TcpConnectionStream,
};

pub struct TcpConnectionInner<
    TContract: Send + Sync + 'static,
    TSerializer: TcpSocketSerializer<TContract, TSerializerState> + Send + Sync + 'static,
    TSerializerState: TcpSerializerState<TContract> + Send + Sync + 'static,
> {
    pub stream: Mutex<TcpConnectionStream>,
    pub buffer_to_send_inner: parking_lot::Mutex<BufferToSendWrapper<TContract, TSerializer, TSerializerState>>,
    max_send_payload_size: usize,
    connected: AtomicBool,
    pub statistics: ConnectionStatistics,
    pub logger: Arc<dyn Logger + Send + Sync + 'static>,
    pub threads_statistics: Arc<crate::ThreadsStatistics>,
    read_thread_status: AtomicI32,
    /// The most bytes queued and not yet written to the socket. `None` - no limit.
    pub(crate) max_send_buffer_size: Option<usize>,
    /// Woken when the connection gets closed.
    closed: Notify,
    /// Woken after every write to the socket and when the connection gets closed.
    send_progress: Notify,
    /// Bytes that were pending when `max_send_buffer_size` was exceeded; 0 - it was not.
    /// The background job takes it to write the log and close the socket.
    send_buffer_overflow: AtomicUsize,
}

impl<
        TContract: Send + Sync + 'static,
        TSerializer: TcpSocketSerializer<TContract, TSerializerState> + Send + Sync + 'static,
        TSerializerState: TcpSerializerState<TContract> + Send + Sync + 'static,
    > TcpConnectionInner<TContract, TSerializer, TSerializerState>
{
    pub fn new(
        stream: TcpConnectionStream,
        max_send_payload_size: usize,
        logger: Arc<dyn Logger + Send + Sync + 'static>,
        threads_statistics: Arc<crate::ThreadsStatistics>,
        background_executor: Weak<BackgroundExecutor>,
        serializer: TSerializer,
        serializer_state: TSerializerState,
    ) -> Self {
        Self {
            stream: Mutex::new(stream),
            buffer_to_send_inner: parking_lot::Mutex::new(BufferToSendWrapper::new(
                serializer,
                serializer_state,
                background_executor,
            )),
            max_send_payload_size,
            connected: true.into(),
            statistics: ConnectionStatistics::default(),
            logger,
            threads_statistics,
            read_thread_status: AtomicI32::new(TcpThreadStatus::NotStarted.as_i32()),
            max_send_buffer_size: None,
            closed: Notify::new(),
            send_progress: Notify::new(),
            send_buffer_overflow: AtomicUsize::new(0),
        }
    }

    pub fn update_read_thread_status(&self, status: TcpThreadStatus) {
        self.read_thread_status
            .store(status.as_i32(), std::sync::atomic::Ordering::SeqCst);
    }

    pub fn get_read_thread_status(&self) -> TcpThreadStatus {
        self.read_thread_status
            .load(std::sync::atomic::Ordering::SeqCst)
            .into()
    }

    pub fn push_contract(&self, contract: &TContract) -> usize {
        self.push_to_send_buffer(|tcp_buffer_chunk, serializer, serializer_state| {
            serializer.serialize(tcp_buffer_chunk, contract, serializer_state);
        })
    }

    pub fn push_many_contracts(&self, contracts: &[TContract]) -> usize {
        self.push_to_send_buffer(|tcp_buffer_chunk, serializer, serializer_state| {
            for contract in contracts {
                serializer.serialize(tcp_buffer_chunk, contract, serializer_state);
            }
        })
    }

    pub fn send_ping(&self) -> usize {
        let latency = self.statistics.get_ping_pong_duration();

        self.statistics.set_ping_start();

        self.push_to_send_buffer(|tcp_buffer_chunk, serializer, serializer_state| {
            let ping = serializer.get_ping(latency);
            serializer.serialize(tcp_buffer_chunk, &ping, serializer_state);
        })
    }

    pub fn push_payload(&self, payload: &[u8]) -> usize {
        self.push_to_send_buffer(|tcp_buffer_chunk, _, _| {
            tcp_buffer_chunk.push_slice(payload);
        })
    }

    fn push_to_send_buffer(
        &self,
        add_payload: impl Fn(&mut TcpBufferChunk, &TSerializer, &TSerializerState),
    ) -> usize {
        let mut write_access = self.buffer_to_send_inner.lock();

        let serializer = write_access.serializer.take().unwrap();
        let serializer_state = write_access.serializer_state.take().unwrap();

        let added = write_access.push_payload(|tcp_buffer_chunk| {
            add_payload(tcp_buffer_chunk, &serializer, &serializer_state);
        });

        write_access.serializer = Some(serializer);
        write_access.serializer_state = Some(serializer_state);

        self.count_queued_bytes(&mut write_access, added)
    }

    /// Counts the bytes just queued and enforces `max_send_buffer_size`.
    /// Runs under the buffer lock, so the writer can not take these bytes before they are counted.
    fn count_queued_bytes(
        &self,
        buffer: &mut BufferToSendWrapper<TContract, TSerializer, TSerializerState>,
        added: usize,
    ) -> usize {
        if buffer.buffer_to_send.is_none() {
            return 0;
        }

        let pending = self
            .statistics
            .pending_to_send_buffer_size
            .fetch_add(added, Ordering::SeqCst)
            + added;

        let Some(max_send_buffer_size) = self.max_send_buffer_size else {
            return added;
        };

        if pending <= max_send_buffer_size {
            return added;
        }

        // `send*` is not async, so the socket can not be closed here. The connection is
        // closed for the application right away; push_payload has already triggered the
        // background job, which closes the socket and writes the log.
        buffer.buffer_to_send = None;
        self.statistics
            .pending_to_send_buffer_size
            .store(0, Ordering::SeqCst);
        self.send_buffer_overflow.store(pending, Ordering::SeqCst);
        self.connected.store(false, Ordering::SeqCst);
        self.notify_closed();

        0
    }

    pub fn pending_send_bytes(&self) -> usize {
        self.statistics
            .pending_to_send_buffer_size
            .load(Ordering::SeqCst)
    }

    fn written_to_socket(&self, written: usize) {
        // Saturating: the counter is zeroed when the connection closes, and a write
        // which was finishing at that moment must not wrap it around.
        let pending = &self.statistics.pending_to_send_buffer_size;
        let mut current = pending.load(Ordering::SeqCst);
        loop {
            match pending.compare_exchange_weak(
                current,
                current.saturating_sub(written),
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }

        self.send_progress.notify_waiters();
    }

    fn notify_closed(&self) {
        self.closed.notify_waiters();
        self.send_progress.notify_waiters();
    }

    /// Returns once the connection is closed.
    pub async fn wait_until_closed(&self) {
        loop {
            // A `Notified` is woken by every `notify_waiters` made after it was created,
            // polled or not, so a close between the check and the await is not missed.
            let notified = self.closed.notified();

            if !self.is_connected() {
                return;
            }

            notified.await;
        }
    }

    pub async fn wait_send_buffer_below(&self, bytes: usize) {
        loop {
            let notified = self.send_progress.notified();

            if !self.is_connected() || self.pending_send_bytes() < bytes {
                return;
            }

            notified.await;
        }
    }

    /// Awaits `future` unless the connection gets closed first: then `None`.
    pub async fn unless_closed<T>(&self, future: impl Future<Output = T>) -> Option<T> {
        let mut future = pin!(future);
        let mut closed = pin!(self.wait_until_closed());

        std::future::poll_fn(|cx| {
            if let Poll::Ready(result) = future.as_mut().poll(cx) {
                return Poll::Ready(Some(result));
            }

            if closed.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }

            Poll::Pending
        })
        .await
    }

    pub async fn push_send_buffer_to_connection(&self) {
        let payload_to_send = {
            let mut inner = self.buffer_to_send_inner.lock();

            if let Some(buffer_to_send) = &mut inner.buffer_to_send {
                buffer_to_send.get_payload()
            } else {
                None
            }
        };

        if payload_to_send.is_none() {
            return;
        }

        let mut payload_to_send = payload_to_send.unwrap();

        let mut connection_has_error = false;

        {
            let mut write_access = self.stream.lock().await;

            while let Some(payload) =
                payload_to_send.get_next_slice_to_send(self.max_send_payload_size)
            {
                // A write stuck on a peer that does not read is abandoned when the
                // connection gets closed - by a send buffer overflow, for instance.
                let result = self
                    .unless_closed(write_access.send_payload_to_tcp_connection(payload))
                    .await;

                match result {
                    Some(Ok(_)) => {
                        self.statistics.update_sent_amount(payload.len());
                        self.written_to_socket(payload.len());
                    }
                    Some(Err(_)) | None => {
                        connection_has_error = true;
                        break;
                    }
                }
            }
        }

        if connection_has_error {
            self.disconnect().await;
        } else {
            let mut inner = self.buffer_to_send_inner.lock();
            if let Some(buffer_to_send) = &mut inner.buffer_to_send {
                buffer_to_send.reuse_payload(payload_to_send);
            }
        }
    }

    pub async fn disconnect(&self) -> bool {
        let just_disconnected = {
            let mut tcp_stream = self.stream.lock().await;

            tcp_stream.disconnect()
        };

        if just_disconnected {
            self.connected.store(false, std::sync::atomic::Ordering::Relaxed);
            self.statistics.disconnect();
        }

        {
            let mut inner = self.buffer_to_send_inner.lock();
            inner.buffer_to_send = None;
            self.statistics
                .pending_to_send_buffer_size
                .store(0, Ordering::SeqCst);
        }

        self.notify_closed();

        just_disconnected
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub async fn get_log_context(&self) -> HashMap<String, String> {
        let read_access = self.stream.lock().await;
        read_access.get_log_context().clone()
    }
}

#[async_trait::async_trait]
impl<
        TContract: Send + Sync + 'static,
        TSerializer: TcpSocketSerializer<TContract, TSerializationMetadata> + Send + Sync + 'static,
        TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
    > BackgroundJob for TcpConnectionInner<TContract, TSerializer, TSerializationMetadata>
{
    async fn execute(&self) -> RepeatIteration {
        self.push_send_buffer_to_connection().await;

        let overflow = self.send_buffer_overflow.swap(0, Ordering::SeqCst);

        if overflow > 0 {
            self.logger.write_warning(
                "TcpConnection send buffer".to_string(),
                format!(
                    "Send buffer overflow: {} bytes pending, max_send_buffer_size is {}. Disconnecting",
                    overflow,
                    self.max_send_buffer_size.unwrap_or_default()
                ),
                Some(self.get_log_context().await),
            );

            self.disconnect().await;
        }

        RepeatIteration::No
    }
}
