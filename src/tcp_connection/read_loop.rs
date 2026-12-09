use std::{future::Future, panic::AssertUnwindSafe, pin::pin, sync::Arc, task::Poll, time::Duration};
use futures::FutureExt;
use rust_extensions::{date_time::DateTimeAsMicroseconds, Logger};

use crate::{
    SocketEventCallback, TcpContract, TcpSerializerState, TcpSocketSerializer, socket_reader::{ReadingTcpContractFail, SocketReaderTcpStream}, tcp_connection::{ TcpSocketConnection}
};

pub async fn start<TContract, TSerializer, TSerializationMetadata, TSocketCallback>(
    socket_reader: SocketReaderTcpStream,
    connection: &Arc<TcpSocketConnection<TContract, TSerializer, TSerializationMetadata>>,
     socket_callback: &mut TSocketCallback,
    read_serializer: TSerializer,
    read_serializer_metadata: TSerializationMetadata,
    logger: Arc<dyn Logger + Send + Sync + 'static>,
)
 where
    TContract: TcpContract + Send + Sync + 'static,
    TSerializer: Send + Sync + 'static + TcpSocketSerializer<TContract, TSerializationMetadata>,
    TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
    TSocketCallback:
        SocketEventCallback<TContract, TSerializer, TSerializationMetadata> + Send +  'static,
{

    let future = read_loop(
            socket_reader,
            read_serializer,
            read_serializer_metadata,
            connection.clone(),
            socket_callback,
        );
    
    let result = AssertUnwindSafe(future).catch_unwind().await;

    match result{
        Ok(result) => {
            if let Err(err) = result{
                 logger.write_debug_info(
                "Socket Read Loop".to_string(),
                format!("Socket Read loop exited with error: {:?}", err),
                Some(connection.get_log_context().await),
            );
            }
        },
        Err(err) =>{
            logger.write_fatal_error(
                "Socket Read Loop".to_string(),
                format!("Socket Read loop exited with panic: {:?}", err),
                Some(connection.get_log_context().await),
            );

        },
    };
}

async fn read_loop<TContract, TSerializer, TSerializationMetadata, TSocketCallback>(
    mut socket_reader: SocketReaderTcpStream,
    mut read_serializer: TSerializer,
    mut meta_data: TSerializationMetadata,
    connection: Arc<TcpSocketConnection<TContract, TSerializer, TSerializationMetadata>>,
     socket_callback: &mut TSocketCallback,
) -> Result<(), ReadingTcpContractFail>
where
    TContract: TcpContract + Send + Sync + 'static,
    TSerializer: Send + Sync + 'static + TcpSocketSerializer<TContract, TSerializationMetadata>,
    TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
    TSocketCallback:
        SocketEventCallback<TContract, TSerializer, TSerializationMetadata> + Send + 'static,
{
    loop {  
        let contract = read_packet(
            &connection,
            &mut socket_reader,
            &mut read_serializer,
            &meta_data,
        )
        .await?;

        if meta_data.is_tcp_contract_related_to_metadata(&contract) {
            meta_data.apply_tcp_contract(&contract);
            connection.update_incoming_packet_to_state(&contract);
        }

        if contract.is_ping() || contract.is_pong(){
           socket_callback.payload(&connection, contract).await; 
        }else{
        if connection.next_packet_synch.has_data(){
            if let Some(mut tc) = connection.next_packet_synch.get_task_completion(&contract){
                tc.set_ok(contract);
            }
            }else{
               socket_callback.payload(&connection, contract).await;
            }
        }



        
    }
}

pub async fn read_packet<TContract, TSerializer, TSerializationMetadata>(
    connection: &TcpSocketConnection<TContract, TSerializer, TSerializationMetadata>,
    socket_reader: &mut SocketReaderTcpStream,
    read_serializer: &mut TSerializer,
    meta_data: &TSerializationMetadata,
) -> Result<TContract, ReadingTcpContractFail>
where
    TContract: TcpContract + Send + Sync + 'static,
    TSerializer: Send + Sync + 'static + TcpSocketSerializer<TContract, TSerializationMetadata>,
    TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
{
    socket_reader.start_calculating_read_size();

    let read_future = read_serializer.deserialize(socket_reader, meta_data);

    let contract = match read_while_alive(connection, read_future).await {
        Ok(read_result) => read_result?,
        Err(ReadStopped::Timeout(timeout)) => {
            connection.logger.write_debug_info(
                "read_loop".to_string(),
                format!("Read timeout {:?}", timeout),
                Some(connection.get_log_context().await),
            );

            connection.disconnect().await;
            return Err(ReadingTcpContractFail::Timeout);
        }
        Err(ReadStopped::ConnectionClosed) => {
            return Err(ReadingTcpContractFail::SocketDisconnected);
        }
    };

    if contract.is_pong() {
        connection.statistics().update_ping_pong_statistic();
    }

    connection
        .statistics()
        .update_read_amount(socket_reader.read_size);

    connection
        .statistics()
        .last_receive_moment
        .update(DateTimeAsMicroseconds::now());

    Ok(contract)
}

enum ReadStopped {
    Timeout(Duration),
    ConnectionClosed,
}

/// Awaits `read` until the connection is closed or the read lasts longer than the dead
/// disconnect timeout. `set_dead_disconnect_timeout` wakes it, and the deadline is counted
/// again from the start of this read, so the new value applies to the read in progress.
async fn read_while_alive<TContract, TSerializer, TSerializationMetadata, TResult>(
    connection: &TcpSocketConnection<TContract, TSerializer, TSerializationMetadata>,
    read: impl Future<Output = TResult>,
) -> Result<TResult, ReadStopped>
where
    TContract: TcpContract + Send + Sync + 'static,
    TSerializer: Send + Sync + 'static + TcpSocketSerializer<TContract, TSerializationMetadata>,
    TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
{
    let started = tokio::time::Instant::now();
    let mut read = pin!(read);
    let mut closed = pin!(connection.wait_until_closed());

    loop {
        // Created before the timeout is read, so a change right after it is not missed.
        let mut timeout_changed = pin!(connection.dead_disconnect_timeout_changed());
        let timeout = connection.get_dead_disconnect_timeout();
        let mut deadline =
            pin!(timeout.map(|timeout| tokio::time::sleep_until(started + timeout)));

        let step = std::future::poll_fn(|cx| {
            if let Poll::Ready(result) = read.as_mut().poll(cx) {
                return Poll::Ready(ReadStep::Read(result));
            }

            if closed.as_mut().poll(cx).is_ready() {
                return Poll::Ready(ReadStep::Stopped(ReadStopped::ConnectionClosed));
            }

            if let (Some(deadline), Some(timeout)) = (deadline.as_mut().as_pin_mut(), timeout) {
                if deadline.poll(cx).is_ready() {
                    return Poll::Ready(ReadStep::Stopped(ReadStopped::Timeout(timeout)));
                }
            }

            if timeout_changed.as_mut().poll(cx).is_ready() {
                return Poll::Ready(ReadStep::TimeoutChanged);
            }

            Poll::Pending
        })
        .await;

        match step {
            ReadStep::Read(result) => return Ok(result),
            ReadStep::Stopped(stopped) => return Err(stopped),
            ReadStep::TimeoutChanged => continue,
        }
    }
}

enum ReadStep<TResult> {
    Read(TResult),
    Stopped(ReadStopped),
    TimeoutChanged,
}

pub async fn execute_on_connected<TContract, TSerializer, TSerializationMetadata, TSocketCallback>(
    connection: &Arc<TcpSocketConnection<TContract, TSerializer, TSerializationMetadata>>,
    socket_callback: &mut TSocketCallback,
    logger: &Arc<dyn Logger + Send + Sync + 'static>,
) -> bool
where
    TContract: TcpContract + Send + Sync + 'static,
    TSerializer: Send + Sync + 'static + TcpSocketSerializer<TContract, TSerializationMetadata>,
    TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
    TSocketCallback:
        SocketEventCallback<TContract, TSerializer, TSerializationMetadata> + Send +'static,
{


    let connected_fut = socket_callback.connected(connection.clone());

    let connected_result = AssertUnwindSafe(connected_fut).catch_unwind().await;
    
    if let Err(err) = connected_result {
        logger.write_fatal_error(
            "Socket Read Loop On Connected".to_string(),
            format!("{:?}", err),
            Some(connection.get_log_context().await),
        );
        return false;
    }

    true
}

pub async fn execute_on_disconnected<
    TContract,
    TSerializer,
    TSerializationMetadata,
    TSocketCallback,
>(
    connection: &Arc<TcpSocketConnection<TContract, TSerializer, TSerializationMetadata>>,
    socket_callback: &mut TSocketCallback,
    logger: &Arc<dyn Logger + Send + Sync + 'static>,
) where
    TContract: TcpContract + Send + Sync + 'static,
    TSerializer: Send + Sync + 'static + TcpSocketSerializer<TContract, TSerializationMetadata>,
    TSerializationMetadata: TcpSerializerState<TContract> + Send + Sync + 'static,
    TSocketCallback:
        SocketEventCallback<TContract, TSerializer, TSerializationMetadata> + Send + 'static,
{

      let disconnect_fut = socket_callback.disconnected(connection.clone());

      let disconnect_result = AssertUnwindSafe(disconnect_fut).catch_unwind().await;
    
    if let Err(err) = disconnect_result {
        logger.write_fatal_error(
            "Socket Read Loop On Disconnect".to_string(),
            format!("{:?}", err),
            Some(connection.get_log_context().await),
        );
    }

}
