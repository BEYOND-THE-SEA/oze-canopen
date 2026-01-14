use crate::interface::Connection;
pub use crate::message::*;
use crate::{error::CoError, interface::CanOpenInfo, utils::map_interface_name};
use host_can::adapter::get_adapter;
use host_can::frame::Frame;
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;
use tokio::{
    signal::ctrl_c,
    sync::{broadcast, Mutex},
    time::sleep,
};

const RECEIVER_CHANNEL_CAPACITY: usize = 128;

/// The `Receiver` struct is responsible for receiving CAN messages and handling reconnection logic.
pub(crate) struct Receiver {
    connection: Arc<Mutex<Connection>>,
    info: Arc<Mutex<CanOpenInfo>>,
    close: Arc<Mutex<bool>>,
    pub channel: broadcast::Sender<RxMessage>,
    pub reconnect: Arc<Notify>,
}

impl Receiver {
    /// Creates a new `Receiver` instance.
    ///
    /// # Arguments
    ///
    /// * `connection` - An `Arc<Mutex<Connection>>` to the CAN connection.
    /// * `info` - An `Arc<Mutex<CanOpenInfo>>` for sharing CANopen information.
    ///
    /// # Returns
    ///
    /// A new `Receiver` instance.
    ///
    /// # Examples
    ///
    /// ```
    /// use oze_canopen::Receiver;
    /// use std::sync::Arc;
    /// use tokio::sync::Mutex;
    ///
    /// let connection = Arc::new(Mutex::new(oze_canopen::Connection::new()));
    /// let info = Arc::new(Mutex::new(oze_canopen::CanOpenInfo::default()));
    /// let receiver = Receiver::new(connection, info);
    /// ```
    pub(crate) fn new(
        connection: Arc<Mutex<Connection>>,
        info: Arc<Mutex<CanOpenInfo>>,
        close: Arc<Mutex<bool>>,
    ) -> Self {
        Self {
            connection,
            close,
            info,
            reconnect: Arc::new(Notify::new()),
            channel: broadcast::Sender::new(RECEIVER_CHANNEL_CAPACITY),
        }
    }

    /// The main run loop for the receiver, handles reconnections and incoming messages.
    ///
    /// # Examples
    ///
    /// ```
    /// use oze_canopen::Receiver;
    ///
    /// async fn start_receiver(mut receiver: Receiver) {
    ///     receiver.run().await;
    /// }
    /// ```
    pub(crate) async fn run(&mut self) {
        loop {
            self.info.lock().await.receiver_socket = false;
            let _ = self.try_run().await;
            self.info.lock().await.receiver_socket = false;
            if *self.close.lock().await {
                return;
            }

            tokio::select! {
                _ = sleep(Duration::from_millis(100)) => {},
                _ = ctrl_c() => return,
            };
        }
    }

    async fn try_run(&mut self) -> Result<(), CoError> {
        let connection = self.connection.lock().await.clone();
        let mapped_name = map_interface_name(&connection.can_name);
        // Use default bitrate of 500000 if not specified
        let bitrate = connection.bitrate.unwrap_or(500000);
        loop {
            if *self.close.lock().await {
                return Ok(());
            }

            // Use spawn_blocking to receive frames (blocking operation)
            // Use None timeout to block until a frame is received
            // Create adapter fresh for each receive operation to avoid Send issues
            let mapped_name_clone = mapped_name.clone();
            let bitrate_clone = bitrate;
            let frame_result = tokio::select! {
                _ = ctrl_c() => return Err(CoError::Close),
                _ = self.reconnect.notified() => return Err(CoError::Close),
                result = tokio::task::spawn_blocking(move || -> Result<host_can::frame::CanFrame, String> {
                    let adapter = get_adapter(&mapped_name_clone, bitrate_clone)
                        .map_err(|e| format!("{}", e))?;
                    adapter.recv(None)
                        .map_err(|e| format!("{:?}", e))
                }) => result,
            };

            let frame = match frame_result {
                Ok(Ok(f)) => f,
                Ok(Err(e)) => {
                    eprintln!("Receive error: {:?}", e);
                    return Err(CoError::HostCan(e));
                }
                Err(e) => {
                    eprintln!("Task error: {:?}", e);
                    return Err(CoError::Io(std::io::Error::new(std::io::ErrorKind::Other, format!("Receive task error: {e}"))));
                }
            };

            let data_len = frame.data().len();
            self.info.lock().await.rx_bits += data_len * 8 + 46;
            let Some(data) = RxMessage::from(frame) else {
                eprintln!("EEE RX node data");
                continue;
            };

            self.info.lock().await.receiver_socket = true;
            let _ = self.channel.send(data);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use tokio::sync::Mutex as TokioMutex;

    #[tokio::test]
    async fn test_receiver_initialization() {
        let connection = Arc::new(TokioMutex::new(Connection {
            can_name: "not_existing_can".to_owned(),
            bitrate: None,
        }));
        let info = Arc::new(TokioMutex::new(CanOpenInfo::default()));
        let close = Arc::new(TokioMutex::new(false));
        let mut receiver = Receiver::new(connection.clone(), info.clone(), close.clone());

        assert!(receiver.channel.is_empty());

        let rec = receiver.reconnect.clone();

        let run = receiver.run();

        close.lock().await.clone_from(&true);
        rec.notify_waiters();

        run.await;
    }
}
