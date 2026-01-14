use crate::{
    error::CoError,
    interface::{CanOpenInfo, Connection},
    proto::CobId,
    utils::map_interface_name,
};
use host_can::adapter::get_adapter;
use host_can::frame::{CanFrame, Frame};
use host_can::id::StandardId;
use std::{sync::Arc, time::Duration};
use tokio::{
    signal::ctrl_c,
    sync::{mpsc, Mutex, Notify},
    time::sleep,
};

const TRANSMITTER_CHANNEL_CAPACITY: usize = 128;

/// Represents a CANopen Transmit Packet
#[derive(Debug, Clone)]
pub struct TxPacket {
    pub cob_id: CobId,
    pub data: Vec<u8>,
}

impl TxPacket {
    /// Creates a new TxPacket with given cob_id and data
    pub fn new(cob_id: u16, data: &[u8]) -> Result<Self, CoError> {
        Ok(Self {
            cob_id,
            data: Vec::from(data),
        })
    }
}

/// CANopen Transmitter for handling CAN communication
pub(crate) struct Transmitter {
    channel: mpsc::Receiver<TxPacket>,
    connection: Arc<Mutex<Connection>>,
    info: Arc<Mutex<CanOpenInfo>>,
    close: Arc<Mutex<bool>>,
    pub reconnect: Arc<Notify>,
    pub channel_sender: mpsc::Sender<TxPacket>,
}

impl Transmitter {
    /// Creates a new Transmitter
    pub(crate) fn new(
        connection: Arc<Mutex<Connection>>,
        info: Arc<Mutex<CanOpenInfo>>,
        close: Arc<Mutex<bool>>,
    ) -> Self {
        let (snd, rcv) = mpsc::channel(TRANSMITTER_CHANNEL_CAPACITY);
        Self {
            info,
            close,
            connection,
            channel: rcv,
            channel_sender: snd,
            reconnect: Arc::new(Notify::new()),
        }
    }

    /// Attempts to run the transmitter loop
    async fn try_run(&mut self) -> Result<(), CoError> {
        let connection = self.connection.lock().await.clone();
        let mapped_name = map_interface_name(&connection.can_name);
        // Use default bitrate of 500000 if not specified
        let bitrate = connection.bitrate.unwrap_or(500000);
        self.info.lock().await.transmitter_socket = true;
        loop {
            if *self.close.lock().await {
                return Ok(());
            }

            let rx = tokio::select! {
                Some(rx) = self.channel.recv() => rx,
                _ = self.reconnect.notified() => return Err(CoError::Close),
                _ = ctrl_c() => return Err(CoError::Close),
            };

            // Validate COB ID is within standard ID range (11-bit, max 0x7FF)
            if rx.cob_id > 0x7FF {
                continue;
            }

            let standard_id = StandardId::new(rx.cob_id)
                .ok_or_else(|| CoError::FrameError(format!("Invalid COB ID: {}", rx.cob_id)))?;
            let frame = CanFrame::new(standard_id, &rx.data)
                .ok_or_else(|| CoError::FrameError(format!("Transmit frame create error: {rx:?}")))?;
            
            // Create adapter fresh for each send operation to avoid Send issues
            let mapped_name_clone = mapped_name.clone();
            let bitrate_clone = bitrate;
            let result = tokio::task::spawn_blocking(move || {
                let adapter = get_adapter(&mapped_name_clone, bitrate_clone)
                    .map_err(|e| format!("{}", e))?;
                adapter.send(&frame)
                    .map_err(|e| format!("{:?}", e))?;
                Ok::<(), String>(())
            })
                .await
                .map_err(|e| CoError::Io(std::io::Error::new(std::io::ErrorKind::Other, format!("Send task error: {e}"))))?;
            result.map_err(|e| CoError::HostCan(e))?;
        }
    }

    /// Runs the transmitter loop
    pub async fn run(&mut self) {
        loop {
            self.info.lock().await.transmitter_socket = false;
            let _ = self.try_run().await;
            self.info.lock().await.transmitter_socket = false;
            if *self.close.lock().await {
                return;
            }
            tokio::select! {
                _ = sleep(Duration::from_millis(100)) => {},
                _ = ctrl_c() => return,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use tokio::sync::Mutex as TokioMutex;

    #[tokio::test]
    async fn test_transmitter_initialization() {
        let connection = Arc::new(TokioMutex::new(Connection {
            can_name: "not_existing_can".to_owned(),
            bitrate: None,
        }));
        let info = Arc::new(TokioMutex::new(CanOpenInfo::default()));
        let close = Arc::new(TokioMutex::new(false));
        let mut transmitter = Transmitter::new(connection.clone(), info.clone(), close.clone());

        assert_eq!(transmitter.channel.capacity(), TRANSMITTER_CHANNEL_CAPACITY);

        let rec = transmitter.reconnect.clone();
        let run = transmitter.run();

        close.lock().await.clone_from(&true);
        rec.notify_waiters();

        run.await;
    }
}
