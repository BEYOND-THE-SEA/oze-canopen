use crate::interface::CanOpenInterface;
use crate::utils::map_interface_name;
use host_can::adapter::get_adapter;
use futures_util::FutureExt;
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;
use tokio::{signal::ctrl_c, time::sleep};

/// Monitors the connection status of the CANopen interface and handles reconnections.
pub(crate) struct ConnectionMonitor {
    /// The CANopen interface being monitored.
    pub co: CanOpenInterface,
    /// Notification for reconnecting the transmitter.
    pub transmitter_reconnect: Arc<Notify>,
    /// Notification for reconnecting the receiver.
    pub receiver_reconnect: Arc<Notify>,
}

impl ConnectionMonitor {
    /// Runs the connection monitor, continuously checking the status of the CAN interface
    /// and reconnecting if necessary.
    pub async fn run(&mut self) {
        loop {
            if *self.co.close.lock().await {
                self.transmitter_reconnect.notify_one();
                self.receiver_reconnect.notify_one();
                return;
            }

            if ctrl_c().now_or_never().is_some() {
                return;
            }

            let current_connection = self.co.connection.lock().await.clone();
            let mapped_name = map_interface_name(&current_connection.can_name);
            let bitrate = current_connection.bitrate.unwrap_or(500000);
            
            // Try to open the adapter to check if interface is available
            let adapter_available = {
                get_adapter(&mapped_name, bitrate).is_ok()
            };
            if !adapter_available {
                tokio::select! {
                    _ = ctrl_c() => return,
                    _ = sleep(Duration::from_millis(100)) => {},
                };
                continue;
            }

            println!("INTERFACE connected");
            self.interface_setup(&current_connection.can_name, current_connection.bitrate).await;

            self.transmitter_reconnect.notify_one();
            self.receiver_reconnect.notify_one();
            loop {
                if *self.co.close.lock().await {
                    self.transmitter_reconnect.notify_one();
                    self.receiver_reconnect.notify_one();
                    return;
                }

                // Check if adapter is still accessible
                let adapter_available = {
                    get_adapter(&mapped_name, bitrate).is_ok()
                };
                if !adapter_available {
                    println!("STATE ERROR -> reconnect");
                    break;
                }

                if *self.co.connection.lock().await != current_connection {
                    println!("CONNECTION INTERFACE CHANGED -> reconnect");
                    break;
                }

                tokio::select! {
                    _ = ctrl_c() => return,
                    _ = sleep(Duration::from_millis(100)) => {},
                };
            }
            self.transmitter_reconnect.notify_one();
            self.receiver_reconnect.notify_one();
        }
    }

    #[cfg(target_os = "linux")]
    async fn interface_setup_bitrate(&self, interface_name: &str, bitrate: u32) {
        use std::process::Command;
        
        // On Linux, use ip link commands to manage the interface
        // Bring down the interface
        let _ = Command::new("ip")
            .args(&["link", "set", "down", interface_name])
            .output();
        
        // Set bitrate (sample point is typically 87.5% for CAN)
        let bitrate_str = format!("{}", bitrate);
        let _ = Command::new("ip")
            .args(&["link", "set", interface_name, "type", "can", "bitrate", &bitrate_str])
            .output();
        
        println!("INTERFACE set bitrate {bitrate}");
    }

    #[cfg(not(target_os = "linux"))]
    async fn interface_setup_bitrate(&self, _interface_name: &str, _bitrate: u32) {
        // On Windows/macOS, PCAN handles bitrate automatically
        // No manual configuration needed
        println!("INTERFACE bitrate handled by PCAN driver");
    }

    /// Sets up the CAN interface with the appropriate bitrate and brings it up.
    ///
    /// # Arguments
    ///
    /// * `interface_name` - The name of the CAN interface to set up.
    /// * `bitrate` - Optional bitrate for the interface.
    async fn interface_setup(&self, interface_name: &str, bitrate: Option<u32>) {
        if let Some(bitrate) = bitrate {
            self.interface_setup_bitrate(interface_name, bitrate).await;
        }

        #[cfg(target_os = "linux")]
        {
            use std::process::Command;
            // Bring up the interface
            let _ = Command::new("ip")
                .args(&["link", "set", "up", interface_name])
                .output();
        }

        println!("INTERFACE set UP");
    }
}
