/// Utility functions for cross-platform CAN interface handling

/// Maps CAN interface names to platform-specific names.
/// 
/// On Windows, maps common names like "can0" to PCAN format "PCAN_USBBUS1".
/// On other platforms, returns the name as-is.
/// 
/// # Arguments
/// 
/// * `name` - The CAN interface name (e.g., "can0", "can1")
/// 
/// # Returns
/// 
/// The platform-specific interface name
pub fn map_interface_name(name: &str) -> String {
    #[cfg(target_os = "windows")]
    {
        match name {
            "can0" => "PCAN_USBBUS1".to_string(),
            "can1" => "PCAN_USBBUS2".to_string(),
            "can2" => "PCAN_USBBUS3".to_string(),
            "can3" => "PCAN_USBBUS4".to_string(),
            _ => {
                // If already in PCAN format or other format, return as-is
                name.to_string()
            }
        }
    }
    
    #[cfg(not(target_os = "windows"))]
    {
        name.to_string()
    }
}
