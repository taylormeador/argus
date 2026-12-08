use std::time::Duration;

/// Holds tunable parameters
#[derive(Debug, Clone, Copy)]
pub struct SWIMConfig {
    pub protocol_period: Duration,
    pub ping_timeout: Duration,
    pub sync_interval: Duration,
    pub piggyback_lambda: u32,
    pub suspect_timeout_lambda: u32,
    pub probing_subgroup_size: usize,
}

/// Protocol parameters for unit tests, matching the sim and daemon configs.
#[cfg(test)]
pub(crate) fn test_config() -> SWIMConfig {
    SWIMConfig {
        protocol_period: Duration::from_millis(1000),
        ping_timeout: Duration::from_millis(500),
        sync_interval: Duration::from_secs(15),
        piggyback_lambda: 4,
        suspect_timeout_lambda: 5,
        probing_subgroup_size: 3,
    }
}
