use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

pub(crate) const DEFAULT_MAX_SEND_PAYLOAD_SIZE: usize = 1024 * 1024 * 3;
pub(crate) const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_SERVER_DEAD_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// What a server or a client hands to every connection it creates.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TcpConnectionOptions {
    /// Timeout of one write to the socket.
    pub send_timeout: Duration,
    /// The most bytes written to the socket at once.
    pub max_send_payload_size: usize,
    /// Silence after which the connection is closed. `None` - never.
    pub dead_disconnect_timeout: Option<Duration>,
    /// The most bytes queued by `send*` and not yet written to the socket.
    /// `None` - no limit.
    pub max_send_buffer_size: Option<usize>,
}

impl TcpConnectionOptions {
    pub fn server_defaults() -> Self {
        Self {
            send_timeout: DEFAULT_SEND_TIMEOUT,
            max_send_payload_size: DEFAULT_MAX_SEND_PAYLOAD_SIZE,
            dead_disconnect_timeout: Some(DEFAULT_SERVER_DEAD_DISCONNECT_TIMEOUT),
            max_send_buffer_size: None,
        }
    }
}

/// Zero would make the writer loop forever on empty slices.
pub(crate) fn assert_max_send_payload_size(value: usize) {
    assert!(value > 0, "max_send_payload_size must be greater than 0");
}

/// `Option<Duration>` changed through `&self`. Microseconds, `u64::MAX` is `None`.
pub(crate) struct AtomicOptionalDuration(AtomicU64);

impl AtomicOptionalDuration {
    const NONE: u64 = u64::MAX;

    pub fn new(value: Option<Duration>) -> Self {
        Self(AtomicU64::new(Self::encode(value)))
    }

    pub fn get(&self) -> Option<Duration> {
        let value = self.0.load(Ordering::SeqCst);
        if value == Self::NONE {
            return None;
        }

        Some(Duration::from_micros(value))
    }

    pub fn set(&self, value: Option<Duration>) {
        self.0.store(Self::encode(value), Ordering::SeqCst);
    }

    fn encode(value: Option<Duration>) -> u64 {
        match value {
            Some(value) => u64::try_from(value.as_micros())
                .unwrap_or(Self::NONE - 1)
                .min(Self::NONE - 1),
            None => Self::NONE,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_optional_duration_round_trip() {
        let value = AtomicOptionalDuration::new(Some(Duration::from_secs(20)));
        assert_eq!(value.get(), Some(Duration::from_secs(20)));

        value.set(None);
        assert_eq!(value.get(), None);

        value.set(Some(Duration::from_millis(1500)));
        assert_eq!(value.get(), Some(Duration::from_millis(1500)));

        value.set(Some(Duration::MAX));
        assert!(value.get().is_some());
    }
}
