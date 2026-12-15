use std::fmt;

/// Classification of errors to guide retry, fencing, and reporting behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Retryable failure (network hiccup, timeout, deadlock, temporary unavailability).
    Transient,
    /// Non-retryable failure (constraint violation, auth failure, unexpected runtime error).
    Fatal,
    /// Invalid or incomplete configuration.
    Config,
    /// Schema/entity mapping or type coercion failure.
    Mapping,
    /// Malformed CDC wire protocol, log record, or SQL_REDO payload.
    Protocol,
    /// Checkpoint persistence I/O failure or monotonic sequence violation.
    Checkpoint,
    /// Both primary and backup checkpoint files are corrupt or fail CRC verification.
    CheckpointCorruption,
    /// Operation stopped due to cancellation token.
    Cancelled,
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ErrorKind::Transient => write!(f, "Transient"),
            ErrorKind::Fatal => write!(f, "Fatal"),
            ErrorKind::Config => write!(f, "Config"),
            ErrorKind::Mapping => write!(f, "Mapping"),
            ErrorKind::Protocol => write!(f, "Protocol"),
            ErrorKind::Checkpoint => write!(f, "Checkpoint"),
            ErrorKind::CheckpointCorruption => write!(f, "CheckpointCorruption"),
            ErrorKind::Cancelled => write!(f, "Cancelled"),
        }
    }
}

/// Unified error type used across `replicator-core`, `replicator-engine`, and `replicator-connectors`.
#[derive(Debug, thiserror::Error)]
#[error("[{kind}] {message}")]
pub struct ReplicatorError {
    pub kind: ErrorKind,
    pub message: String,
    #[source]
    pub source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

pub type Result<T> = std::result::Result<T, ReplicatorError>;

impl ReplicatorError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    pub fn with_source(
        mut self,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        self.source = Some(Box::new(source));
        self
    }

    pub fn transient(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Transient, message)
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Fatal, message)
    }

    pub fn config(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Config, message)
    }

    pub fn mapping(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Mapping, message)
    }

    pub fn protocol(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Protocol, message)
    }

    pub fn checkpoint(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Checkpoint, message)
    }

    pub fn checkpoint_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::CheckpointCorruption, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Cancelled, message)
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn is_transient(&self) -> bool {
        self.kind == ErrorKind::Transient
    }

    pub fn is_cancelled(&self) -> bool {
        self.kind == ErrorKind::Cancelled
    }
}

impl From<std::io::Error> for ReplicatorError {
    fn from(err: std::io::Error) -> Self {
        use std::io::ErrorKind as IoKind;
        let kind = match err.kind() {
            IoKind::TimedOut
            | IoKind::Interrupted
            | IoKind::WouldBlock
            | IoKind::ConnectionReset
            | IoKind::ConnectionAborted
            | IoKind::BrokenPipe
            | IoKind::ConnectionRefused => ErrorKind::Transient,
            _ => ErrorKind::Fatal,
        };
        Self::new(kind, err.to_string()).with_source(err)
    }
}

impl From<serde_json::Error> for ReplicatorError {
    fn from(err: serde_json::Error) -> Self {
        Self::fatal(format!("JSON error: {err}")).with_source(err)
    }
}

impl From<toml::de::Error> for ReplicatorError {
    fn from(err: toml::de::Error) -> Self {
        Self::config(format!("TOML parse error: {err}")).with_source(err)
    }
}
