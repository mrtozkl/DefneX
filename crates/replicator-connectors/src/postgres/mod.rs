pub mod protocol;
pub mod source;
pub mod target;

pub use source::{FrameStream, PostgresWalSource};
pub use target::PostgresTargetWriter;

/// The deployment supplies only the password for a fixed PostgreSQL identity.
#[async_trait::async_trait]
pub trait PasswordProvider: Send + Sync {
    fn interval(&self) -> std::time::Duration;
    async fn password(&self) -> replicator_core::Result<String>;
    fn record(&self, success: bool);
}

const REAUTH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

async fn changed_password(provider: &dyn PasswordProvider, current: Option<&str>) -> String {
    loop {
        tokio::time::sleep(provider.interval()).await;
        match tokio::time::timeout(REAUTH_TIMEOUT, provider.password()).await {
            Ok(Ok(value)) if !value.is_empty() && !value.contains('\0') => {
                if Some(value.as_str()) != current {
                    return value;
                }
            }
            _ => provider.record(false),
        }
    }
}
