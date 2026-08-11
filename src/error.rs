use thiserror::Error;

/// Core error types for the Memora engine, mapping Rust failures to Python exceptions via PyO3.
#[derive(Error, Debug)]
pub enum MemoraError {
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),

    #[error("Workflow not found: {0}")]
    WorkflowNotFound(String),

    /// Indicates a lease operation failed due to epoch mismatch or another worker holding the active lease.
    #[error("Lease conflict: {0}")]
    LeaseConflict(String),

    /// Indicates an invalid state transition was attempted (e.g., parsing an unknown status or event type string).
    #[error("Invalid state transition: {0}")]
    InvalidStateTransition(String),
}
