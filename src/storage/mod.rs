pub mod sqlite;

#[cfg(test)]
mod tests;

use async_trait::async_trait;

use crate::error::MemoraError;
use crate::models::{Event, Snapshot, Workflow, WorkflowStatus};

/// Abstract storage backend defining all database operations.
/// Uses `async_trait` for dynamic dispatch between SQLite (local) and PostgreSQL (production).
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn initialize(&self) -> Result<(), MemoraError>;

    async fn create_workflow(&self, workflow: &Workflow) -> Result<(), MemoraError>;
    
    async fn get_workflow(&self, workflow_id: &str) -> Result<Option<Workflow>, MemoraError>;
    
    async fn update_workflow_status(
        &self,
        workflow_id: &str,
        status: WorkflowStatus,
    ) -> Result<(), MemoraError>;

    /// Atomically claim a workflow lease. Succeeds only if `current_epoch` matches
    /// and the lease is either unheld or expired. Returns the new incremented epoch.
    async fn claim_lease(
        &self,
        workflow_id: &str,
        owner: &str,
        current_epoch: i64,
    ) -> Result<i64, MemoraError>;

    /// Renew an active lease without incrementing the epoch to prevent self-fencing.
    async fn renew_lease(
        &self,
        workflow_id: &str,
        owner: &str,
        epoch: i64,
    ) -> Result<bool, MemoraError>;

    async fn clear_lease(
        &self,
        workflow_id: &str,
        owner: &str,
        epoch: i64,
    ) -> Result<(), MemoraError>;

    /// Appends an event to the journal.
    /// `StepIntent` events use ON CONFLICT DO NOTHING for idempotent retries.
    /// Other events enforce the `(workflow_id, step_id, event_type, attempt)` constraint.
    async fn append_event(&self, event: &Event) -> Result<i64, MemoraError>;

    async fn get_events_after(
        &self,
        workflow_id: &str,
        after_sequence: i64,
    ) -> Result<Vec<Event>, MemoraError>;

    /// Get the most recent event for a specific step to determine if it has already completed during replay.
    async fn get_latest_step_event(
        &self,
        workflow_id: &str,
        step_id: &str,
    ) -> Result<Option<Event>, MemoraError>;

    async fn save_snapshot(&self, snapshot: &Snapshot) -> Result<(), MemoraError>;

    async fn get_latest_snapshot(
        &self,
        workflow_id: &str,
    ) -> Result<Option<Snapshot>, MemoraError>;
}
