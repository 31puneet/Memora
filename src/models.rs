use std::fmt;
use std::str::FromStr;

use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

use crate::error::MemoraError;

/// The lifecycle state of a workflow execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowStatus {
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

impl WorkflowStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Paused => "PAUSED",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }
}

impl fmt::Display for WorkflowStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for WorkflowStatus {
    type Err = MemoraError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "RUNNING" => Ok(Self::Running),
            "PAUSED" => Ok(Self::Paused),
            "COMPLETED" => Ok(Self::Completed),
            "FAILED" => Ok(Self::Failed),
            "CANCELLED" => Ok(Self::Cancelled),
            other => Err(MemoraError::InvalidStateTransition(format!(
                "Unknown workflow status: '{}'",
                other
            ))),
        }
    }
}

/// Classification of an event in the append-only log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventType {
    StepIntent,
    StepStarted,
    StepCompleted,
    StepFailed,
    WorkflowPaused,
    WorkflowCancelled,
}

impl EventType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StepIntent => "STEP_INTENT",
            Self::StepStarted => "STEP_STARTED",
            Self::StepCompleted => "STEP_COMPLETED",
            Self::StepFailed => "STEP_FAILED",
            Self::WorkflowPaused => "WORKFLOW_PAUSED",
            Self::WorkflowCancelled => "WORKFLOW_CANCELLED",
        }
    }
}

impl fmt::Display for EventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for EventType {
    type Err = MemoraError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "STEP_INTENT" => Ok(Self::StepIntent),
            "STEP_STARTED" => Ok(Self::StepStarted),
            "STEP_COMPLETED" => Ok(Self::StepCompleted),
            "STEP_FAILED" => Ok(Self::StepFailed),
            "WORKFLOW_PAUSED" => Ok(Self::WorkflowPaused),
            "WORKFLOW_CANCELLED" => Ok(Self::WorkflowCancelled),
            other => Err(MemoraError::InvalidStateTransition(format!(
                "Unknown event type: '{}'",
                other
            ))),
        }
    }
}

/// A workflow execution session, tracking lifecycle and lease state for distributed coordination.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workflow {
    pub workflow_id: String,
    pub parent_workflow_id: Option<String>,
    pub workflow_name: String,
    pub status: WorkflowStatus,
    pub lease_epoch: i64,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<NaiveDateTime>,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
}

/// An immutable event in the append-only journal, representing a state transition or step execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub sequence_id: i64,
    pub workflow_id: String,
    pub step_id: String,
    pub event_type: EventType,
    pub lease_epoch: i64,
    pub payload: Option<serde_json::Value>,
    pub attempt: i32,
    pub created_at: NaiveDateTime,
}

/// A compacted state snapshot used for O(1) time/memory rehydration during recovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub workflow_id: String,
    pub up_to_sequence: i64,
    pub state_blob: Vec<u8>,
    pub created_at: NaiveDateTime,
}
