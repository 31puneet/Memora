use chrono::NaiveDateTime;

use crate::error::MemoraError;
use crate::models::{Event, EventType, Snapshot, Workflow, WorkflowStatus};
use crate::storage::sqlite::SqliteStorage;
use crate::storage::StorageBackend;

async fn create_test_storage() -> SqliteStorage {
    let storage = SqliteStorage::new("sqlite::memory:")
        .await
        .expect("Failed to create in-memory SQLite storage");
    storage
        .initialize()
        .await
        .expect("Failed to run migrations");
    storage
}

fn test_workflow(id: &str, name: &str) -> Workflow {
    Workflow {
        workflow_id: id.to_string(),
        parent_workflow_id: None,
        workflow_name: name.to_string(),
        status: WorkflowStatus::Running,
        lease_epoch: 0,
        lease_owner: None,
        lease_expires_at: None,
        created_at: NaiveDateTime::default(),
        updated_at: NaiveDateTime::default(),
    }
}

fn test_event(workflow_id: &str, step_id: &str, event_type: EventType) -> Event {
    Event {
        sequence_id: 0,
        workflow_id: workflow_id.to_string(),
        step_id: step_id.to_string(),
        event_type,
        lease_epoch: 0,
        payload: None,
        attempt: 1,
        created_at: NaiveDateTime::default(),
    }
}

#[tokio::test]
async fn test_initialize_creates_tables() {
    let storage = create_test_storage().await;

    let wf = storage.get_workflow("nonexistent").await.unwrap();
    assert!(wf.is_none());

    let events = storage.get_events_after("nonexistent", 0).await.unwrap();
    assert!(events.is_empty());

    let snap = storage.get_latest_snapshot("nonexistent").await.unwrap();
    assert!(snap.is_none());
}

#[tokio::test]
async fn test_create_and_get_workflow() {
    let storage = create_test_storage().await;

    storage
        .create_workflow(&test_workflow("wf_1", "test_agent"))
        .await
        .unwrap();

    let wf = storage.get_workflow("wf_1").await.unwrap().unwrap();
    assert_eq!(wf.workflow_id, "wf_1");
    assert_eq!(wf.workflow_name, "test_agent");
    assert_eq!(wf.status, WorkflowStatus::Running);
    assert_eq!(wf.lease_epoch, 0);
    assert!(wf.lease_owner.is_none());
    assert!(wf.lease_expires_at.is_none());
}

#[tokio::test]
async fn test_update_workflow_status() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_2", "agent"))
        .await
        .unwrap();

    storage
        .update_workflow_status("wf_2", WorkflowStatus::Completed)
        .await
        .unwrap();

    let wf = storage.get_workflow("wf_2").await.unwrap().unwrap();
    assert_eq!(wf.status, WorkflowStatus::Completed);
}

#[tokio::test]
async fn test_update_nonexistent_workflow_returns_error() {
    let storage = create_test_storage().await;

    let result = storage
        .update_workflow_status("nonexistent", WorkflowStatus::Failed)
        .await;

    assert!(matches!(result, Err(MemoraError::WorkflowNotFound(_))));
}

#[tokio::test]
async fn test_claim_lease() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_3", "agent"))
        .await
        .unwrap();

    let new_epoch = storage.claim_lease("wf_3", "worker_1", 0).await.unwrap();
    assert_eq!(new_epoch, 1);

    let wf = storage.get_workflow("wf_3").await.unwrap().unwrap();
    assert_eq!(wf.lease_epoch, 1);
    assert_eq!(wf.lease_owner.as_deref(), Some("worker_1"));
    assert!(wf.lease_expires_at.is_some());
}

#[tokio::test]
async fn test_renew_lease() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_4", "agent"))
        .await
        .unwrap();

    storage.claim_lease("wf_4", "worker_1", 0).await.unwrap();

    let renewed = storage.renew_lease("wf_4", "worker_1", 1).await.unwrap();
    assert!(renewed);

    let wf = storage.get_workflow("wf_4").await.unwrap().unwrap();
    assert_eq!(wf.lease_epoch, 1);
    assert_eq!(wf.lease_owner.as_deref(), Some("worker_1"));
}

#[tokio::test]
async fn test_append_and_query_events() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_5", "agent"))
        .await
        .unwrap();

    let mut event1 = test_event("wf_5", "step_1", EventType::StepStarted);
    event1.payload = Some(serde_json::json!({"input": "test"}));

    let mut event2 = test_event("wf_5", "step_1", EventType::StepCompleted);
    event2.payload = Some(serde_json::json!({"output": "result"}));

    let seq1 = storage.append_event(&event1).await.unwrap();
    let seq2 = storage.append_event(&event2).await.unwrap();

    assert!(seq2 > seq1);

    let events = storage.get_events_after("wf_5", 0).await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].step_id, "step_1");
    assert_eq!(events[0].event_type, EventType::StepStarted);
    assert_eq!(events[1].event_type, EventType::StepCompleted);

    assert_eq!(
        events[0].payload.as_ref().unwrap(),
        &serde_json::json!({"input": "test"})
    );
}

#[tokio::test]
async fn test_event_uniqueness_constraint() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_6", "agent"))
        .await
        .unwrap();

    let event = test_event("wf_6", "step_1", EventType::StepStarted);
    storage.append_event(&event).await.unwrap();

    let result = storage.append_event(&event).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_event_idempotent_intent() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_7", "agent"))
        .await
        .unwrap();

    let intent = test_event("wf_7", "step_1", EventType::StepIntent);

    let seq1 = storage.append_event(&intent).await.unwrap();
    let seq2 = storage.append_event(&intent).await.unwrap();

    assert_eq!(seq1, seq2);
}

#[tokio::test]
async fn test_save_and_load_snapshot() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_8", "agent"))
        .await
        .unwrap();

    let state_data = serde_json::json!({"step_1": "result_1", "step_2": "result_2"});
    let snapshot = Snapshot {
        workflow_id: "wf_8".to_string(),
        up_to_sequence: 42,
        state_blob: serde_json::to_vec(&state_data).unwrap(),
        created_at: NaiveDateTime::default(),
    };

    storage.save_snapshot(&snapshot).await.unwrap();

    let loaded = storage.get_latest_snapshot("wf_8").await.unwrap().unwrap();
    assert_eq!(loaded.workflow_id, "wf_8");
    assert_eq!(loaded.up_to_sequence, 42);

    let loaded_data: serde_json::Value = serde_json::from_slice(&loaded.state_blob).unwrap();
    assert_eq!(loaded_data, state_data);
}

#[tokio::test]
async fn test_get_events_after_sequence() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_9", "agent"))
        .await
        .unwrap();

    for i in 1..=3 {
        let event = test_event("wf_9", &format!("step_{}", i), EventType::StepCompleted);
        storage.append_event(&event).await.unwrap();
    }

    let all_events = storage.get_events_after("wf_9", 0).await.unwrap();
    assert_eq!(all_events.len(), 3);

    let first_seq = all_events[0].sequence_id;
    let after_first = storage.get_events_after("wf_9", first_seq).await.unwrap();
    assert_eq!(after_first.len(), 2);
    assert_eq!(after_first[0].step_id, "step_2");
    assert_eq!(after_first[1].step_id, "step_3");
}

#[tokio::test]
async fn test_zombie_worker_append_rejected() {
    let storage = create_test_storage().await;
    storage
        .create_workflow(&test_workflow("wf_zombie", "agent"))
        .await
        .unwrap();

    // Worker 1 claims lease (epoch becomes 1)
    let new_epoch = storage.claim_lease("wf_zombie", "worker_1", 0).await.unwrap();
    assert_eq!(new_epoch, 1);

    // Worker 1 tries to append event with epoch 1 -> should succeed
    let mut event = test_event("wf_zombie", "step_1", EventType::StepStarted);
    event.lease_epoch = 1;
    storage.append_event(&event).await.unwrap();

    // Worker 1's lease expires or gets cleared
    storage.clear_lease("wf_zombie", "worker_1", 1).await.unwrap();

    // Worker 2 claims lease (epoch becomes 2)
    storage.claim_lease("wf_zombie", "worker_2", 1).await.unwrap();

    // Zombie Worker 1 tries to append event with old epoch 1 -> should FAIL
    let mut zombie_event = test_event("wf_zombie", "step_2", EventType::StepStarted);
    zombie_event.lease_epoch = 1; // old epoch
    let result = storage.append_event(&zombie_event).await;

    assert!(matches!(result, Err(MemoraError::LeaseConflict(_))));
}
