use std::str::FromStr;

use chrono::NaiveDateTime;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};

use super::StorageBackend;
use crate::error::MemoraError;
use crate::models::{Event, EventType, Snapshot, Workflow, WorkflowStatus};

/// SQLite storage backend for local development and testing.
pub struct SqliteStorage {
    pool: SqlitePool,
}

impl SqliteStorage {
    pub async fn new(uri: &str) -> Result<Self, MemoraError> {
        let options: SqliteConnectOptions =
            uri.parse().map_err(|e: sqlx::Error| MemoraError::Database(e))?;

        let options = options
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .busy_timeout(std::time::Duration::from_secs(5));

        // In-memory databases are per-connection in SQLite. Limit to 1 connection
        // to ensure all operations share the same database instance.
        let is_memory = uri.contains(":memory:");
        let max_conns = if is_memory { 1 } else { 5 };

        let pool = SqlitePoolOptions::new()
            .max_connections(max_conns)
            .connect_with(options)
            .await
            .map_err(MemoraError::Database)?;

        Ok(Self { pool })
    }
}

fn parse_datetime(s: &str) -> NaiveDateTime {
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f"))
        .unwrap_or_default()
}

fn parse_datetime_opt(s: Option<String>) -> Option<NaiveDateTime> {
    s.map(|s| parse_datetime(&s))
}

impl StorageBackend for SqliteStorage {
    async fn initialize(&self) -> Result<(), MemoraError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(MemoraError::Migration)?;
        Ok(())
    }

    async fn create_workflow(&self, workflow: &Workflow) -> Result<(), MemoraError> {
        sqlx::query(
            "INSERT INTO workflows (workflow_id, parent_workflow_id, workflow_name, status, lease_epoch, lease_owner, lease_expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&workflow.workflow_id)
        .bind(&workflow.parent_workflow_id)
        .bind(&workflow.workflow_name)
        .bind(workflow.status.as_str())
        .bind(workflow.lease_epoch)
        .bind(&workflow.lease_owner)
        .bind(
            workflow
                .lease_expires_at
                .map(|dt| dt.format("%Y-%m-%d %H:%M:%S").to_string()),
        )
        .execute(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        Ok(())
    }

    async fn get_workflow(&self, workflow_id: &str) -> Result<Option<Workflow>, MemoraError> {
        let row = sqlx::query(
            "SELECT workflow_id, parent_workflow_id, workflow_name, status,
                    lease_epoch, lease_owner, lease_expires_at, created_at, updated_at
             FROM workflows
             WHERE workflow_id = ?",
        )
        .bind(workflow_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        match row {
            Some(row) => {
                let status_str: String = row.get("status");
                let status = WorkflowStatus::from_str(&status_str)?;

                Ok(Some(Workflow {
                    workflow_id: row.get("workflow_id"),
                    parent_workflow_id: row.get("parent_workflow_id"),
                    workflow_name: row.get("workflow_name"),
                    status,
                    lease_epoch: row.get("lease_epoch"),
                    lease_owner: row.get("lease_owner"),
                    lease_expires_at: parse_datetime_opt(row.get("lease_expires_at")),
                    created_at: parse_datetime(&row.get::<String, _>("created_at")),
                    updated_at: parse_datetime(&row.get::<String, _>("updated_at")),
                }))
            }
            None => Ok(None),
        }
    }

    async fn update_workflow_status(
        &self,
        workflow_id: &str,
        status: WorkflowStatus,
    ) -> Result<(), MemoraError> {
        let result = sqlx::query(
            "UPDATE workflows
             SET status = ?, updated_at = datetime('now')
             WHERE workflow_id = ?",
        )
        .bind(status.as_str())
        .bind(workflow_id)
        .execute(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        if result.rows_affected() == 0 {
            return Err(MemoraError::WorkflowNotFound(workflow_id.to_string()));
        }

        Ok(())
    }

    async fn claim_lease(
        &self,
        workflow_id: &str,
        owner: &str,
        current_epoch: i64,
    ) -> Result<i64, MemoraError> {
        let new_epoch = current_epoch.checked_add(1).ok_or_else(|| {
            MemoraError::LeaseConflict(format!(
                "Lease epoch overflow for workflow '{}'",
                workflow_id
            ))
        })?;

        // Fenced UPDATE: enforces epoch matching and ensures the lease is available or expired
        let result = sqlx::query(
            "UPDATE workflows
             SET lease_epoch = ?, lease_owner = ?,
                 lease_expires_at = datetime('now', '+30 seconds'),
                 updated_at = datetime('now')
             WHERE workflow_id = ?
               AND lease_epoch = ?
               AND (lease_owner IS NULL
                    OR lease_expires_at IS NULL
                    OR lease_expires_at < datetime('now'))",
        )
        .bind(new_epoch)
        .bind(owner)
        .bind(workflow_id)
        .bind(current_epoch)
        .execute(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        if result.rows_affected() == 0 {
            return Err(MemoraError::LeaseConflict(format!(
                "Failed to claim lease for workflow '{}': epoch mismatch or lease held by another worker",
                workflow_id
            )));
        }

        Ok(new_epoch)
    }

    async fn renew_lease(
        &self,
        workflow_id: &str,
        owner: &str,
        epoch: i64,
    ) -> Result<bool, MemoraError> {
        let result = sqlx::query(
            "UPDATE workflows
             SET lease_expires_at = datetime('now', '+30 seconds'),
                 updated_at = datetime('now')
             WHERE workflow_id = ? AND lease_owner = ? AND lease_epoch = ?
               AND lease_expires_at > datetime('now')",
        )
        .bind(workflow_id)
        .bind(owner)
        .bind(epoch)
        .execute(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        Ok(result.rows_affected() > 0)
    }

    async fn clear_lease(
        &self,
        workflow_id: &str,
        owner: &str,
        epoch: i64,
    ) -> Result<(), MemoraError> {
        let result = sqlx::query(
            "UPDATE workflows
             SET lease_owner = NULL, lease_expires_at = NULL,
                 updated_at = datetime('now')
             WHERE workflow_id = ? AND lease_owner = ? AND lease_epoch = ?",
        )
        .bind(workflow_id)
        .bind(owner)
        .bind(epoch)
        .execute(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        if result.rows_affected() == 0 {
            return Err(MemoraError::LeaseConflict(format!(
                "Failed to clear lease for workflow '{}': epoch/owner mismatch",
                workflow_id
            )));
        }

        Ok(())
    }

    async fn append_event(&self, event: &Event) -> Result<i64, MemoraError> {
        let payload_str = event.payload.as_ref().map(|v| v.to_string());

        let mut tx = self.pool.begin().await.map_err(MemoraError::Database)?;

        // Atomically fence against epoch mismatch before inserting
        let wf_row = sqlx::query("SELECT lease_epoch FROM workflows WHERE workflow_id = ?")
            .bind(&event.workflow_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(MemoraError::Database)?;

        let current_epoch: i64 = wf_row.get("lease_epoch");
        if current_epoch != event.lease_epoch {
            return Err(MemoraError::LeaseConflict(format!(
                "Event epoch {} does not match workflow epoch {}",
                event.lease_epoch, current_epoch
            )));
        }

        if event.event_type == EventType::StepIntent {
            // STEP_INTENT uses INSERT OR IGNORE for idempotent retries.
            // Duplicate intents on retry attempts will be safely ignored.
            let result = sqlx::query(
                "INSERT INTO events
                     (workflow_id, step_id, event_type, lease_epoch, payload, attempt)
                 VALUES (?, ?, ?, ?, ?, ?)
                 ON CONFLICT (workflow_id, step_id, event_type, attempt) DO NOTHING",
            )
            .bind(&event.workflow_id)
            .bind(&event.step_id)
            .bind(event.event_type.as_str())
            .bind(event.lease_epoch)
            .bind(&payload_str)
            .bind(event.attempt)
            .execute(&mut *tx)
            .await
            .map_err(MemoraError::Database)?;

            if result.rows_affected() > 0 {
                let seq = result.last_insert_rowid();
                tx.commit().await.map_err(MemoraError::Database)?;
                Ok(seq)
            } else {
                let row = sqlx::query(
                    "SELECT sequence_id FROM events
                     WHERE workflow_id = ? AND step_id = ? AND event_type = ? AND attempt = ?",
                )
                .bind(&event.workflow_id)
                .bind(&event.step_id)
                .bind(event.event_type.as_str())
                .bind(event.attempt)
                .fetch_one(&mut *tx)
                .await
                .map_err(MemoraError::Database)?;

                let seq = row.get("sequence_id");
                tx.commit().await.map_err(MemoraError::Database)?;
                Ok(seq)
            }
        } else {
            let result = sqlx::query(
                "INSERT INTO events
                     (workflow_id, step_id, event_type, lease_epoch, payload, attempt)
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(&event.workflow_id)
            .bind(&event.step_id)
            .bind(event.event_type.as_str())
            .bind(event.lease_epoch)
            .bind(&payload_str)
            .bind(event.attempt)
            .execute(&mut *tx)
            .await
            .map_err(MemoraError::Database)?;

            let seq = result.last_insert_rowid();
            tx.commit().await.map_err(MemoraError::Database)?;
            Ok(seq)
        }
    }

    async fn get_events_after(
        &self,
        workflow_id: &str,
        after_sequence: i64,
    ) -> Result<Vec<Event>, MemoraError> {
        let rows = sqlx::query(
            "SELECT sequence_id, workflow_id, step_id, event_type,
                    lease_epoch, payload, attempt, created_at
             FROM events
             WHERE workflow_id = ? AND sequence_id > ?
             ORDER BY sequence_id ASC",
        )
        .bind(workflow_id)
        .bind(after_sequence)
        .fetch_all(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(row_to_event(&row)?);
        }

        Ok(events)
    }

    async fn get_latest_step_event(
        &self,
        workflow_id: &str,
        step_id: &str,
    ) -> Result<Option<Event>, MemoraError> {
        let row = sqlx::query(
            "SELECT sequence_id, workflow_id, step_id, event_type,
                    lease_epoch, payload, attempt, created_at
             FROM events
             WHERE workflow_id = ? AND step_id = ?
             ORDER BY sequence_id DESC
             LIMIT 1",
        )
        .bind(workflow_id)
        .bind(step_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        match row {
            Some(row) => Ok(Some(row_to_event(&row)?)),
            None => Ok(None),
        }
    }

    async fn save_snapshot(&self, snapshot: &Snapshot) -> Result<(), MemoraError> {
        sqlx::query(
            "INSERT INTO snapshots (workflow_id, up_to_sequence, state_blob)
             VALUES (?, ?, ?)
             ON CONFLICT (workflow_id, up_to_sequence)
             DO UPDATE SET state_blob = excluded.state_blob",
        )
        .bind(&snapshot.workflow_id)
        .bind(snapshot.up_to_sequence)
        .bind(&snapshot.state_blob)
        .execute(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        Ok(())
    }

    async fn get_latest_snapshot(
        &self,
        workflow_id: &str,
    ) -> Result<Option<Snapshot>, MemoraError> {
        let row = sqlx::query(
            "SELECT workflow_id, up_to_sequence, state_blob, created_at
             FROM snapshots
             WHERE workflow_id = ?
             ORDER BY up_to_sequence DESC
             LIMIT 1",
        )
        .bind(workflow_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(MemoraError::Database)?;

        match row {
            Some(row) => Ok(Some(Snapshot {
                workflow_id: row.get("workflow_id"),
                up_to_sequence: row.get("up_to_sequence"),
                state_blob: row.get("state_blob"),
                created_at: parse_datetime(&row.get::<String, _>("created_at")),
            })),
            None => Ok(None),
        }
    }
}

fn row_to_event(row: &sqlx::sqlite::SqliteRow) -> Result<Event, MemoraError> {
    let event_type_str: String = row.get("event_type");
    let event_type = EventType::from_str(&event_type_str)?;

    let payload_str: Option<String> = row.get("payload");
    let payload = payload_str
        .map(|s| serde_json::from_str(&s))
        .transpose()
        .map_err(MemoraError::Serialization)?;

    Ok(Event {
        sequence_id: row.get("sequence_id"),
        workflow_id: row.get("workflow_id"),
        step_id: row.get("step_id"),
        event_type,
        lease_epoch: row.get("lease_epoch"),
        payload,
        attempt: row.get("attempt"),
        created_at: parse_datetime(&row.get::<String, _>("created_at")),
    })
}
