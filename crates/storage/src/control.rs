use crate::turso_util::{
    checkpoint_database, configure_turso_connection, is_retryable_turso_error, retry_busy,
};
use common::{
    DeployAsset, DeployConfig, DeployServerModule, DeployTokenCapabilities, DeploymentDetails,
    DeploymentSummary, PlatformError, Result,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex as AsyncMutex;
use turso::transaction::{Transaction, TransactionBehavior};
use turso::{Builder, Connection, Database, Row};

const CONTROL_SCHEMA_VERSION: i64 = 1;
const MAX_DEPLOYMENTS_PER_WORKER: i64 = 5;

const CONTROL_V1_TABLE_COLUMNS: &[(&str, &[&str])] = &[
    ("control_migrations", &["version", "applied_at_ms"]),
    (
        "deployments",
        &[
            "deployment_id",
            "worker_name",
            "source",
            "config_json",
            "assets_json",
            "server_modules_json",
            "asset_headers",
            "created_at_ms",
            "expires_at_ms",
        ],
    ),
    ("active_deployments", &["worker_name", "deployment_id"]),
    (
        "deploy_tokens",
        &[
            "id",
            "name",
            "token_hash",
            "created_at_unix",
            "expires_at_unix",
            "max_uses",
            "uses",
            "last_used_at_unix",
            "capabilities_json",
        ],
    ),
    ("migration_state", &["name", "completed_at_ms", "details"]),
    (
        "restore_diagnostics",
        &[
            "worker_name",
            "deployment_id",
            "ok",
            "error",
            "updated_at_ms",
        ],
    ),
];

struct ControlDatabaseSlot {
    path: PathBuf,
    open_lock: AsyncMutex<()>,
    active: Mutex<Weak<Database>>,
}

impl ControlDatabaseSlot {
    async fn acquire(&self) -> Result<Arc<Database>> {
        if let Some(database) = self
            .active
            .lock()
            .expect("control database slot lock poisoned")
            .upgrade()
        {
            return Ok(database);
        }
        let _guard = self.open_lock.lock().await;
        if let Some(database) = self
            .active
            .lock()
            .expect("control database slot lock poisoned")
            .upgrade()
        {
            return Ok(database);
        }
        let database = Arc::new(
            Builder::new_local(&self.path.to_string_lossy())
                .build()
                .await
                .map_err(control_error)?,
        );
        *self
            .active
            .lock()
            .expect("control database slot lock poisoned") = Arc::downgrade(&database);
        Ok(database)
    }

    fn is_open(&self) -> bool {
        self.active
            .lock()
            .expect("control database slot lock poisoned")
            .strong_count()
            > 0
    }
}

struct ControlConnection {
    _database: Arc<Database>,
    conn: Connection,
}

impl std::ops::Deref for ControlConnection {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.conn
    }
}

#[derive(Clone)]
pub struct ControlStore {
    db: Arc<ControlDatabaseSlot>,
}

#[derive(Debug, Clone)]
pub struct ControlDeployment {
    pub worker: String,
    pub deployment_id: String,
    pub source: String,
    pub config: DeployConfig,
    pub assets: Vec<DeployAsset>,
    pub server_modules: Vec<DeployServerModule>,
    pub asset_headers: Option<String>,
    pub created_at_ms: i64,
    pub expires_at_ms: Option<i64>,
    pub active: bool,
}

impl ControlDeployment {
    pub fn summary(&self) -> DeploymentSummary {
        DeploymentSummary {
            worker: self.worker.clone(),
            deployment_id: self.deployment_id.clone(),
            created_at_ms: self.created_at_ms,
            active: self.active,
            temporary: self.expires_at_ms.is_some(),
            expires_at_ms: self.expires_at_ms,
        }
    }

    pub fn details(&self) -> DeploymentDetails {
        DeploymentDetails {
            summary: self.summary(),
            source: self.source.clone(),
            config: self.config.clone(),
            assets: self.assets.clone(),
            server_modules: self.server_modules.clone(),
            asset_headers: self.asset_headers.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlDeployToken {
    pub id: String,
    pub name: Option<String>,
    pub token_hash: String,
    pub created_at_unix: u64,
    pub expires_at_unix: Option<u64>,
    pub max_uses: Option<u64>,
    pub uses: u64,
    pub last_used_at_unix: Option<u64>,
    pub capabilities: DeployTokenCapabilities,
}

#[derive(Debug, Clone)]
pub struct ControlRestoreFailure {
    pub worker: String,
    pub deployment_id: Option<String>,
    pub error: String,
}

impl ControlStore {
    pub async fn open(store_dir: impl AsRef<Path>) -> Result<Self> {
        let store_dir = store_dir.as_ref();
        tokio::fs::create_dir_all(store_dir)
            .await
            .map_err(|error| {
                PlatformError::internal(format!(
                    "failed to create control store directory {}: {error}",
                    store_dir.display()
                ))
            })?;
        let path = store_dir.join("control.db");
        let store = Self {
            db: Arc::new(ControlDatabaseSlot {
                path,
                open_lock: AsyncMutex::new(()),
                active: Mutex::new(Weak::new()),
            }),
        };
        store.migrate().await?;
        Ok(store)
    }

    pub fn path(&self) -> &Path {
        &self.db.path
    }

    pub fn is_database_open(&self) -> bool {
        self.db.is_open()
    }

    async fn connect(&self) -> Result<ControlConnection> {
        let database = self.db.acquire().await?;
        let conn = database.connect().map_err(control_error)?;
        configure_turso_connection(&conn, control_error)?;
        conn.execute("PRAGMA foreign_keys = ON", ())
            .await
            .map_err(control_error)?;
        conn.execute("PRAGMA synchronous = FULL", ())
            .await
            .map_err(control_error)?;
        Ok(ControlConnection {
            _database: database,
            conn,
        })
    }

    async fn migrate(&self) -> Result<()> {
        let conn = self.connect().await?;
        let already_current = Self::inspect_existing_schema(&conn).await?;
        if already_current && Self::validate_v1_schema_on(&conn).await.is_ok() {
            return Ok(());
        }
        // Keep the underlying Turso `Database` alive across the DDL transaction and
        // schema verification so startup opens `control.db` once instead of three times.
        let _db_pin = Arc::clone(&conn._database);
        drop(conn);
        self.with_write_transaction(|tx| {
            Box::pin(async move {
                tx.execute(
                    "CREATE TABLE IF NOT EXISTS control_migrations (
                       version INTEGER PRIMARY KEY,
                       applied_at_ms INTEGER NOT NULL
                     )",
                    (),
                )
                .await?;
                tx.execute(
                    "CREATE TABLE IF NOT EXISTS deployments (
                       deployment_id TEXT PRIMARY KEY,
                       worker_name TEXT NOT NULL,
                       source TEXT NOT NULL,
                       config_json TEXT NOT NULL,
                       assets_json TEXT NOT NULL,
                       server_modules_json TEXT NOT NULL,
                       asset_headers TEXT,
                       created_at_ms INTEGER NOT NULL,
                       expires_at_ms INTEGER,
                       UNIQUE(worker_name, deployment_id)
                     )",
                    (),
                )
                .await?;
                tx.execute(
                    "CREATE INDEX IF NOT EXISTS deployments_worker_created
                     ON deployments(worker_name, created_at_ms DESC, deployment_id DESC)",
                    (),
                )
                .await?;
                tx.execute(
                    "CREATE TABLE IF NOT EXISTS active_deployments (
                       worker_name TEXT PRIMARY KEY,
                       deployment_id TEXT NOT NULL,
                       FOREIGN KEY(worker_name, deployment_id)
                         REFERENCES deployments(worker_name, deployment_id)
                     )",
                    (),
                )
                .await?;
                tx.execute(
                    "CREATE TABLE IF NOT EXISTS deploy_tokens (
                       id TEXT PRIMARY KEY,
                       name TEXT,
                       token_hash TEXT NOT NULL UNIQUE,
                       created_at_unix INTEGER NOT NULL,
                       expires_at_unix INTEGER,
                       max_uses INTEGER,
                       uses INTEGER NOT NULL,
                       last_used_at_unix INTEGER,
                       capabilities_json TEXT NOT NULL
                     )",
                    (),
                )
                .await?;
                tx.execute(
                    "CREATE TABLE IF NOT EXISTS migration_state (
                       name TEXT PRIMARY KEY,
                       completed_at_ms INTEGER NOT NULL,
                       details TEXT
                     )",
                    (),
                )
                .await?;
                tx.execute(
                    "CREATE TABLE IF NOT EXISTS restore_diagnostics (
                       worker_name TEXT PRIMARY KEY,
                       deployment_id TEXT,
                       ok INTEGER NOT NULL,
                       error TEXT,
                       updated_at_ms INTEGER NOT NULL
                     )",
                    (),
                )
                .await?;
                tx.execute(
                    "INSERT OR IGNORE INTO control_migrations(version, applied_at_ms)
                     VALUES (?1, ?2)",
                    (
                        CONTROL_SCHEMA_VERSION,
                        epoch_ms_i64().map_err(to_turso_error)?,
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await?;
        let verify_conn = self.connect().await?;
        Self::validate_v1_schema_on(&verify_conn).await
    }

    async fn inspect_existing_schema(conn: &ControlConnection) -> Result<bool> {
        let mut migrations = conn
            .query(
                "SELECT 1 FROM sqlite_schema
                 WHERE type = 'table' AND name = 'control_migrations'",
                (),
            )
            .await
            .map_err(control_error)?;
        if migrations.next().await.map_err(control_error)?.is_some() {
            let mut versions = conn
                .query(
                    "SELECT COALESCE(MAX(version), 0) FROM control_migrations",
                    (),
                )
                .await
                .map_err(control_error)?;
            let version = versions
                .next()
                .await
                .map_err(control_error)?
                .ok_or_else(|| PlatformError::internal("control schema version is unavailable"))?
                .get::<i64>(0)
                .map_err(control_error)?;
            if version != CONTROL_SCHEMA_VERSION {
                return Err(PlatformError::internal(format!(
                    "unsupported future control database schema version {version}"
                )));
            }
            return Ok(true);
        }

        let mut tables = conn
            .query(
                "SELECT name FROM sqlite_schema
                 WHERE type = 'table' AND name NOT LIKE 'sqlite_%' LIMIT 1",
                (),
            )
            .await
            .map_err(control_error)?;
        if let Some(row) = tables.next().await.map_err(control_error)? {
            let name = row.get::<String>(0).map_err(control_error)?;
            return Err(PlatformError::internal(format!(
                "unrecognized control database format: table {name} exists without migration state"
            )));
        }
        Ok(false)
    }

    async fn validate_v1_schema_on(conn: &ControlConnection) -> Result<()> {
        for &(table, expected_columns) in CONTROL_V1_TABLE_COLUMNS {
            let mut rows = conn
                .query(&format!("PRAGMA table_info({table})"), ())
                .await
                .map_err(control_error)?;
            let mut actual_columns = Vec::new();
            while let Some(row) = rows.next().await.map_err(control_error)? {
                actual_columns.push(row.get::<String>(1).map_err(control_error)?);
            }
            if actual_columns
                .iter()
                .map(String::as_str)
                .ne(expected_columns.iter().copied())
            {
                return Err(PlatformError::internal(format!(
                    "unrecognized control database schema: table {table} has columns [{}], expected [{}]",
                    actual_columns.join(", "),
                    expected_columns.join(", "),
                )));
            }
        }
        Ok(())
    }

    pub async fn insert_deployment(&self, deployment: &ControlDeployment) -> Result<()> {
        let deployment = deployment.clone();
        self.with_write_transaction(move |tx| {
            let deployment = deployment.clone();
            Box::pin(async move {
                insert_deployment_tx(tx, &deployment).await?;
                tx.execute(
                    "INSERT INTO active_deployments(worker_name, deployment_id)
                     VALUES (?1, ?2)
                     ON CONFLICT(worker_name) DO UPDATE SET deployment_id = excluded.deployment_id",
                    (
                        deployment.worker.as_str(),
                        deployment.deployment_id.as_str(),
                    ),
                )
                .await?;
                prune_deployments_tx(tx, &deployment.worker).await?;
                tx.execute(
                    "DELETE FROM restore_diagnostics WHERE worker_name = ?1",
                    (deployment.worker.as_str(),),
                )
                .await?;
                Ok(())
            })
        })
        .await
    }

    pub async fn list_deployments(&self, worker: Option<&str>) -> Result<Vec<DeploymentSummary>> {
        let conn = self.connect().await?;
        let sql_all = "SELECT d.deployment_id, d.worker_name, d.created_at_ms, d.expires_at_ms,
                              CASE WHEN a.deployment_id = d.deployment_id THEN 1 ELSE 0 END
                       FROM deployments d
                       LEFT JOIN active_deployments a ON a.worker_name = d.worker_name
                       ORDER BY d.worker_name, d.created_at_ms DESC, d.deployment_id DESC";
        let sql_worker = "SELECT d.deployment_id, d.worker_name, d.created_at_ms, d.expires_at_ms,
                                 CASE WHEN a.deployment_id = d.deployment_id THEN 1 ELSE 0 END
                          FROM deployments d
                          LEFT JOIN active_deployments a ON a.worker_name = d.worker_name
                          WHERE d.worker_name = ?1
                          ORDER BY d.created_at_ms DESC, d.deployment_id DESC";
        let mut rows = match worker {
            Some(worker) => conn.query(sql_worker, (worker,)).await,
            None => conn.query(sql_all, ()).await,
        }
        .map_err(control_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(control_error)? {
            let expires_at_ms = row.get::<Option<i64>>(3).map_err(control_error)?;
            out.push(DeploymentSummary {
                deployment_id: row.get::<String>(0).map_err(control_error)?,
                worker: row.get::<String>(1).map_err(control_error)?,
                created_at_ms: row.get::<i64>(2).map_err(control_error)?,
                expires_at_ms,
                temporary: expires_at_ms.is_some(),
                active: row.get::<i64>(4).map_err(control_error)? != 0,
            });
        }
        Ok(out)
    }

    pub async fn get_deployment(&self, deployment_id: &str) -> Result<ControlDeployment> {
        let conn = self.connect().await?;
        let mut rows = conn
            .query(
                "SELECT d.deployment_id, d.worker_name, d.source, d.config_json,
                        d.assets_json, d.server_modules_json, d.asset_headers,
                        d.created_at_ms, d.expires_at_ms,
                        CASE WHEN a.deployment_id = d.deployment_id THEN 1 ELSE 0 END
                 FROM deployments d
                 LEFT JOIN active_deployments a ON a.worker_name = d.worker_name
                 WHERE d.deployment_id = ?1",
                (deployment_id,),
            )
            .await
            .map_err(control_error)?;
        rows.next()
            .await
            .map_err(control_error)?
            .map(|row| deployment_from_row(&row))
            .transpose()?
            .ok_or_else(|| PlatformError::not_found("deployment not found"))
    }

    pub async fn active_deployments(&self) -> Result<Vec<ControlDeployment>> {
        let conn = self.connect().await?;
        let mut rows = conn
            .query(
                "SELECT d.deployment_id, d.worker_name, d.source, d.config_json,
                        d.assets_json, d.server_modules_json, d.asset_headers,
                        d.created_at_ms, d.expires_at_ms, 1
                 FROM active_deployments a
                 JOIN deployments d ON d.deployment_id = a.deployment_id
                 ORDER BY d.worker_name",
                (),
            )
            .await
            .map_err(control_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(control_error)? {
            out.push(deployment_from_row(&row)?);
        }
        Ok(out)
    }

    pub async fn deactivate_worker(&self, worker: &str) -> Result<bool> {
        let worker = worker.to_string();
        let changed = self
            .with_write_transaction(move |tx| {
                let worker = worker.clone();
                Box::pin(async move {
                    let changed = tx
                        .execute(
                            "DELETE FROM active_deployments WHERE worker_name = ?1",
                            (worker.as_str(),),
                        )
                        .await?;
                    tx.execute(
                        "DELETE FROM restore_diagnostics WHERE worker_name = ?1",
                        (worker.as_str(),),
                    )
                    .await?;
                    Ok(changed)
                })
            })
            .await?;
        Ok(changed > 0)
    }

    pub async fn deactivate_deployment(&self, worker: &str, deployment_id: &str) -> Result<bool> {
        let worker = worker.to_string();
        let deployment_id = deployment_id.to_string();
        let changed = self
            .with_write_transaction(move |tx| {
                let worker = worker.clone();
                let deployment_id = deployment_id.clone();
                Box::pin(async move {
                    tx.execute(
                        "DELETE FROM active_deployments WHERE worker_name = ?1 AND deployment_id = ?2",
                        (worker.as_str(), deployment_id.as_str()),
                    )
                    .await
                })
            })
            .await?;
        Ok(changed > 0)
    }

    pub async fn activate_deployment(
        &self,
        worker: &str,
        deployment_id: &str,
    ) -> Result<ControlDeployment> {
        let deployment = self.get_deployment(deployment_id).await?;
        if deployment.worker != worker {
            return Err(PlatformError::bad_request(
                "deployment does not belong to requested worker",
            ));
        }
        let worker_owned = worker.to_string();
        let deployment_id_owned = deployment_id.to_string();
        self.with_write_transaction(move |tx| {
            let worker = worker_owned.clone();
            let deployment_id = deployment_id_owned.clone();
            Box::pin(async move {
                tx.execute(
                    "INSERT INTO active_deployments(worker_name, deployment_id)
                     VALUES (?1, ?2)
                     ON CONFLICT(worker_name) DO UPDATE SET deployment_id = excluded.deployment_id",
                    (worker.as_str(), deployment_id.as_str()),
                )
                .await?;
                tx.execute(
                    "DELETE FROM restore_diagnostics WHERE worker_name = ?1",
                    (worker.as_str(),),
                )
                .await?;
                Ok(())
            })
        })
        .await?;
        Ok(ControlDeployment {
            active: true,
            ..deployment
        })
    }

    pub async fn record_restore_result(
        &self,
        worker: &str,
        deployment_id: Option<&str>,
        result: &Result<()>,
    ) -> Result<()> {
        let (ok, error) = match result {
            Ok(()) => (1_i64, None),
            Err(error) => (0_i64, Some(error.to_string())),
        };
        let conn = self.connect().await?;
        retry_execute(|| async {
            conn.execute(
                "INSERT INTO restore_diagnostics(worker_name, deployment_id, ok, error, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(worker_name) DO UPDATE SET
                   deployment_id = excluded.deployment_id,
                   ok = excluded.ok,
                   error = excluded.error,
                   updated_at_ms = excluded.updated_at_ms",
                (
                    worker,
                    deployment_id,
                    ok,
                    error.clone(),
                    epoch_ms_i64().map_err(to_turso_error)?,
                ),
            )
            .await
        })
        .await?;
        Ok(())
    }

    pub async fn restore_failures(&self) -> Result<Vec<ControlRestoreFailure>> {
        let conn = self.connect().await?;
        let mut rows = conn
            .query(
                "SELECT worker_name, deployment_id, error
                 FROM restore_diagnostics WHERE ok = 0 ORDER BY worker_name",
                (),
            )
            .await
            .map_err(control_error)?;
        let mut failures = Vec::new();
        while let Some(row) = rows.next().await.map_err(control_error)? {
            failures.push(ControlRestoreFailure {
                worker: row.get::<String>(0).map_err(control_error)?,
                deployment_id: row.get::<Option<String>>(1).map_err(control_error)?,
                error: row
                    .get::<Option<String>>(2)
                    .map_err(control_error)?
                    .unwrap_or_else(|| "unknown restoration failure".to_string()),
            });
        }
        Ok(failures)
    }

    pub async fn insert_token(&self, token: &ControlDeployToken) -> Result<bool> {
        let conn = self.connect().await?;
        let changed = retry_execute(|| insert_token_tx(&conn, token)).await?;
        Ok(changed == 1)
    }

    pub async fn list_tokens(&self, now: u64) -> Result<Vec<ControlDeployToken>> {
        self.delete_expired_tokens(now).await?;
        let conn = self.connect().await?;
        let mut rows = conn
            .query(
                "SELECT id, name, token_hash, created_at_unix, expires_at_unix,
                        max_uses, uses, last_used_at_unix, capabilities_json
                 FROM deploy_tokens ORDER BY created_at_unix, id",
                (),
            )
            .await
            .map_err(control_error)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(control_error)? {
            out.push(token_from_row(&row)?);
        }
        Ok(out)
    }

    pub async fn get_token(&self, id: &str, now: u64) -> Result<ControlDeployToken> {
        self.delete_expired_tokens(now).await?;
        self.get_token_where("id", id).await
    }

    pub async fn get_token_by_hash(&self, hash: &str) -> Result<Option<ControlDeployToken>> {
        match self.get_token_where("token_hash", hash).await {
            Ok(token) => Ok(Some(token)),
            Err(error) if error.kind() == common::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn get_token_where(&self, field: &str, value: &str) -> Result<ControlDeployToken> {
        let conn = self.connect().await?;
        let sql = match field {
            "id" => {
                "SELECT id, name, token_hash, created_at_unix, expires_at_unix,
                        max_uses, uses, last_used_at_unix, capabilities_json
                 FROM deploy_tokens WHERE id = ?1"
            }
            "token_hash" => {
                "SELECT id, name, token_hash, created_at_unix, expires_at_unix,
                        max_uses, uses, last_used_at_unix, capabilities_json
                 FROM deploy_tokens WHERE token_hash = ?1"
            }
            _ => unreachable!("fixed token selector"),
        };
        let mut rows = conn.query(sql, (value,)).await.map_err(control_error)?;
        rows.next()
            .await
            .map_err(control_error)?
            .map(|row| token_from_row(&row))
            .transpose()?
            .ok_or_else(|| PlatformError::not_found("token not found"))
    }

    pub async fn consume_token(&self, id: &str, now: u64) -> Result<bool> {
        let conn = self.connect().await?;
        let changed = retry_execute(|| async {
            conn.execute(
                "UPDATE deploy_tokens
                 SET uses = uses + 1, last_used_at_unix = ?2
                 WHERE id = ?1
                   AND (expires_at_unix IS NULL OR expires_at_unix > ?2)
                   AND (max_uses IS NULL OR uses < max_uses)",
                (id, u64_to_i64(now)?),
            )
            .await
        })
        .await?;
        Ok(changed == 1)
    }

    pub async fn delete_token(&self, id: &str, now: u64) -> Result<bool> {
        self.delete_expired_tokens(now).await?;
        let conn = self.connect().await?;
        let changed = retry_execute(|| async {
            conn.execute("DELETE FROM deploy_tokens WHERE id = ?1", (id,))
                .await
        })
        .await?;
        Ok(changed > 0)
    }

    async fn delete_expired_tokens(&self, now: u64) -> Result<()> {
        let conn = self.connect().await?;
        retry_execute(|| async {
            conn.execute(
                "DELETE FROM deploy_tokens WHERE expires_at_unix IS NOT NULL AND expires_at_unix <= ?1",
                (u64_to_i64(now)?,),
            )
            .await
        })
        .await?;
        Ok(())
    }

    pub async fn checkpoint(&self) -> Result<()> {
        let database = self.db.acquire().await?;
        checkpoint_database(&database).await.map_err(control_error)
    }

    pub async fn health_check(&self) -> Result<()> {
        let conn = self.connect().await?;
        let mut rows = conn
            .query(
                "SELECT COALESCE(MAX(version), 0) FROM control_migrations",
                (),
            )
            .await
            .map_err(control_error)?;
        let version = rows
            .next()
            .await
            .map_err(control_error)?
            .ok_or_else(|| PlatformError::internal("control migration state is unavailable"))?
            .get::<i64>(0)
            .map_err(control_error)?;
        if version != CONTROL_SCHEMA_VERSION {
            return Err(PlatformError::internal(format!(
                "control schema version mismatch: expected {CONTROL_SCHEMA_VERSION}, found {version}"
            )));
        }
        Ok(())
    }

    async fn with_write_transaction<T>(
        &self,
        operation: impl for<'a> Fn(
            &'a Connection,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = turso::Result<T>> + Send + 'a>,
        >,
    ) -> Result<T> {
        let conn = self.connect().await?;
        retry_busy(
            || async {
                let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate).await?;
                match operation(&tx).await {
                    Ok(value) => {
                        tx.commit().await?;
                        Ok(value)
                    }
                    Err(error) => {
                        let _ = tx.rollback().await;
                        Err(error)
                    }
                }
            },
            is_retryable_turso_error,
        )
        .await
        .map_err(control_error_after_retry)
    }
}

async fn insert_deployment_tx(
    conn: &Connection,
    deployment: &ControlDeployment,
) -> turso::Result<()> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(MAX(created_at_ms), -1)
             FROM deployments WHERE worker_name = ?1",
            (deployment.worker.as_str(),),
        )
        .await?;
    let persisted_max = rows
        .next()
        .await?
        .ok_or_else(|| turso::Error::Error("deployment timestamp query returned no row".into()))?
        .get::<i64>(0)?;
    let created_at_ms = deployment
        .created_at_ms
        .max(persisted_max.saturating_add(1));
    conn.execute(
        "INSERT INTO deployments(
           deployment_id, worker_name, source, config_json, assets_json,
           server_modules_json, asset_headers, created_at_ms, expires_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(deployment_id) DO NOTHING",
        (
            deployment.deployment_id.as_str(),
            deployment.worker.as_str(),
            deployment.source.as_str(),
            json_string(&deployment.config)?,
            json_string(&deployment.assets)?,
            json_string(&deployment.server_modules)?,
            deployment.asset_headers.as_deref(),
            created_at_ms,
            deployment.expires_at_ms,
        ),
    )
    .await?;
    Ok(())
}

async fn prune_deployments_tx(conn: &Connection, worker: &str) -> turso::Result<()> {
    conn.execute(
        "DELETE FROM deployments
         WHERE worker_name = ?1
           AND deployment_id NOT IN (
             SELECT deployment_id FROM deployments
             WHERE worker_name = ?1
             ORDER BY created_at_ms DESC, deployment_id DESC
             LIMIT ?2
           )",
        (worker, MAX_DEPLOYMENTS_PER_WORKER),
    )
    .await?;
    Ok(())
}

async fn insert_token_tx(conn: &Connection, token: &ControlDeployToken) -> turso::Result<u64> {
    conn.execute(
        "INSERT INTO deploy_tokens(
           id, name, token_hash, created_at_unix, expires_at_unix,
           max_uses, uses, last_used_at_unix, capabilities_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO NOTHING",
        (
            token.id.as_str(),
            token.name.as_deref(),
            token.token_hash.as_str(),
            u64_to_i64(token.created_at_unix)?,
            option_u64_to_i64(token.expires_at_unix)?,
            option_u64_to_i64(token.max_uses)?,
            u64_to_i64(token.uses)?,
            option_u64_to_i64(token.last_used_at_unix)?,
            json_string(&token.capabilities)?,
        ),
    )
    .await
}

fn deployment_from_row(row: &Row) -> Result<ControlDeployment> {
    let config_json = row.get::<String>(3).map_err(control_error)?;
    let assets_json = row.get::<String>(4).map_err(control_error)?;
    let modules_json = row.get::<String>(5).map_err(control_error)?;
    Ok(ControlDeployment {
        deployment_id: row.get::<String>(0).map_err(control_error)?,
        worker: row.get::<String>(1).map_err(control_error)?,
        source: row.get::<String>(2).map_err(control_error)?,
        config: serde_json::from_str(&config_json).map_err(json_control_error)?,
        assets: serde_json::from_str(&assets_json).map_err(json_control_error)?,
        server_modules: serde_json::from_str(&modules_json).map_err(json_control_error)?,
        asset_headers: row.get::<Option<String>>(6).map_err(control_error)?,
        created_at_ms: row.get::<i64>(7).map_err(control_error)?,
        expires_at_ms: row.get::<Option<i64>>(8).map_err(control_error)?,
        active: row.get::<i64>(9).map_err(control_error)? != 0,
    })
}

fn token_from_row(row: &Row) -> Result<ControlDeployToken> {
    let capabilities_json = row.get::<String>(8).map_err(control_error)?;
    Ok(ControlDeployToken {
        id: row.get::<String>(0).map_err(control_error)?,
        name: row.get::<Option<String>>(1).map_err(control_error)?,
        token_hash: row.get::<String>(2).map_err(control_error)?,
        created_at_unix: i64_to_u64(row.get::<i64>(3).map_err(control_error)?)?,
        expires_at_unix: option_i64_to_u64(row.get::<Option<i64>>(4).map_err(control_error)?)?,
        max_uses: option_i64_to_u64(row.get::<Option<i64>>(5).map_err(control_error)?)?,
        uses: i64_to_u64(row.get::<i64>(6).map_err(control_error)?)?,
        last_used_at_unix: option_i64_to_u64(row.get::<Option<i64>>(7).map_err(control_error)?)?,
        capabilities: serde_json::from_str(&capabilities_json).map_err(json_control_error)?,
    })
}

async fn retry_execute<Fut>(operation: impl FnMut() -> Fut) -> Result<u64>
where
    Fut: std::future::Future<Output = turso::Result<u64>>,
{
    retry_busy(operation, is_retryable_turso_error)
        .await
        .map_err(control_error_after_retry)
}

fn json_string(value: &impl Serialize) -> turso::Result<String> {
    serde_json::to_string(value).map_err(to_turso_error)
}

fn u64_to_i64(value: u64) -> turso::Result<i64> {
    i64::try_from(value).map_err(to_turso_error)
}

fn option_u64_to_i64(value: Option<u64>) -> turso::Result<Option<i64>> {
    value.map(u64_to_i64).transpose()
}

fn i64_to_u64(value: i64) -> Result<u64> {
    u64::try_from(value).map_err(|_| PlatformError::internal("negative control database counter"))
}

fn option_i64_to_u64(value: Option<i64>) -> Result<Option<u64>> {
    value.map(i64_to_u64).transpose()
}

fn to_turso_error(error: impl std::fmt::Display) -> turso::Error {
    turso::Error::Error(error.to_string())
}

fn control_error(error: impl std::fmt::Display) -> PlatformError {
    PlatformError::runtime(format!("control database error: {error}"))
}

fn control_error_after_retry(error: turso::Error) -> PlatformError {
    if is_retryable_turso_error(&error) {
        PlatformError::storage_unavailable(format!("control database error: {error}"))
    } else {
        control_error(error)
    }
}

fn json_control_error(error: impl std::fmt::Display) -> PlatformError {
    PlatformError::internal(format!("invalid control database payload: {error}"))
}

fn epoch_ms_i64() -> Result<i64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| PlatformError::internal(format!("system clock error: {error}")))?;
    i64::try_from(duration.as_millis())
        .map_err(|_| PlatformError::internal("system clock overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn temp_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!("dd-control-{label}-{}", Uuid::new_v4()))
    }

    fn deployment(worker: &str, index: usize) -> ControlDeployment {
        ControlDeployment {
            worker: worker.to_string(),
            deployment_id: format!("deployment-{index}"),
            source: format!("export default {{ value: {index} }}"),
            config: DeployConfig::default(),
            assets: Vec::new(),
            server_modules: Vec::new(),
            asset_headers: None,
            created_at_ms: index as i64,
            expires_at_ms: None,
            active: true,
        }
    }

    #[tokio::test]
    async fn expiring_an_old_deployment_preserves_its_replacement() -> Result<()> {
        let root = temp_dir("expiry-replacement");
        let store = ControlStore::open(&root).await?;
        store.insert_deployment(&deployment("worker", 1)).await?;
        store.insert_deployment(&deployment("worker", 2)).await?;
        assert!(
            !store
                .deactivate_deployment("worker", "deployment-1")
                .await?
        );
        let active = store.active_deployments().await?;
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].deployment_id, "deployment-2");
        assert!(
            store
                .deactivate_deployment("worker", "deployment-2")
                .await?
        );
        assert!(store.active_deployments().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn deployment_summaries_do_not_decode_bundle_columns() -> Result<()> {
        let root = temp_dir("summary-projection");
        let store = ControlStore::open(&root).await?;
        let mut historical = deployment("a-worker", 1);
        historical.expires_at_ms = Some(42);
        store.insert_deployment(&historical).await?;
        store.insert_deployment(&deployment("a-worker", 2)).await?;
        let mut other = deployment("b-worker", 3);
        other.expires_at_ms = Some(99);
        store.insert_deployment(&other).await?;

        let conn = store.connect().await?;
        conn.execute(
            "UPDATE deployments SET config_json = 'invalid', assets_json = 'invalid',
             server_modules_json = 'invalid'",
            (),
        )
        .await
        .map_err(control_error)?;
        assert!(store.get_deployment("deployment-1").await.is_err());

        let summaries = store.list_deployments(None).await?;
        assert_eq!(summaries.len(), 3);
        assert_eq!(summaries[0].deployment_id, "deployment-2");
        assert_eq!(summaries[0].worker, "a-worker");
        assert!(summaries[0].active);
        assert!(!summaries[0].temporary);
        assert_eq!(summaries[1].deployment_id, "deployment-1");
        assert!(!summaries[1].active);
        assert!(summaries[1].temporary);
        assert_eq!(summaries[1].expires_at_ms, Some(42));
        assert_eq!(summaries[2].worker, "b-worker");
        assert!(summaries[2].active);
        assert_eq!(summaries[2].expires_at_ms, Some(99));
        assert_eq!(store.list_deployments(Some("a-worker")).await?.len(), 2);
        assert!(store.list_deployments(Some("missing")).await?.is_empty());
        drop(conn);
        drop(store);
        tokio::fs::remove_dir_all(root).await.unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn deployment_history_retains_five_and_rolls_back_pointer() -> Result<()> {
        let root = temp_dir("history");
        let store = ControlStore::open(&root).await?;
        for index in 0..7 {
            store
                .insert_deployment(&deployment("worker", index))
                .await?;
        }
        let list = store.list_deployments(Some("worker")).await?;
        assert_eq!(list.len(), 5);
        assert_eq!(list[0].deployment_id, "deployment-6");
        assert!(list[0].active);
        store.activate_deployment("worker", "deployment-3").await?;
        let list = store.list_deployments(Some("worker")).await?;
        assert!(
            list.iter()
                .find(|item| item.deployment_id == "deployment-3")
                .is_some_and(|item| item.active)
        );
        let _ = tokio::fs::remove_dir_all(root).await;
        Ok(())
    }

    #[tokio::test]
    async fn same_millisecond_deployments_keep_the_new_active_record() -> Result<()> {
        let root = temp_dir("same-millisecond");
        let store = ControlStore::open(&root).await?;
        for index in 0..7 {
            let mut deployment = deployment("worker", index);
            deployment.created_at_ms = 1;
            store.insert_deployment(&deployment).await?;
        }
        let list = store.list_deployments(Some("worker")).await?;
        assert_eq!(list.len(), 5);
        assert_eq!(list[0].deployment_id, "deployment-6");
        assert!(list[0].active);
        assert!(
            list.windows(2)
                .all(|pair| { pair[0].created_at_ms > pair[1].created_at_ms })
        );
        let _ = tokio::fs::remove_dir_all(root).await;
        Ok(())
    }

    #[tokio::test]
    async fn rejects_future_control_schema() -> Result<()> {
        let root = temp_dir("future-schema");
        let store = ControlStore::open(&root).await?;
        let conn = store.connect().await?;
        conn.execute("DELETE FROM control_migrations", ())
            .await
            .map_err(control_error)?;
        conn.execute(
            "INSERT INTO control_migrations(version, applied_at_ms) VALUES (99, 1)",
            (),
        )
        .await
        .map_err(control_error)?;
        drop(conn);
        drop(store);
        let error = match ControlStore::open(&root).await {
            Ok(_) => panic!("future control schema should fail startup"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("future control database schema"));
        let _ = tokio::fs::remove_dir_all(&root).await;

        Ok(())
    }

    #[tokio::test]
    async fn rejects_v1_migration_with_malformed_control_table() -> Result<()> {
        let root = temp_dir("malformed-v1-schema");
        let store = ControlStore::open(&root).await?;
        let conn = store.connect().await?;
        conn.execute("DELETE FROM control_migrations", ())
            .await
            .map_err(control_error)?;
        conn.execute(
            "INSERT INTO control_migrations(version, applied_at_ms) VALUES (1, 1)",
            (),
        )
        .await
        .map_err(control_error)?;
        conn.execute("DROP TABLE deploy_tokens", ())
            .await
            .map_err(control_error)?;
        conn.execute(
            "CREATE TABLE deploy_tokens (id TEXT PRIMARY KEY, unexpected TEXT NOT NULL)",
            (),
        )
        .await
        .map_err(control_error)?;
        drop(conn);
        drop(store);

        let error = match ControlStore::open(&root).await {
            Ok(_) => panic!("malformed v1 control schema should fail startup"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("unrecognized control database schema: table deploy_tokens")
        );

        let _ = tokio::fs::remove_dir_all(root).await;
        Ok(())
    }

    #[tokio::test]
    async fn control_connections_use_full_durability() -> Result<()> {
        let root = temp_dir("durability");
        let store = ControlStore::open(&root).await?;
        let conn = store.connect().await?;
        let mut rows = conn
            .query("PRAGMA synchronous", ())
            .await
            .map_err(control_error)?;
        let value = rows
            .next()
            .await
            .map_err(control_error)?
            .expect("synchronous row")
            .get::<i64>(0)
            .map_err(control_error)?;
        assert_eq!(value, 2);
        let _ = tokio::fs::remove_dir_all(root).await;
        Ok(())
    }

    #[tokio::test]
    async fn control_store_releases_database_when_idle_and_shares_concurrent_handle() -> Result<()>
    {
        let root = temp_dir("idle-release");
        let store = ControlStore::open(&root).await?;
        assert!(!store.is_database_open());

        let first = store.connect().await?;
        let second = store.connect().await?;
        assert!(store.is_database_open());
        assert!(Arc::ptr_eq(&first._database, &second._database));
        drop(first);
        assert!(store.is_database_open());
        drop(second);
        assert!(!store.is_database_open());

        store.insert_deployment(&deployment("w1", 10)).await?;
        assert!(!store.is_database_open());
        assert_eq!(store.list_deployments(Some("w1")).await?.len(), 1);
        assert!(!store.is_database_open());
        store.checkpoint().await?;
        store.health_check().await?;
        assert!(!store.is_database_open());

        let _ = tokio::fs::remove_dir_all(root).await;
        Ok(())
    }
}
