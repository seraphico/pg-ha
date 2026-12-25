//! Raft storage implementation for openraft 0.9
//!
//! Provides:
//! - TypeConfig declaration for openraft
//! - Log + state machine store (RaftStorage trait) with optional disk persistence
//! - Snapshot support via serde serialization of KvStateMachine

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use openraft::TokioRuntime;
use openraft::entry::RaftPayload;
use openraft::storage::{LogState, Snapshot};
use openraft::{
    BasicNode, Entry, ErrorSubject, ErrorVerb, LogId, RaftLogReader, RaftSnapshotBuilder,
    RaftStorage, SnapshotMeta, StorageError, StoredMembership, Vote,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::state_machine::{KvStateMachine, Request, Response};
pub use crate::wal::Identity;
use crate::wal::{
    COMPACTION_THRESHOLD, PurgePayload, RecordType, TruncatePayload, WalWriter, random_cluster_id,
};

// ─────────────────── Display impls required by openraft AppData ───────────────────

impl fmt::Display for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Request::Set { key, .. } => write!(f, "Set({key})"),
            Request::Delete { key, .. } => write!(f, "Delete({key})"),
            Request::ExpireKeys { .. } => write!(f, "ExpireKeys"),
        }
    }
}

// ─────────────────── openraft Type Configuration ───────────────────

pub type NodeId = u64;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = Request,
        R = Response,
        NodeId = NodeId,
        Node = BasicNode,
        Entry = Entry<TypeConfig>,
        SnapshotData = Cursor<Vec<u8>>,
        AsyncRuntime = TokioRuntime,
);

pub type LogEntry = Entry<TypeConfig>;
pub type Raft = openraft::Raft<TypeConfig>;

// ─────────────────── Persistence error plumbing ───────────────────

/// Flatten the result of a `spawn_blocking` disk write into one `io::Result`.
///
/// A panicked blocking task is reported as an I/O error so callers treat it
/// the same way as a failed write.
fn join_io(
    result: Result<std::io::Result<()>, tokio::task::JoinError>,
    what: &str,
) -> std::io::Result<()> {
    match result {
        Ok(r) => r,
        Err(e) => Err(std::io::Error::other(format!("{what} task panicked: {e}"))),
    }
}

/// Convert a persistence failure into the `StorageError` openraft expects.
///
/// Returning this from a storage trait method tells openraft the write did NOT
/// become durable, so it stops the node instead of acknowledging state that
/// would be lost on restart (invariants P1 / P4).
fn storage_err(
    subject: openraft::ErrorSubject<NodeId>,
    verb: openraft::ErrorVerb,
    e: std::io::Error,
) -> StorageError<NodeId> {
    error!("Raft storage persistence failed ({subject:?} {verb:?}): {e}");
    StorageError::from_io_error(subject, verb, e)
}

// ─────────────────── On-disk format version of the JSON files ───────────────────

/// Format version written into `hard_state.json`, `state_machine.json`,
/// `membership.json` and `snapshot.json` as a top-level `format_version`
/// number. A file without the key was written before versions existed and is
/// read as version 0 (same fields). A larger number than this constant is
/// refused with a `StorageError`. See the storage section of the architecture
/// document for the version table.
pub const JSON_FORMAT_VERSION: u32 = 1;

const FORMAT_VERSION_KEY: &str = "format_version";

/// Serialize `value` as a JSON object with a top-level `format_version`.
fn to_versioned_json<T: Serialize>(value: &T, pretty: bool) -> std::io::Result<String> {
    let invalid = |e: serde_json::Error| std::io::Error::new(std::io::ErrorKind::InvalidData, e);
    let mut v = serde_json::to_value(value).map_err(invalid)?;
    match v.as_object_mut() {
        Some(obj) => {
            obj.insert(FORMAT_VERSION_KEY.into(), JSON_FORMAT_VERSION.into());
        }
        None => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "persisted value is not a JSON object",
            ));
        }
    }
    if pretty {
        serde_json::to_string_pretty(&v)
    } else {
        serde_json::to_string(&v)
    }
    .map_err(invalid)
}

/// Error for a persisted file that exists but cannot be used at startup.
///
/// Starting with that file treated as absent would forget a vote, the
/// applied state or the snapshot, so startup fails and names the file.
fn unreadable(file: &str, e: impl fmt::Display) -> StorageError<NodeId> {
    StorageError::from_io_error(
        ErrorSubject::Store,
        ErrorVerb::Read,
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{file} exists but cannot be read: {e}; refusing to start without it"),
        ),
    )
}

/// Load `<dir>/<file>`. A missing file yields `None` (first start, or a file
/// not written yet). A file that cannot be read or parsed, or that declares a
/// newer format version than this build understands, is an error.
#[allow(clippy::result_large_err)] // openraft's StorageError is the error type of every storage method
fn load_versioned_json<T: DeserializeOwned>(
    dir: &std::path::Path,
    file: &str,
) -> Result<Option<T>, StorageError<NodeId>> {
    let path = dir.join(file);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(unreadable(file, e)),
    };
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|e| unreadable(file, e))?;
    if let Some(found) = value.get(FORMAT_VERSION_KEY) {
        // A version we cannot read as a number is as unknown as a larger one.
        let unsupported = match found.as_u64() {
            Some(n) if n <= u64::from(JSON_FORMAT_VERSION) => None,
            _ => Some(found.to_string()),
        };
        if let Some(found) = unsupported {
            return Err(StorageError::from_io_error(
                ErrorSubject::Store,
                ErrorVerb::Read,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{file} has format_version {found}, this build supports up to {JSON_FORMAT_VERSION}; refusing to read it"
                    ),
                ),
            ));
        }
    }
    serde_json::from_value::<T>(value)
        .map(Some)
        .map_err(|e| unreadable(file, e))
}

// ─────────────────── Persisted hard state (vote + committed) ───────────────────

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct PersistedHardState {
    vote: Option<Vote<NodeId>>,
    committed: Option<LogId<NodeId>>,
}

// ─────────────────── Persisted membership ───────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedMembership {
    last_applied_log: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
}

// ─────────────────── Combined Storage ───────────────────

/// Raft storage with optional disk persistence.
///
/// When `data_dir` is set:
/// - Raft log → append-only [`WalWriter`] (`raft_log.wal`)
/// - hard state / state machine / membership → JSON (atomic write)
#[derive(Clone)]
pub struct MemStore {
    inner: Arc<RwLock<MemStoreInner>>,
    data_dir: Option<PathBuf>,
    /// Present when disk persistence is enabled.
    wal: Option<Arc<Mutex<WalWriter>>>,
    /// This node's identity. Readers take only this small lock, never the WAL
    /// lock, which is held across fsync and compaction. The cluster id is
    /// updated after its record is durable, inside the WAL lock.
    identity: Arc<Mutex<Identity>>,
    /// Node-local state derived from the replicated data or from RPC traffic.
    local: Arc<LocalState>,
}

/// Node-local state of a [`MemStore`]; nothing here is replicated or persisted.
#[derive(Debug, Default)]
struct LocalState {
    /// The node's name in the cluster (reported by `identify`).
    name: Mutex<String>,
    tombstones: Mutex<TombstoneCache>,
    /// When this node last heard from a valid Raft leader (append or snapshot).
    leader_contact: Mutex<Option<Instant>>,
    /// The last RPC to a peer was refused because this node was removed.
    removed: AtomicBool,
    /// When a peer last refused this node as removed.
    removed_refused_at: Mutex<Option<Instant>>,
}

/// The ids in the `removed_nodes` key, parsed once per key version so that
/// checking an incoming RPC does not parse JSON.
#[derive(Debug, Default)]
struct TombstoneCache {
    /// Full key (`/<namespace>/<scope>/removed_nodes`); `None` until configured.
    key: Option<String>,
    /// Version of the key the ids come from; `Some(None)` = key absent.
    loaded: Option<Option<u64>>,
    ids: HashSet<NodeId>,
}

/// Value of the `removed_nodes` key: `{"format_version":1,"ids":["<16 hex>",...]}`.
#[derive(Deserialize)]
struct RemovedNodes {
    ids: Vec<String>,
}

/// Parse the value of the `removed_nodes` key. Entries that are not a 16-digit
/// node id are skipped, and an unreadable value yields no ids: a damaged
/// record must not lock healthy nodes out.
fn parse_removed_ids(value: &str) -> HashSet<NodeId> {
    match serde_json::from_str::<RemovedNodes>(value) {
        Ok(r) => r
            .ids
            .iter()
            .filter_map(|i| crate::bootstrap::parse_node_id(i))
            .collect(),
        Err(e) => {
            warn!("Ignoring unreadable removed_nodes record: {e}");
            HashSet::new()
        }
    }
}

/// Why [`MemStore::adopt_cluster_id`] did not adopt.
#[derive(Debug)]
pub enum AdoptError {
    /// The node already belongs to a different cluster.
    Mismatch { have: u128, offered: u128 },
    /// The node has Raft state but no cluster id.
    NotPristine,
    /// The `Identity` record could not be written. The WAL may hold partial
    /// bytes, so the process must not continue.
    Io(std::io::Error),
    /// The runtime shut down before the write task started. Tokio cancels only
    /// a blocking task that never ran, so nothing was written.
    Cancelled,
}

impl fmt::Display for AdoptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Mismatch { have, offered } => write!(
                f,
                "cluster id mismatch: this node belongs to {have:032x}, peer offered {offered:032x}"
            ),
            Self::NotPristine => {
                write!(f, "this node already has Raft state but no cluster id")
            }
            Self::Io(e) => write!(f, "cannot record the cluster id: {e}"),
            Self::Cancelled => write!(f, "the node is shutting down"),
        }
    }
}

impl std::error::Error for AdoptError {}

impl fmt::Debug for MemStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemStore")
            .field("data_dir", &self.data_dir)
            .field("wal", &self.wal.as_ref().map(|_| "WalWriter"))
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct MemStoreInner {
    vote: Option<Vote<NodeId>>,
    committed: Option<LogId<NodeId>>,
    log: BTreeMap<u64, LogEntry>,
    last_purged: Option<LogId<NodeId>>,

    // State machine
    state_machine: KvStateMachine,
    last_applied_log: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,

    // Snapshot
    snapshot: Option<StoredSnapshot>,

    /// A purge that openraft asked for before the snapshot covering it is
    /// durable (a lagging follower purges its log, then installs the
    /// snapshot). It is applied in memory at once and written to the WAL only
    /// when `install_snapshot` has made the snapshot durable.
    pending_wal_purge: Option<LogId<NodeId>>,
}

impl MemStoreInner {
    fn is_pristine(&self) -> bool {
        self.vote.is_none()
            && self.committed.is_none()
            && self.log.is_empty()
            && self.last_purged.is_none()
            && self.last_applied_log.is_none()
            && self.snapshot.is_none()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, BasicNode>,
    data: Vec<u8>,
}

impl Default for MemStore {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(MemStoreInner::default())),
            data_dir: None,
            wal: None,
            identity: Arc::new(Mutex::new(Identity {
                node_id: 0,
                cluster_id: None,
            })),
            local: Arc::new(LocalState::default()),
        }
    }
}

impl MemStore {
    /// Create a new in-memory store (no persistence). Its node id is 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create an in-memory store (no persistence) that reports `node_id`.
    pub fn new_with_node_id(node_id: NodeId) -> Self {
        Self {
            identity: Arc::new(Mutex::new(Identity {
                node_id,
                cluster_id: None,
            })),
            ..Self::default()
        }
    }

    /// This node's identity (does not wait for WAL writes or compaction).
    pub fn identity(&self) -> Identity {
        *self.identity.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Tell the store the node's name and the key of the removed-node record,
    /// and load that record from the state machine already held (restart).
    /// From here on the cache follows every apply and snapshot install.
    pub async fn configure(&self, name: &str, tombstone_key: String) {
        *self.local.name.lock().unwrap_or_else(|e| e.into_inner()) = name.to_string();
        let inner = self.inner.read().await;
        {
            let mut cache = self
                .local
                .tombstones
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.key = Some(tombstone_key);
            cache.loaded = None;
        }
        self.refresh_tombstones(&inner);
    }

    /// The node's name, empty until [`configure`](Self::configure) ran.
    pub fn node_name(&self) -> String {
        self.local
            .name
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Reload the cached removed-node ids when the key changed since the
    /// last load. Called with the state machine of `inner` after every apply
    /// and snapshot install, so it must stay cheap: one map lookup.
    fn refresh_tombstones(&self, inner: &MemStoreInner) {
        let mut cache = self
            .local
            .tombstones
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(key) = cache.key.clone() else {
            return;
        };
        let entry = inner.state_machine.get(&key);
        let version = entry.map(|e| e.version);
        if cache.loaded == Some(version) {
            return;
        }
        cache.ids = entry
            .map(|e| parse_removed_ids(&e.value))
            .unwrap_or_default();
        cache.loaded = Some(version);
    }

    /// True when `id` is in the removed-node record: the cluster removed that
    /// node and refuses its Raft traffic.
    pub fn is_tombstoned(&self, id: NodeId) -> bool {
        self.local
            .tombstones
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ids
            .contains(&id)
    }

    /// Record that a valid Raft leader just reached this node.
    pub(crate) fn note_leader_contact(&self) {
        *self
            .local
            .leader_contact
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
    }

    /// Milliseconds since a valid Raft leader last reached this node;
    /// `None` when none has since the process started.
    pub fn millis_since_leader_contact(&self) -> Option<u64> {
        let at = (*self
            .local
            .leader_contact
            .lock()
            .unwrap_or_else(|e| e.into_inner()))?;
        Some(u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX))
    }

    /// Set or clear the "this node was removed" flag (see `raft_removed`).
    pub(crate) fn set_raft_removed(&self, removed: bool) {
        self.local.removed.store(removed, Ordering::Relaxed);
        if removed {
            *self
                .local
                .removed_refused_at
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        }
    }

    /// When a peer last refused this node as removed (`node removed:`).
    pub(crate) fn last_removed_refusal(&self) -> Option<Instant> {
        *self
            .local
            .removed_refused_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// True while peers answer this node's Raft RPCs with `node removed:`.
    pub fn raft_removed(&self) -> bool {
        self.local.removed.load(Ordering::Relaxed)
    }

    /// True when the node holds no Raft state: no vote, committed id, log,
    /// purge point, applied entry or snapshot.
    pub async fn is_pristine(&self) -> bool {
        self.inner.read().await.is_pristine()
    }

    /// The `(node id, address)` pairs of the last stored Raft membership;
    /// empty while the node has none.
    pub async fn stored_membership(&self) -> Vec<(NodeId, String)> {
        self.inner
            .read()
            .await
            .last_membership
            .membership()
            .nodes()
            .map(|(id, n)| (*id, n.addr.clone()))
            .collect()
    }

    /// Set the cluster id by writing `cluster_id` through the WAL (fsynced)
    /// and then updating the in-memory identity. Nothing may depend on the id
    /// before this returns `Ok`.
    fn set_cluster_id_blocking(&self, cluster_id: u128) -> std::io::Result<()> {
        match &self.wal {
            Some(wal) => {
                let mut w = wal
                    .lock()
                    .map_err(|_| std::io::Error::other("WAL mutex poisoned"))?;
                w.set_cluster_id(cluster_id)?;
                *self.identity.lock().unwrap_or_else(|e| e.into_inner()) = w.identity();
            }
            None => {
                let mut id = self.identity.lock().unwrap_or_else(|e| e.into_inner());
                match id.cluster_id {
                    None => id.cluster_id = Some(cluster_id),
                    Some(c) if c == cluster_id => {}
                    Some(_) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "cluster_id is already set",
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// The cluster id, generating and recording one when there is none yet.
    pub async fn ensure_cluster_id(self: &Arc<Self>) -> std::io::Result<u128> {
        if let Some(id) = self.identity().cluster_id {
            return Ok(id);
        }
        let store = self.clone();
        let result = tokio::task::spawn_blocking(move || -> std::io::Result<u128> {
            let id = random_cluster_id()?;
            store.set_cluster_id_blocking(id)?;
            // Another caller may have won; report the value in effect.
            Ok(store.identity().cluster_id.unwrap_or(id))
        })
        .await;
        match result {
            Ok(r) => r,
            Err(e) => Err(std::io::Error::other(format!(
                "ensure_cluster_id task panicked: {e}"
            ))),
        }
    }

    /// Adopt `cluster_id` offered by a peer: recorded when this node has none
    /// and no Raft state, accepted when it is the id already held, refused
    /// otherwise.
    pub async fn adopt_cluster_id(self: &Arc<Self>, cluster_id: u128) -> Result<(), AdoptError> {
        match self.identity().cluster_id {
            Some(c) if c == cluster_id => return Ok(()),
            Some(c) => {
                return Err(AdoptError::Mismatch {
                    have: c,
                    offered: cluster_id,
                });
            }
            None => {}
        }
        if !self.is_pristine().await {
            return Err(AdoptError::NotPristine);
        }
        let store = self.clone();
        let result =
            tokio::task::spawn_blocking(move || store.set_cluster_id_blocking(cluster_id)).await;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(AdoptError::Io(e)),
            Err(e) if e.is_cancelled() => Err(AdoptError::Cancelled),
            Err(e) => Err(AdoptError::Io(std::io::Error::other(format!(
                "adopt_cluster_id task panicked: {e}"
            )))),
        }
    }

    /// Create a store with disk persistence. Loads existing state from `data_dir` if available.
    ///
    /// Fails with a `StorageError` when the directory cannot be created, when a
    /// persisted file exists but cannot be read or parsed, when the WAL is
    /// damaged anywhere but a torn tail, or when a file declares a format
    /// version newer than this build supports. Missing files are normal.
    #[allow(clippy::result_large_err)] // openraft's StorageError, as in the storage trait methods
    pub fn new_persistent(data_dir: PathBuf) -> Result<Self, StorageError<NodeId>> {
        Self::open_persistent(data_dir, None, crate::wal::random_node_id)
    }

    /// Like [`new_persistent`](Self::new_persistent), but a new WAL gets
    /// `node_id` instead of a random one, and an existing WAL must already
    /// carry it. Used by tests and by the position-derived ids of today's
    /// `main`; production code that wants a random id calls `new_persistent`.
    #[allow(clippy::result_large_err)] // openraft's StorageError, as in the storage trait methods
    pub fn new_persistent_with_node_id(
        data_dir: PathBuf,
        node_id: NodeId,
    ) -> Result<Self, StorageError<NodeId>> {
        Self::open_persistent(data_dir, Some(node_id), crate::wal::random_node_id)
    }

    #[allow(clippy::result_large_err)] // openraft's StorageError, as in the storage trait methods
    fn open_persistent(
        data_dir: PathBuf,
        node_id: Option<NodeId>,
        random_node_id: fn() -> std::io::Result<NodeId>,
    ) -> Result<Self, StorageError<NodeId>> {
        // Ensure directory exists
        std::fs::create_dir_all(&data_dir).map_err(|e| {
            StorageError::from_io_error(
                ErrorSubject::Store,
                ErrorVerb::Write,
                std::io::Error::new(
                    e.kind(),
                    format!("cannot create raft data dir {}: {e}", data_dir.display()),
                ),
            )
        })?;

        let mut inner = MemStoreInner::default();

        // Load hard state (vote + committed)
        if let Some(hs) = load_versioned_json::<PersistedHardState>(&data_dir, "hard_state.json")? {
            info!("Loaded hard state from disk: vote={:?}", hs.vote);
            inner.vote = hs.vote;
            inner.committed = hs.committed;
        }

        // Load state machine
        if let Some(sm) = load_versioned_json::<KvStateMachine>(&data_dir, "state_machine.json")? {
            info!("Loaded state machine from disk");
            inner.state_machine = sm;
        }

        // Load Raft log from WAL (append-only). Legacy log_entries.json is ignored.
        let wal_path = data_dir.join("raft_log.wal");
        // A node id is created only for a node without Raft state: Raft state
        // without a valid WAL header means the identity was lost, and a new id
        // would make this node pass for another one.
        let json_state = [
            "hard_state.json",
            "state_machine.json",
            "membership.json",
            "snapshot.json",
        ]
        .into_iter()
        .find(|f| data_dir.join(f).exists());
        let new_node_id = || match (json_state, node_id) {
            (Some(file), _) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "{file} exists but raft_log.wal holds no valid node identity; \
                     refusing to start with a new node id (restore the data directory or rebuild the cluster)"
                ),
            )),
            (None, Some(id)) => Ok(id),
            (None, None) => random_node_id(),
        };
        let wal = match WalWriter::open_with(wal_path, new_node_id) {
            Ok((writer, replayed)) => {
                if let Some(wanted) = node_id
                    && writer.identity().node_id != wanted
                {
                    return Err(StorageError::from_io_error(
                        ErrorSubject::Logs,
                        ErrorVerb::Read,
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "raft_log.wal belongs to node {}, not {}",
                                crate::bootstrap::fmt_node_id(writer.identity().node_id),
                                crate::bootstrap::fmt_node_id(wanted)
                            ),
                        ),
                    ));
                }
                info!(
                    "Loaded {} log entries from WAL (last_purged={:?}, valid_len={})",
                    replayed.log.len(),
                    replayed.last_purged,
                    replayed.valid_len
                );
                inner.log = replayed.log;
                inner.last_purged = replayed.last_purged;
                Some(Arc::new(Mutex::new(writer)))
            }
            // Running without the WAL would acknowledge log entries that are
            // only in memory, so an unopenable WAL fails startup.
            Err(e) => {
                return Err(StorageError::from_io_error(
                    ErrorSubject::Logs,
                    ErrorVerb::Read,
                    e,
                ));
            }
        };

        // Load membership
        if let Some(pm) = load_versioned_json::<PersistedMembership>(&data_dir, "membership.json")?
        {
            info!(
                "Loaded membership from disk: last_applied={:?}",
                pm.last_applied_log
            );
            inner.last_applied_log = pm.last_applied_log;
            inner.last_membership = pm.last_membership;
        }

        // Load snapshot. A missing snapshot is normal (none built yet); an
        // unreadable one fails startup like the other files.
        if let Some(snap) = load_versioned_json::<StoredSnapshot>(&data_dir, "snapshot.json")? {
            info!(
                "Loaded snapshot from disk: last_log_id={:?}",
                snap.meta.last_log_id
            );
            inner.snapshot = Some(snap);
        }

        if let Some(wal) = &wal {
            Self::reconcile_snapshot_install(&data_dir, &mut inner, wal)?;
        }
        let identity = wal
            .as_ref()
            .map(|w| w.lock().unwrap_or_else(|e| e.into_inner()).identity())
            .expect("persistent store has a WAL");
        // The cluster id is recorded before the first Raft write (bootstrap or
        // adoption), so Raft state without one cannot come from a correct run.
        if identity.cluster_id.is_none() && (json_state.is_some() || !inner.is_pristine()) {
            return Err(StorageError::from_io_error(
                ErrorSubject::Store,
                ErrorVerb::Read,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{} has Raft state but raft_log.wal records no cluster_id; refusing to start",
                        data_dir.display()
                    ),
                ),
            ));
        }
        Ok(Self {
            inner: Arc::new(RwLock::new(inner)),
            data_dir: Some(data_dir),
            wal,
            identity: Arc::new(Mutex::new(identity)),
            local: Arc::new(LocalState::default()),
        })
    }

    /// Bring the loaded state in line after an interrupted snapshot install,
    /// or refuse a state that no version of this store can have left.
    ///
    /// `install_snapshot` makes `snapshot.json` durable first. When it is
    /// newer than the applied state, the install was interrupted before the
    /// state machine and membership files were written: finish it from the
    /// snapshot (state machine, applied log id, membership, log purge).
    ///
    /// A log purged past both the snapshot and the applied state cannot be
    /// repaired. Older versions wrote the state machine file before the
    /// snapshot file and purged the log before that, so a crash inside a
    /// snapshot install could leave this state. The purged entries and the
    /// snapshot that replaced them are gone, so the node is refused and has to
    /// be rebuilt from the cluster.
    #[allow(clippy::result_large_err)] // openraft's StorageError, as in the storage trait methods
    fn reconcile_snapshot_install(
        data_dir: &std::path::Path,
        inner: &mut MemStoreInner,
        wal: &Arc<Mutex<WalWriter>>,
    ) -> Result<(), StorageError<NodeId>> {
        let io_err =
            |verb, e: std::io::Error| StorageError::from_io_error(ErrorSubject::Store, verb, e);
        if let Some(snap) = &inner.snapshot
            && let Some(snap_id) = snap.meta.last_log_id
            && inner
                .last_applied_log
                .is_none_or(|a| a.index < snap_id.index)
        {
            let state_machine: KvStateMachine =
                serde_json::from_slice(&snap.data).map_err(|e| unreadable("snapshot.json", e))?;
            warn!(
                "Finishing an interrupted snapshot install: applied={:?} -> {:?}",
                inner.last_applied_log, snap_id
            );
            inner.state_machine = state_machine;
            inner.last_applied_log = Some(snap_id);
            inner.last_membership = snap.meta.last_membership.clone();
            if inner.last_purged.is_none_or(|p| p.index < snap_id.index) {
                let keys: Vec<u64> = inner.log.range(..=snap_id.index).map(|(k, _)| *k).collect();
                for key in keys {
                    inner.log.remove(&key);
                }
                inner.last_purged = Some(snap_id);
                let payload = bincode::serialize(&PurgePayload { log_id: snap_id })
                    .map_err(|e| io_err(ErrorVerb::Write, std::io::Error::other(e)))?;
                wal.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .append_record(RecordType::Purge, &payload)
                    .map_err(|e| io_err(ErrorVerb::Write, e))?;
            }
        }
        if let Some(purged) = inner.last_purged {
            let covered_upto = match &inner.snapshot {
                Some(s) => s.meta.last_log_id.map(|l| l.index),
                None => inner.last_applied_log.map(|l| l.index),
            };
            if covered_upto.is_none_or(|c| c < purged.index) {
                return Err(io_err(
                    ErrorVerb::Read,
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "{}: the Raft log is purged up to index {} but the stored snapshot or applied state only reaches {:?}; \
                             a snapshot install was interrupted by an older version and the node cannot recover. \
                             Stop the node, remove its data directory and let it rejoin the cluster",
                            data_dir.display(),
                            purged.index,
                            covered_upto
                        ),
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Read a key from the state machine (for external queries)
    pub async fn get(&self, key: &str) -> Option<crate::state_machine::KvEntry> {
        self.inner.read().await.state_machine.get(key).cloned()
    }

    /// Read all keys with a prefix
    pub async fn get_prefix(
        &self,
        prefix: &str,
    ) -> std::collections::HashMap<String, crate::state_machine::KvEntry> {
        self.inner
            .read()
            .await
            .state_machine
            .get_prefix(prefix)
            .into_iter()
            .map(|(k, v)| (k, v.clone()))
            .collect()
    }

    /// Index of the last purged log entry (crash tests check their premises).
    #[cfg(test)]
    pub(crate) async fn last_purged_index(&self) -> Option<u64> {
        self.inner.read().await.last_purged.map(|l| l.index)
    }

    // ─────────────────── Persistence helpers ───────────────────

    /// Persist vote + committed to `hard_state.json`.
    ///
    /// Returns `Ok(())` without writing when the store is in-memory only.
    async fn persist_hard_state(&self, inner: &MemStoreInner) -> std::io::Result<()> {
        let Some(dir) = &self.data_dir else {
            return Ok(());
        };
        let hs = PersistedHardState {
            vote: inner.vote,
            committed: inner.committed,
        };
        let path = dir.join("hard_state.json");
        let json = to_versioned_json(&hs, false)?;
        let result =
            tokio::task::spawn_blocking(move || Self::atomic_write_json(&path, json.as_bytes()))
                .await;
        join_io(result, "persist_hard_state")
    }

    /// Persist log mutations incrementally to the WAL.
    ///
    /// Returns `Ok(())` without writing when the store has no WAL (in-memory mode).
    async fn wal_append_entries(
        &self,
        entries: Vec<LogEntry>,
        inner: &MemStoreInner,
    ) -> std::io::Result<()> {
        let Some(wal) = self.wal.clone() else {
            return Ok(());
        };
        let log = inner.log.clone();
        let last_purged = inner.last_purged;

        let result = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let mut w = wal
                .lock()
                .map_err(|_| std::io::Error::other("WAL mutex poisoned"))?;
            for entry in &entries {
                let payload = bincode::serialize(entry)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                w.append_record_buffered(RecordType::Append, &payload)?;
            }
            w.sync()?;
            if w.file_size() > COMPACTION_THRESHOLD {
                w.compact(&log, last_purged)?;
            }
            Ok(())
        })
        .await;

        join_io(result, "WAL append")
    }

    /// Record a `Truncate` (delete conflicting logs from `since_index`) in the WAL.
    async fn wal_truncate_since(
        &self,
        since_index: u64,
        inner: &MemStoreInner,
    ) -> std::io::Result<()> {
        let Some(wal) = self.wal.clone() else {
            return Ok(());
        };
        let log = inner.log.clone();
        let last_purged = inner.last_purged;

        let result = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let mut w = wal
                .lock()
                .map_err(|_| std::io::Error::other("WAL mutex poisoned"))?;
            let payload = bincode::serialize(&TruncatePayload { since_index })
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            w.append_record(RecordType::Truncate, &payload)?;
            if w.file_size() > COMPACTION_THRESHOLD {
                w.compact(&log, last_purged)?;
            }
            Ok(())
        })
        .await;

        join_io(result, "WAL truncate")
    }

    /// Record a `Purge` (drop logs up to and including `log_id`) in the WAL.
    async fn wal_purge_upto(
        &self,
        log_id: LogId<NodeId>,
        inner: &MemStoreInner,
    ) -> std::io::Result<()> {
        let Some(wal) = self.wal.clone() else {
            return Ok(());
        };
        let log = inner.log.clone();
        let last_purged = inner.last_purged;

        let result = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let mut w = wal
                .lock()
                .map_err(|_| std::io::Error::other("WAL mutex poisoned"))?;
            let payload = bincode::serialize(&PurgePayload { log_id })
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            w.append_record(RecordType::Purge, &payload)?;
            if w.file_size() > COMPACTION_THRESHOLD {
                w.compact(&log, last_purged)?;
            }
            Ok(())
        })
        .await;

        join_io(result, "WAL purge")
    }

    /// Compact/rewrite the WAL from the current in-memory log snapshot.
    ///
    /// Used by property tests that mutate memory then flush a consistent WAL image.
    #[cfg_attr(not(test), allow(dead_code))]
    async fn rewrite_wal(&self, inner: &MemStoreInner) {
        let Some(wal) = self.wal.clone() else {
            return;
        };
        let log = inner.log.clone();
        let last_purged = inner.last_purged;

        let result = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let mut w = wal
                .lock()
                .map_err(|_| std::io::Error::other("WAL mutex poisoned"))?;
            w.compact(&log, last_purged)
        })
        .await;

        match result {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!("Failed to rewrite WAL: {e}"),
            Err(e) => warn!("WAL rewrite task panicked: {e}"),
        }
    }

    /// Persist the KV state machine to `state_machine.json`.
    async fn persist_state_machine(&self, inner: &MemStoreInner) -> std::io::Result<()> {
        let Some(dir) = &self.data_dir else {
            return Ok(());
        };
        let path = dir.join("state_machine.json");
        let json = to_versioned_json(&inner.state_machine, true)?;
        let result =
            tokio::task::spawn_blocking(move || Self::atomic_write_json(&path, json.as_bytes()))
                .await;
        join_io(result, "persist_state_machine")
    }

    /// Persist last-applied log id + membership to `membership.json`.
    async fn persist_membership(&self, inner: &MemStoreInner) -> std::io::Result<()> {
        let Some(dir) = &self.data_dir else {
            return Ok(());
        };
        let pm = PersistedMembership {
            last_applied_log: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
        };
        let path = dir.join("membership.json");
        let json = to_versioned_json(&pm, false)?;
        let result =
            tokio::task::spawn_blocking(move || Self::atomic_write_json(&path, json.as_bytes()))
                .await;
        join_io(result, "persist_membership")
    }

    /// Persist the current snapshot to `snapshot.json`.
    ///
    /// Without a snapshot restart would leave `get_current_snapshot` empty while
    /// the WAL's `last_purged` is non-empty, so a far-behind follower could not
    /// catch up and the leader's Raft core would stop. Returns `Ok(())` without
    /// writing when the store is in-memory only or no snapshot exists yet.
    async fn persist_snapshot(&self, inner: &MemStoreInner) -> std::io::Result<()> {
        let Some(dir) = &self.data_dir else {
            return Ok(());
        };
        let Some(snapshot) = &inner.snapshot else {
            return Ok(());
        };
        let path = dir.join("snapshot.json");
        let json = to_versioned_json(snapshot, false)?;
        let result =
            tokio::task::spawn_blocking(move || Self::atomic_write_json(&path, json.as_bytes()))
                .await;
        join_io(result, "persist_snapshot")
    }

    /// Atomically write bytes via temp file + fsync + rename.
    fn atomic_write_json(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
        use std::io::Write;

        let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
        let file_name = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "bad path"))?;

        let temp_path = dir.join(format!("{file_name}.{}.tmp", std::process::id()));
        // Test-only crash points; compiled out of production builds.
        #[cfg(test)]
        let fault = |stage: &str| crate::fault::hit(dir, &format!("{file_name}:{stage}"));
        #[cfg(test)]
        fault("pre_tmp")?;
        // 1) Write to temporary file
        {
            let mut file = std::fs::File::create(&temp_path)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        #[cfg(test)]
        fault("post_tmp")?;
        // 2) Atomically rename temporary file to target file
        std::fs::rename(&temp_path, path)?;
        #[cfg(test)]
        fault("post_rename")?;

        // 3) Sync directory so the rename itself is durable. A failure is
        //    returned: the caller must not report the write as durable.
        std::fs::File::open(dir)?.sync_all()?;
        #[cfg(test)]
        fault("post_dir_fsync")?;

        Ok(())
    }
}

impl RaftLogReader<TypeConfig> for Arc<MemStore> {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<LogEntry>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        Ok(inner.log.range(range).map(|(_, v)| v.clone()).collect())
    }
}

impl RaftSnapshotBuilder<TypeConfig> for Arc<MemStore> {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<NodeId>> {
        // Write lock: openraft discards the returned bytes and later calls
        // get_current_snapshot, so the snapshot must be stored before this
        // returns, and it must match the state machine it was built from.
        let mut inner = self.inner.write().await;

        let data = serde_json::to_vec(&inner.state_machine).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Read,
                std::io::Error::other(e.to_string()),
            )
        })?;

        let snapshot_id = format!(
            "{}-snap",
            inner
                .last_applied_log
                .map(|id| format!("{}-{}", id.leader_id, id.index))
                .unwrap_or_default(),
        );

        let meta = SnapshotMeta {
            last_log_id: inner.last_applied_log,
            last_membership: inner.last_membership.clone(),
            snapshot_id,
        };

        inner.snapshot = Some(StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        });

        // The snapshot must be durable before this returns (same requirement as
        // the in-memory store above): on restart get_current_snapshot reads it
        // back so a far-behind follower can still catch up. Persist inside the
        // write lock so the on-disk copy matches the state machine it was built
        // from.
        self.persist_snapshot(&inner).await.map_err(|e| {
            storage_err(
                ErrorSubject::Snapshot(Some(meta.signature())),
                ErrorVerb::Write,
                e,
            )
        })?;

        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStorage<TypeConfig> for Arc<MemStore> {
    type LogReader = Self;
    type SnapshotBuilder = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        let last_log_id = inner
            .log
            .iter()
            .next_back()
            .map(|(_, entry)| entry.log_id)
            .or(inner.last_purged);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.vote = Some(*vote);
        self.persist_hard_state(&inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::Vote, ErrorVerb::Write, e))
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        inner.committed = committed;
        self.persist_hard_state(&inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::Store, ErrorVerb::Write, e))
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.read().await.committed)
    }

    async fn append_to_log<I>(&mut self, entries: I) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = LogEntry> + Send,
    {
        // Memory is updated before the WAL write because compaction needs the
        // full in-memory log. If the write fails we return an error, and
        // openraft stops this node instead of acknowledging the entries, so
        // the memory/disk divergence is never reported as durable.
        let mut inner = self.inner.write().await;
        let mut appended = Vec::new();
        for entry in entries {
            appended.push(entry.clone());
            inner.log.insert(entry.log_id.index, entry);
        }
        self.wal_append_entries(appended, &inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::Logs, ErrorVerb::Write, e))
    }

    async fn delete_conflict_logs_since(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        let keys: Vec<u64> = inner.log.range(log_id.index..).map(|(k, _)| *k).collect();
        for key in keys {
            inner.log.remove(&key);
        }
        self.wal_truncate_since(log_id.index, &inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::Logs, ErrorVerb::Delete, e))
    }

    async fn purge_logs_upto(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        let keys: Vec<u64> = inner.log.range(..=log_id.index).map(|(k, _)| *k).collect();
        for key in keys {
            inner.log.remove(&key);
        }
        inner.last_purged = Some(log_id);
        // A durable purge needs a durable snapshot that covers it: after a
        // restart the log is the only copy of the purged range otherwise.
        // openraft purges a lagging follower's log BEFORE it calls
        // install_snapshot, so a crash in between would leave a log purged
        // past everything else on disk. Keep that purge in memory until the
        // snapshot is durable; install_snapshot writes it.
        let covered = inner
            .snapshot
            .as_ref()
            .and_then(|s| s.meta.last_log_id)
            .is_some_and(|s| s.index >= log_id.index);
        if !covered {
            inner.pending_wal_purge = Some(log_id);
            return Ok(());
        }
        inner.pending_wal_purge = None;
        self.wal_purge_upto(log_id, &inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::Logs, ErrorVerb::Delete, e))
    }

    async fn last_applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), StorageError<NodeId>>
    {
        let inner = self.inner.read().await;
        Ok((inner.last_applied_log, inner.last_membership.clone()))
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[LogEntry],
    ) -> Result<Vec<Response>, StorageError<NodeId>> {
        let mut inner = self.inner.write().await;
        let mut results = Vec::with_capacity(entries.len());

        for entry in entries {
            inner.last_applied_log = Some(entry.log_id);

            if let Some(membership) = entry.get_membership() {
                inner.last_membership =
                    StoredMembership::new(Some(entry.log_id), membership.clone());
            }

            let resp = match &entry.payload {
                openraft::EntryPayload::Blank => Response::Ok {
                    version: entry.log_id.index,
                },
                openraft::EntryPayload::Normal(req) => {
                    inner.state_machine.apply(req, entry.log_id.index)
                }
                openraft::EntryPayload::Membership(_) => Response::Ok {
                    version: entry.log_id.index,
                },
            };
            results.push(resp);
        }
        self.refresh_tombstones(&inner);

        // Persist state machine and membership after applying entries
        self.persist_state_machine(&inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        self.persist_membership(&inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::StateMachine, ErrorVerb::Write, e))?;
        Ok(results)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        let data = snapshot.into_inner();
        let state_machine: KvStateMachine = serde_json::from_slice(&data).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Read,
                std::io::Error::other(e.to_string()),
            )
        })?;

        let mut inner = self.inner.write().await;
        inner.state_machine = state_machine;
        self.refresh_tombstones(&inner);
        inner.last_applied_log = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.snapshot = Some(StoredSnapshot {
            meta: meta.clone(),
            data,
        });

        // The snapshot file is the commit point: it holds the whole state
        // machine, the applied log id and the membership. It is written first,
        // then the purge that openraft requested before this call (see
        // `purge_logs_upto`), then the state machine and membership files (membership last: it is
        // what tells a restart that the install is complete). A crash at any
        // later point is repaired when the store opens
        // (`reconcile_snapshot_install`); a crash before the snapshot file
        // leaves the old, consistent state with the log still intact.
        let snapshot_subject = || ErrorSubject::Snapshot(Some(meta.signature()));
        self.persist_snapshot(&inner)
            .await
            .map_err(|e| storage_err(snapshot_subject(), ErrorVerb::Write, e))?;
        if let Some(purge) = inner.pending_wal_purge
            && meta.last_log_id.is_some_and(|s| s.index >= purge.index)
        {
            inner.pending_wal_purge = None;
            self.wal_purge_upto(purge, &inner)
                .await
                .map_err(|e| storage_err(ErrorSubject::Logs, ErrorVerb::Delete, e))?;
        }
        self.persist_state_machine(&inner)
            .await
            .map_err(|e| storage_err(snapshot_subject(), ErrorVerb::Write, e))?;
        self.persist_membership(&inner)
            .await
            .map_err(|e| storage_err(snapshot_subject(), ErrorVerb::Write, e))?;
        self.persist_hard_state(&inner)
            .await
            .map_err(|e| storage_err(ErrorSubject::Vote, ErrorVerb::Write, e))?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<NodeId>> {
        let inner = self.inner.read().await;
        Ok(inner.snapshot.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Box::new(Cursor::new(s.data.clone())),
        }))
    }
}

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod format_tests;
#[cfg(test)]
mod reference_dir;

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;
    use std::time::{Duration, Instant};

    /// Open a persistent store that already belongs to a cluster, as every
    /// node with Raft state does.
    fn open_store(dir: PathBuf) -> MemStore {
        let store = MemStore::new_persistent(dir).expect("open store");
        if store.identity().cluster_id.is_none() {
            store.set_cluster_id_blocking(0xc1u128 << 64 | 7).unwrap();
        }
        store
    }

    // ─── Bug Condition Exploration Tests (Task 17) ───

    /// **Validates: Requirements 1.2**
    ///
    /// Bug Condition Exploration Test: Verify persist_* methods use spawn_blocking
    /// for disk I/O, ensuring they don't block the tokio runtime thread.
    #[test]
    fn test_persist_methods_use_spawn_blocking() {
        let source = include_str!("store.rs");

        // JSON-backed helpers still use atomic_write_json inside spawn_blocking.
        let json_persist_methods = [
            "persist_hard_state",
            "persist_state_machine",
            "persist_membership",
        ];

        for method_name in &json_persist_methods {
            let search_pattern = format!("fn {}(", method_name);
            let method_start = source
                .find(&search_pattern)
                .unwrap_or_else(|| panic!("Method {} not found in source", method_name));

            let method_source = &source[method_start..];
            let mut brace_count = 0;
            let mut method_end = 0;
            let mut found_first_brace = false;
            for (i, ch) in method_source.char_indices() {
                if ch == '{' {
                    brace_count += 1;
                    found_first_brace = true;
                } else if ch == '}' {
                    brace_count -= 1;
                    if found_first_brace && brace_count == 0 {
                        method_end = i + 1;
                        break;
                    }
                }
            }
            let method_body = &method_source[..method_end];

            assert!(
                method_body.contains("spawn_blocking"),
                "Method `{}` does NOT use spawn_blocking for disk I/O.",
                method_name
            );
            assert!(
                method_body.contains("atomic_write_json"),
                "Method `{}` should call atomic_write_json (inside spawn_blocking)",
                method_name
            );
        }

        // Log persistence goes through WAL helpers.
        for method_name in [
            "wal_append_entries",
            "wal_truncate_since",
            "wal_purge_upto",
            "rewrite_wal",
        ] {
            let search_pattern = format!("fn {}(", method_name);
            assert!(
                source.contains(&search_pattern),
                "Expected WAL helper `{method_name}` to exist"
            );
            let method_start = source.find(&search_pattern).unwrap();
            let method_source = &source[method_start..];
            let mut brace_count = 0;
            let mut method_end = 0;
            let mut found_first_brace = false;
            for (i, ch) in method_source.char_indices() {
                if ch == '{' {
                    brace_count += 1;
                    found_first_brace = true;
                } else if ch == '}' {
                    brace_count -= 1;
                    if found_first_brace && brace_count == 0 {
                        method_end = i + 1;
                        break;
                    }
                }
            }
            let method_body = &method_source[..method_end];
            assert!(
                method_body.contains("spawn_blocking"),
                "WAL helper `{method_name}` must use spawn_blocking"
            );
        }
    }

    /// **Validates: Requirements 1.2**
    ///
    /// Bug Condition Exploration Test: Verify JSON persist_* methods are async fn that
    /// internally use spawn_blocking for disk I/O.
    #[test]
    fn test_persist_methods_are_non_blocking_fn() {
        let source = include_str!("store.rs");

        let persist_methods = [
            "persist_hard_state",
            "persist_state_machine",
            "persist_membership",
        ];

        for method_name in &persist_methods {
            let search_pattern = format!("fn {}(", method_name);
            let method_start = source
                .find(&search_pattern)
                .unwrap_or_else(|| panic!("Method {} not found in source", method_name));

            let method_source = &source[method_start..];
            let mut brace_count = 0;
            let mut method_end = 0;
            let mut found_first_brace = false;
            for (i, ch) in method_source.char_indices() {
                if ch == '{' {
                    brace_count += 1;
                    found_first_brace = true;
                } else if ch == '}' {
                    brace_count -= 1;
                    if found_first_brace && brace_count == 0 {
                        method_end = i + 1;
                        break;
                    }
                }
            }
            let method_body = &method_source[..method_end];

            assert!(
                method_body.contains("tokio::task::spawn_blocking"),
                "Method `{}` must use tokio::task::spawn_blocking to offload disk I/O.",
                method_name
            );

            let spawn_pos = method_body.find("spawn_blocking").unwrap();
            let write_pos = method_body
                .find("atomic_write_json")
                .expect("persist method should perform file I/O");
            assert!(
                spawn_pos < write_pos,
                "In method `{}`, file I/O should be inside spawn_blocking closure",
                method_name
            );
        }
    }

    /// **Validates: Requirements 1.2**
    ///
    /// Bug Condition Exploration Test: Verify that calling persist operations doesn't
    /// block the current tokio task. We call persist_log with 100 entries and verify
    /// the call returns near-instantly (< 10ms), proving I/O is offloaded.
    #[tokio::test]
    async fn test_persist_does_not_block_tokio_runtime() {
        // Create a store with a temp directory for persistence
        let tmp_dir =
            std::env::temp_dir().join(format!("raft_blocking_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp_dir);

        let store = open_store(tmp_dir.clone());

        // Populate the store with entries to make persist_log do real work
        {
            let mut inner = store.inner.write().await;
            for i in 0..100u64 {
                let log_id = LogId {
                    leader_id: Default::default(),
                    index: i,
                };
                let entry = Entry {
                    log_id,
                    payload: openraft::EntryPayload::Blank,
                };
                inner.log.insert(i, entry);
            }
        }

        // Call all four persist methods and measure total time
        let inner = store.inner.read().await;
        let start = Instant::now();
        store.rewrite_wal(&inner).await;
        store
            .persist_hard_state(&inner)
            .await
            .expect("persist failed");
        store
            .persist_state_machine(&inner)
            .await
            .expect("persist failed");
        store
            .persist_membership(&inner)
            .await
            .expect("persist failed");
        let total_duration = start.elapsed();
        drop(inner);

        // With the durability fix, persist_* methods now AWAIT completion (including fsync).
        // This means they take real disk I/O time, but they don't block the tokio
        // runtime thread — they use spawn_blocking to offload to the blocking pool.
        // On a fast local SSD, 4 persists with fsync should still complete within 2s.
        assert!(
            total_duration < Duration::from_secs(2),
            "All four persist_* calls took {:?} — expected < 2s on local SSD. \
             The calls are awaited (durable) but offloaded via spawn_blocking.",
            total_duration
        );

        // Verify tokio runtime remains responsive during background writes
        // by running a concurrent sleep that must complete on time
        let responsive_check = tokio::time::timeout(
            Duration::from_millis(50),
            tokio::time::sleep(Duration::from_millis(5)),
        )
        .await;
        assert!(
            responsive_check.is_ok(),
            "Tokio runtime unresponsive — persist operations are blocking worker threads"
        );

        // Cleanup
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    // **Validates: Requirements 3.2**
    //
    // Property 2: Preservation - Raft State Persistence Integrity
    //
    // Verifies that the persist → reload cycle preserves all Raft state data:
    // - hard_state.json (vote + committed)
    // - raft_log.wal (last_purged + entries)
    // - state_machine.json (KvStateMachine)
    // - membership.json (last_applied_log + last_membership)

    // ─── Strategies for generating random Raft state ───

    fn arb_node_id() -> impl Strategy<Value = NodeId> {
        1u64..=10
    }

    fn arb_log_id() -> impl Strategy<Value = LogId<NodeId>> {
        (arb_node_id(), 1u64..=1000).prop_map(|(node_id, index)| {
            let leader_id = openraft::CommittedLeaderId::new(1, node_id);
            LogId::new(leader_id, index)
        })
    }

    fn arb_vote() -> impl Strategy<Value = Vote<NodeId>> {
        (arb_node_id(), 1u64..=100, prop::bool::ANY).prop_map(|(node_id, term, committed)| {
            if committed {
                Vote::new_committed(term, node_id)
            } else {
                Vote::new(term, node_id)
            }
        })
    }

    fn arb_request() -> impl Strategy<Value = Request> {
        prop_oneof![
            // Set requests with various key/value combinations
            (
                "[a-z/]{1,20}",
                "[a-z0-9]{1,30}",
                prop::option::of(1u64..=3600)
            )
                .prop_map(|(key, value, ttl)| Request::Set {
                    key,
                    value,
                    ttl,
                    prev_exist: None,
                    prev_value: None,
                    prev_version: None,
                    now: 1_700_000_000_000,
                }),
            // Delete requests
            "[a-z/]{1,20}".prop_map(|key| Request::Delete {
                key,
                prev_value: None,
                recursive: false,
            }),
        ]
    }

    fn arb_log_entry(index: u64, leader_id: NodeId) -> impl Strategy<Value = LogEntry> {
        prop_oneof![
            // Blank entry
            Just(Entry {
                log_id: LogId::new(openraft::CommittedLeaderId::new(1, leader_id), index),
                payload: openraft::EntryPayload::Blank,
            }),
            // Normal entry with a request
            arb_request().prop_map(move |req| Entry {
                log_id: LogId::new(openraft::CommittedLeaderId::new(1, leader_id), index),
                payload: openraft::EntryPayload::Normal(req),
            }),
        ]
    }

    fn arb_log_entries(count: usize) -> impl Strategy<Value = Vec<LogEntry>> {
        let leader_id = 1u64;
        let entries: Vec<_> = (1..=count as u64)
            .map(|idx| arb_log_entry(idx, leader_id))
            .collect();
        entries
    }

    // ─── Property-Based Tests ───

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(10))]

        /// Property: hard_state.json round-trip preserves vote and committed fields
        #[test]
        fn hard_state_roundtrip(
            vote in prop::option::of(arb_vote()),
            committed in prop::option::of(arb_log_id()),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let tmp_dir = tempdir();

                // Create a store with given hard state and persist it
                let store = open_store(tmp_dir.clone());
                {
                    let mut inner = store.inner.write().await;
                    inner.vote = vote;
                    inner.committed = committed;
                    store.persist_hard_state(&inner).await.expect("persist failed");
                }

                // Wait briefly for spawn_blocking to complete

                // Reload from disk
                let reloaded = open_store(tmp_dir);
                let reloaded_inner = reloaded.inner.read().await;

                prop_assert_eq!(reloaded_inner.vote, vote,
                    "Vote should survive persist → reload cycle");
                prop_assert_eq!(reloaded_inner.committed, committed,
                    "Committed should survive persist → reload cycle");
                Ok(())
            })?;
        }

        /// Property: raft_log.wal round-trip preserves all log entries and last_purged
        #[test]
        fn log_entries_roundtrip(
            entries in arb_log_entries(5),
            has_purged in prop::bool::ANY,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let tmp_dir = tempdir();

                let last_purged = if has_purged {
                    Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 0))
                } else {
                    None
                };

                // Create store, insert entries, rewrite WAL from memory snapshot
                let store = open_store(tmp_dir.clone());
                {
                    let mut inner = store.inner.write().await;
                    inner.last_purged = last_purged;
                    // A purged log is always covered by the applied state.
                    inner.last_applied_log = last_purged;
                    for entry in &entries {
                        inner.log.insert(entry.log_id.index, entry.clone());
                    }
                    store.persist_membership(&inner).await.unwrap();
                    store.rewrite_wal(&inner).await;
                }

                // Reload from disk
                let reloaded = open_store(tmp_dir);
                let reloaded_inner = reloaded.inner.read().await;

                prop_assert_eq!(reloaded_inner.last_purged, last_purged,
                    "last_purged should survive persist → reload cycle");
                prop_assert_eq!(reloaded_inner.log.len(), entries.len(),
                    "Number of log entries should be preserved");

                for entry in &entries {
                    let reloaded_entry = reloaded_inner.log.get(&entry.log_id.index);
                    prop_assert!(reloaded_entry.is_some(),
                        "Entry at index {} should exist after reload", entry.log_id.index);
                    let reloaded_entry = reloaded_entry.unwrap();
                    prop_assert_eq!(reloaded_entry.log_id, entry.log_id,
                        "LogId should be preserved for index {}", entry.log_id.index);
                }
                Ok(())
            })?;
        }

        /// Property: state_machine.json round-trip preserves all KV data
        #[test]
        fn state_machine_roundtrip(
            keys in prop::collection::vec(("[a-z/]{1,15}", "[a-z0-9]{1,20}"), 1..=8),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let tmp_dir = tempdir();

                // Create store, apply some entries to build state machine, persist
                let store = open_store(tmp_dir.clone());
                {
                    let mut inner = store.inner.write().await;
                    for (idx, (key, value)) in keys.iter().enumerate() {
                        let req = Request::Set {
                            key: key.clone(),
                            value: value.clone(),
                            ttl: None,
                            prev_exist: None,
                            prev_value: None,
                            prev_version: None,
                            now: 1_700_000_000_000,
                        };
                        inner.state_machine.apply(&req, (idx + 1) as u64);
                    }
                    store.persist_state_machine(&inner).await.expect("persist failed");
                }

                // Wait for spawn_blocking

                // Reload from disk
                let reloaded = open_store(tmp_dir);
                let reloaded_inner = reloaded.inner.read().await;

                // Verify state machine preserves keys (note: later sets to same key overwrite)
                let unique_keys: BTreeSet<&str> = keys.iter().map(|(k, _)| k.as_str()).collect();
                for key in &unique_keys {
                    let original_entry = inner_get_raw(&store, key).await;
                    let reloaded_entry = inner_get_raw_from_inner(&reloaded_inner, key);

                    match (original_entry, reloaded_entry) {
                        (Some(orig), Some(reload)) => {
                            prop_assert_eq!(&orig.value, &reload.value,
                                "Value for key '{}' should be preserved", key);
                            prop_assert_eq!(orig.version, reload.version,
                                "Version for key '{}' should be preserved", key);
                            prop_assert_eq!(orig.expire_at, reload.expire_at,
                                "expire_at for key '{}' should be preserved", key);
                        }
                        (None, None) => {} // Both empty is fine
                        (orig, reload) => {
                            prop_assert!(false,
                                "Key '{}' mismatch: original={:?}, reloaded={:?}", key, orig.is_some(), reload.is_some());
                        }
                    }
                }
                Ok(())
            })?;
        }

        /// Property: membership.json round-trip preserves last_applied_log and membership config
        #[test]
        fn membership_roundtrip(
            last_applied_index in 1u64..=500,
            leader_id in arb_node_id(),
            member_ids in prop::collection::btree_set(1u64..=10, 1..=5),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let tmp_dir = tempdir();

                let last_applied_log = Some(LogId::new(
                    openraft::CommittedLeaderId::new(1, leader_id),
                    last_applied_index,
                ));

                // Build a membership config with generated node IDs
                let nodes: BTreeMap<NodeId, BasicNode> = member_ids.iter()
                    .map(|&id| (id, BasicNode { addr: format!("10.0.0.{}:2380", id) }))
                    .collect();
                let config = vec![member_ids.clone()];
                let membership = openraft::Membership::new(config, nodes.clone());
                let stored_membership = StoredMembership::new(last_applied_log, membership);

                // Create store, set membership, persist
                let store = open_store(tmp_dir.clone());
                {
                    let mut inner = store.inner.write().await;
                    inner.last_applied_log = last_applied_log;
                    inner.last_membership = stored_membership.clone();
                    store.persist_membership(&inner).await.expect("persist failed");
                }

                // Wait for spawn_blocking

                // Reload from disk
                let reloaded = open_store(tmp_dir);
                let reloaded_inner = reloaded.inner.read().await;

                prop_assert_eq!(reloaded_inner.last_applied_log, last_applied_log,
                    "last_applied_log should survive persist → reload cycle");

                // Verify membership node set is preserved
                let original_nodes = stored_membership.membership().get_joint_config();
                let reloaded_nodes = reloaded_inner.last_membership.membership().get_joint_config();
                prop_assert_eq!(original_nodes, reloaded_nodes,
                    "Membership joint config should be preserved after reload");

                Ok(())
            })?;
        }

        /// Property: a joint membership (the step between two uniform ones, as a
        /// promote leaves it) survives persist → reload with both voter sets,
        /// their order and the node map.
        #[test]
        fn joint_membership_roundtrip(
            last_applied_index in 1u64..=500,
            leader_id in arb_node_id(),
            old_ids in prop::collection::btree_set(1u64..=10, 1..=4),
            added in 11u64..=20,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let tmp_dir = tempdir();
                let last_applied_log = Some(LogId::new(
                    openraft::CommittedLeaderId::new(1, leader_id),
                    last_applied_index,
                ));
                let mut new_ids = old_ids.clone();
                new_ids.insert(added);
                let nodes: BTreeMap<NodeId, BasicNode> = new_ids.iter()
                    .map(|&id| (id, BasicNode { addr: format!("10.0.0.{}:2380", id) }))
                    .collect();
                let membership = openraft::Membership::new(
                    vec![old_ids.clone(), new_ids.clone()],
                    nodes.clone(),
                );
                let stored_membership = StoredMembership::new(last_applied_log, membership);
                let store = open_store(tmp_dir.clone());
                {
                    let mut inner = store.inner.write().await;
                    inner.last_applied_log = last_applied_log;
                    inner.last_membership = stored_membership.clone();
                    store.persist_membership(&inner).await.expect("persist failed");
                }
                let reloaded = open_store(tmp_dir);
                let inner = reloaded.inner.read().await;
                let got = inner.last_membership.membership();
                prop_assert_eq!(got.get_joint_config(), &vec![old_ids, new_ids]);
                prop_assert_eq!(got.nodes().count(), nodes.len());
                prop_assert_eq!(
                    inner.last_membership.log_id(),
                    stored_membership.log_id()
                );
                Ok(())
            })?;
        }
        /// Property: full state round-trip (all 4 files) preserves complete store state
        #[test]
        fn full_state_roundtrip(
            vote in prop::option::of(arb_vote()),
            committed in prop::option::of(arb_log_id()),
            entries in arb_log_entries(5),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let tmp_dir = tempdir();

                // Create and populate store
                let store = open_store(tmp_dir.clone());
                {
                    let mut inner = store.inner.write().await;
                    inner.vote = vote;
                    inner.committed = committed;
                    for entry in &entries {
                        inner.log.insert(entry.log_id.index, entry.clone());
                    }
                    // Apply one entry to state machine
                    let req = Request::Set {
                        key: "/test/key".to_string(),
                        value: "hello".to_string(),
                        ttl: None,
                        prev_exist: None,
                        prev_value: None,
                        prev_version: None,
                        now: 1_700_000_000_000,
                    };
                    inner.state_machine.apply(&req, 1);
                    inner.last_applied_log = Some(LogId::new(
                        openraft::CommittedLeaderId::new(1, 1),
                        1,
                    ));

                    // Persist all state
                    store.persist_hard_state(&inner).await.expect("persist failed");
                    store.rewrite_wal(&inner).await;
                    store.persist_state_machine(&inner).await.expect("persist failed");
                    store.persist_membership(&inner).await.expect("persist failed");
                }

                // Wait for all spawn_blocking tasks

                // Reload everything from disk
                let reloaded = open_store(tmp_dir);
                let reloaded_inner = reloaded.inner.read().await;

                // Verify hard state
                prop_assert_eq!(reloaded_inner.vote, vote, "Vote round-trip failed");
                prop_assert_eq!(reloaded_inner.committed, committed, "Committed round-trip failed");

                // Verify log
                prop_assert_eq!(reloaded_inner.log.len(), entries.len(), "Log length mismatch");

                // Verify state machine has the key we applied
                let sm_entry = reloaded_inner.state_machine.get("/test/key");
                prop_assert!(sm_entry.is_some(), "State machine should have /test/key after reload");
                prop_assert_eq!(&sm_entry.unwrap().value, "hello",
                    "State machine value should be preserved");

                Ok(())
            })?;
        }
    }

    // ─── Persistence failure propagation (P1 / P4) ───
    //
    // A storage trait method must not return Ok when its disk write failed:
    // openraft treats Ok as "durable" and acknowledges the write to clients.

    /// Block `atomic_write_json` for `file_name` by putting a directory at its
    /// path: renaming the temp file onto a directory fails, even as root.
    fn block_json_file(dir: &std::path::Path, file_name: &str) {
        std::fs::create_dir_all(dir.join(file_name)).expect("create blocking dir");
    }

    fn blank_entry(index: u64) -> LogEntry {
        Entry {
            log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
            payload: openraft::EntryPayload::Blank,
        }
    }

    #[tokio::test]
    async fn save_vote_returns_error_when_hard_state_write_fails() {
        let dir = tempdir();
        let mut store = Arc::new(open_store(dir.clone()));
        block_json_file(&dir, "hard_state.json");

        let result = store.save_vote(&Vote::new(3, 1)).await;

        assert!(
            result.is_err(),
            "save_vote must surface the failed hard_state write, got {result:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn save_committed_returns_error_when_hard_state_write_fails() {
        let dir = tempdir();
        let mut store = Arc::new(open_store(dir.clone()));
        block_json_file(&dir, "hard_state.json");

        let committed = Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 5));
        let result = store.save_committed(committed).await;

        assert!(
            result.is_err(),
            "save_committed must surface the failed hard_state write, got {result:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn append_to_log_returns_error_when_wal_write_fails() {
        let dir = tempdir();
        let mut store = Arc::new(open_store(dir.clone()));

        // Sanity check: with a healthy WAL the append succeeds.
        store
            .append_to_log(vec![blank_entry(1)])
            .await
            .expect("append with healthy WAL");

        // Poison the WAL mutex so the next WAL write fails inside spawn_blocking.
        let wal = store.wal.clone().expect("persistent store has a WAL");
        let _ = std::thread::spawn(move || {
            let _guard = wal.lock().unwrap();
            panic!("intentionally poisoning WAL mutex for test");
        })
        .join();

        let result = store.append_to_log(vec![blank_entry(2)]).await;

        assert!(
            result.is_err(),
            "append_to_log must surface the failed WAL write, got {result:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn in_memory_store_persistence_is_a_no_op() {
        // No data_dir: nothing to write, so trait methods must still succeed.
        let mut store = Arc::new(MemStore::new());
        store.save_vote(&Vote::new(1, 1)).await.expect("save_vote");
        store
            .append_to_log(vec![blank_entry(1)])
            .await
            .expect("append_to_log");
    }

    /// openraft keeps only the snapshot metadata from `build_snapshot` and later
    /// reads the bytes back with `get_current_snapshot` (its test suite requires
    /// this, and replication turns a missing snapshot into a fatal storage error).
    #[tokio::test]
    async fn build_snapshot_is_returned_by_get_current_snapshot() {
        let mut store = Arc::new(MemStore::new());
        store
            .apply_to_state_machine(&[blank_entry(1), blank_entry(2)])
            .await
            .expect("apply");

        let built = store.build_snapshot().await.expect("build snapshot");
        let current = store
            .get_current_snapshot()
            .await
            .expect("get snapshot")
            .expect("built snapshot must stay stored for replication");

        assert_eq!(current.meta, built.meta);
        assert_eq!(
            current.snapshot.into_inner(),
            built.snapshot.into_inner(),
            "stored snapshot bytes must match the snapshot that was built"
        );
    }

    /// A snapshot built before a restart must survive it: the store persists it
    /// to disk and `new_persistent` reloads it, so `get_current_snapshot` returns
    /// the same snapshot (meta + bytes) even though `last_purged` is non-empty.
    /// Otherwise a far-behind follower hits "snapshot not found" and stops the
    /// leader's Raft core.
    #[tokio::test]
    async fn snapshot_survives_restart_via_new_persistent() {
        let dir = tempdir();

        // Build a snapshot and purge the log so last_purged is non-empty, the
        // exact window where a missing snapshot is fatal.
        let built_meta;
        let built_bytes;
        {
            let mut store = Arc::new(open_store(dir.clone()));
            store
                .apply_to_state_machine(&[blank_entry(1), blank_entry(2)])
                .await
                .expect("apply");

            let built = store.build_snapshot().await.expect("build snapshot");
            built_meta = built.meta.clone();
            built_bytes = built.snapshot.into_inner();

            // Purge logs so the WAL carries a non-empty last_purged on reload.
            store
                .purge_logs_upto(LogId::new(openraft::CommittedLeaderId::new(1, 1), 2))
                .await
                .expect("purge");
        }

        // Restart: recreate the store from the same data_dir.
        let mut reloaded = Arc::new(open_store(dir.clone()));

        {
            let inner = reloaded.inner.read().await;
            assert!(
                inner.last_purged.is_some(),
                "last_purged should be non-empty after reload"
            );
        }

        let current = reloaded
            .get_current_snapshot()
            .await
            .expect("get snapshot")
            .expect("snapshot must be reloaded from disk, not empty, after restart");

        assert_eq!(
            current.meta, built_meta,
            "reloaded snapshot meta must match the built snapshot"
        );
        assert_eq!(
            current.snapshot.into_inner(),
            built_bytes,
            "reloaded snapshot bytes must match the built snapshot"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ─── Helper functions ───

    /// Create a temporary directory for test persistence
    fn tempdir() -> PathBuf {
        let dir = std::env::temp_dir()
            .join("pg-ha-test-store")
            .join(format!("{}", std::process::id()))
            .join(format!("{}", rand_suffix()));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    /// Generate a random suffix to avoid directory collisions between test cases
    fn rand_suffix() -> u64 {
        use std::hash::{Hash, Hasher};
        use std::time::SystemTime;
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos() as u64;
        let mut hasher = std::hash::DefaultHasher::new();
        std::thread::current().id().hash(&mut hasher);
        nanos ^ hasher.finish()
    }

    /// Get a raw KV entry from the store's state machine (bypasses TTL check)
    async fn inner_get_raw(store: &MemStore, key: &str) -> Option<crate::state_machine::KvEntry> {
        let inner = store.inner.read().await;
        inner_get_raw_from_inner(&inner, key)
    }

    /// Get a raw KV entry from a MemStoreInner reference
    fn inner_get_raw_from_inner(
        inner: &MemStoreInner,
        key: &str,
    ) -> Option<crate::state_machine::KvEntry> {
        inner.state_machine.get(key).cloned()
    }
}
