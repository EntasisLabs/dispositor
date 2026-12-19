use crate::{
    IntegrationPlan, ReceiverCandidate, ReceiverCapabilities, WasmCapability,
    contracts::{
        ResolvedTransform, Transform, TransformFailure, TransformFailureKind, TransformInvocation,
        docket::decode_retained,
    },
    execution::{Engine, Work},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use stasis::{
    application::runtime::{sqlite_runtime::SqliteRuntime, typed_job::encode_typed_payload},
    domain::{
        errors::{Result, StasisError},
        runtime::{job::NewJob, recurring::RecurringDefinition},
    },
    ports::outbound::runtime::{job_store::JobStore, recurring_store::RecurringStore},
};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::{Mutex, Semaphore};

#[derive(Clone, Debug)]
pub struct Options {
    /// Shared worker lanes and native blocking-transform permits, in 1..=32.
    pub concurrency: usize,
    /// Intake high-watermark, not a strict cap on already admitted fan-out.
    pub max_pending: usize,
    /// HTTP response, webhook payload and normalized-output byte bound.
    pub max_body_bytes: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            concurrency: 4,
            max_pending: 10000,
            max_body_bytes: 1024 * 1024,
        }
    }
}
/// Trusted host backend for exact, durable transform references. Implementations
/// must verify the referenced bytes on activation and resolve the same reference
/// on invocation, never a mutable name or the latest installed revision.
/// Both operations run on the SDK's bounded blocking executor.
pub trait DurableTransform: Transform {
    fn verify(&self, reference: &ResolvedTransform) -> std::result::Result<(), TransformFailure>;

    /// Opt-in to P01. Backends must verify the exact, reviewed digest-pinned
    /// WASM closure and all its declared capability grants without invoking it.
    fn verify_pinned_wasm(
        &self,
        _reference: &ResolvedTransform,
    ) -> std::result::Result<Vec<WasmCapability>, TransformFailure> {
        Err(TransformFailure {
            kind: TransformFailureKind::CapabilityDenied,
            message: "digest-pinned WASM backend required".into(),
        })
    }
}

pub(crate) fn transform_error(kind: TransformFailureKind) -> &'static str {
    match kind {
        TransformFailureKind::Retryable => "transform retryable failure",
        TransformFailureKind::MissingRevision => "missing exact transform revision",
        TransformFailureKind::CapabilityDenied => "transform capability denied",
        TransformFailureKind::Permanent => "transform permanent failure",
    }
}

#[derive(Clone)]
pub struct Sdk {
    pub(crate) engine: Arc<Engine>,
    pub(crate) intake: Arc<Mutex<()>>,
    lanes: Arc<Semaphore>,
}
// The dedicated daemon has its own repair loop. Existing SDK operations
// still project inline under the same intake lock as the registry operation.
enum ScheduleProjection {
    Inline,
    Deferred,
}

impl ScheduleProjection {
    async fn finish(self, sdk: &Sdk) -> Result<()> {
        match self {
            Self::Inline => sdk.reconcile().await,
            Self::Deferred => Ok(()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReceiverAdmissionError {
    Inactive,
    Invalid,
    Deadline,
    Capacity,
    Uncertain,
}

pub(crate) enum AdmissionFailure {
    Capacity,
    Deadline,
    Ledger(StasisError),
}
impl From<StasisError> for AdmissionFailure {
    fn from(value: StasisError) -> Self {
        Self::Ledger(value)
    }
}
impl From<AdmissionFailure> for StasisError {
    fn from(value: AdmissionFailure) -> Self {
        match value {
            AdmissionFailure::Capacity => error("admission capacity exceeded"),
            AdmissionFailure::Deadline => error("admission deadline elapsed"),
            AdmissionFailure::Ledger(error) => error,
        }
    }
}

pub(crate) fn error(s: impl Into<String>) -> StasisError {
    StasisError::PortFailure(s.into())
}
pub(crate) fn key(parts: &[&str]) -> String {
    format!(
        "dsp-{:x}",
        Sha256::digest(serde_json::to_vec(parts).expect("string tuple"))
    )
}

pub(crate) fn schedule_id(revision: &str) -> String {
    format!("dispositor:{revision}")
}

fn schedule_definition(
    plan: &IntegrationPlan,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Option<RecurringDefinition>> {
    let Some(poll) = &plan.docket().poll else {
        return Ok(None);
    };
    let mut schedule = RecurringDefinition {
        id: schedule_id(&plan.revision().0),
        queue: "default".into(),
        job_type: "dispositor.work".into(),
        payload_template_ref: encode_typed_payload(&Work::root(plan))?,
        cron_expr: poll.schedule.clone(),
        timezone: "UTC".into(),
        jitter_seconds: 0,
        enabled: true,
        max_attempts: 3,
        next_run_at: now,
        last_run_at: None,
        lease_owner: None,
        lease_expires_at: None,
    };
    schedule.next_run_at = schedule.compute_next_run_at(now).map_err(|e| {
        if plan.http_source().is_some() {
            error("scheduler.cron_expression: no future UTC occurrence")
        } else {
            e
        }
    })?;
    Ok(Some(schedule))
}

impl Sdk {
    pub fn open(path: &str, options: Options) -> Result<Self> {
        Self::open_inner(path, options, None)
    }
    /// Reopen the same database and durable backend on restart. All queued work
    /// resolves against its retained plan, not the currently active docket.
    pub fn open_with_transform(
        path: &str,
        options: Options,
        backend: Arc<dyn DurableTransform>,
    ) -> Result<Self> {
        Self::open_inner(path, options, Some(backend))
    }
    fn open_inner(
        path: &str,
        options: Options,
        backend: Option<Arc<dyn DurableTransform>>,
    ) -> Result<Self> {
        if !(1..=32).contains(&options.concurrency)
            || options.max_pending == 0
            || options.max_body_bytes == 0
            || options.max_body_bytes > 16 * 1024 * 1024
        {
            return Err(error("invalid SDK limits"));
        }
        if path == ":memory:" {
            // Stasis allocates a private in-memory ledger per open.
            return Self::with_runtime(SqliteRuntime::open_memory()?, options, backend, None);
        }
        if path.is_empty() || path.starts_with("file:") {
            return Err(error("expected a local SQLite file path"));
        }
        let (db, owner) = Self::lock_file_owner(Path::new(path))?;
        let rt =
            SqliteRuntime::open_path(db.to_str().ok_or_else(|| error("invalid ledger path"))?)?;
        Self::with_runtime(rt, options, backend, Some(owner))
    }

    fn lock_file_owner(path: &Path) -> Result<(std::path::PathBuf, File)> {
        let unavailable = |_| error("operator ledger unavailable");
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).map_err(unavailable)?;
        }
        if path.exists() && !fs::metadata(path).is_ok_and(|m| m.is_file()) {
            return Err(error("expected a regular SQLite file"));
        }
        let db_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(unavailable)?;
        let meta = db_file.metadata().map_err(unavailable)?;
        if !meta.is_file() {
            return Err(error("expected a regular SQLite file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.nlink() != 1 {
                return Err(error("hard-linked SQLite ledgers are unsupported"));
            }
        }
        let db = path.canonicalize().map_err(unavailable)?;
        let mut sidecar = db.as_os_str().to_owned();
        sidecar.push(".dispositor-owner.lock");
        // Do not lock the database inode: on Darwin an exclusive flock on it
        // prevents SQLite from taking its own WAL/transaction locks.
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(sidecar)
            .map_err(unavailable)?;
        if !owner.metadata().is_ok_and(|m| m.is_file()) {
            return Err(error("invalid ledger ownership file"));
        }
        owner
            .try_lock()
            .map_err(|_| error("exclusive ledger ownership unavailable"))?;
        Ok((db, owner))
    }

    #[cfg(test)]
    pub(crate) fn from_runtime(rt: SqliteRuntime, options: Options) -> Result<Self> {
        Self::from_runtime_inner(rt, options, None)
    }
    #[cfg(test)]
    pub(crate) fn from_runtime_inner(
        rt: SqliteRuntime,
        options: Options,
        backend: Option<Arc<dyn DurableTransform>>,
    ) -> Result<Self> {
        Self::with_runtime(rt, options, backend, None)
    }

    pub(crate) fn with_runtime(
        rt: SqliteRuntime,
        options: Options,
        backend: Option<Arc<dyn DurableTransform>>,
        owner: Option<File>,
    ) -> Result<Self> {
        let session = rt.job_store.session();
        session.execute("CREATE TABLE IF NOT EXISTS dispositor_plan(revision TEXT PRIMARY KEY, docket TEXT NOT NULL)",[])?;
        session.execute("CREATE TABLE IF NOT EXISTS dispositor_active(tenant TEXT NOT NULL,integration TEXT NOT NULL,revision TEXT NOT NULL,PRIMARY KEY(tenant,integration))",[])?;
        session.execute(
            "CREATE TABLE IF NOT EXISTS dispositor_desired(id INTEGER PRIMARY KEY CHECK(id=1))",
            [],
        )?;
        session.execute("CREATE TABLE IF NOT EXISTS dispositor_retirement(revision TEXT PRIMARY KEY,pending INTEGER NOT NULL)",[])?;
        session.execute("CREATE TABLE IF NOT EXISTS dispositor_schedule_cutover(revision TEXT PRIMARY KEY, activated_ms INTEGER NOT NULL)",[])?;
        session.execute("CREATE TABLE IF NOT EXISTS dispositor_resume_fence(revision TEXT NOT NULL,job_id TEXT NOT NULL,incarnation INTEGER NOT NULL,PRIMARY KEY(revision,job_id,incarnation))",[])?;
        // Stasis 0.18 keys recurring jobs by nominal slot. Capture the initial
        // scheduled_at (zero jitter) in the same transaction as a live date
        // root's insertion, before any retry or deferral can change it.
        session.with_tx(|tx| {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS dispositor_date_anchor(
                    job_id TEXT PRIMARY KEY REFERENCES runtime_job(job_id) ON DELETE CASCADE,
                    materialized_ns INTEGER NOT NULL
                );
                CREATE TRIGGER IF NOT EXISTS dispositor_capture_date_anchor AFTER INSERT ON runtime_job
                WHEN json_extract(NEW.payload,'$.job_type')='dispositor.work'
                  AND json_extract(NEW.payload,'$.correlation_id') GLOB 'dispositor:sha256:*'
                  AND json_extract(NEW.payload,'$.causation_id')=json_extract(NEW.payload,'$.correlation_id')
                  AND CASE WHEN json_valid(json_extract(NEW.payload,'$.payload_ref')) THEN
                    json_extract(json_extract(NEW.payload,'$.payload_ref'),'$.payload.kind')='date_start'
                    AND json_extract(json_extract(NEW.payload,'$.payload_ref'),'$.payload.window') IS NULL
                  END
                BEGIN
                    INSERT INTO dispositor_date_anchor(job_id,materialized_ns)
                    VALUES (NEW.job_id,NEW.scheduled_at);
                END;",
            )
            .map_err(|_| error("initialize date-window anchor capture failed"))
        })?;
        let http = || {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
        };
        let client = http()
            .build()
            .map_err(|_| error("HTTP client initialization failed"))?;
        let direct_client = http()
            .no_proxy()
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| error("direct HTTP client initialization failed"))?;
        let concurrency = options.concurrency;
        let engine = Arc::new(Engine {
            rt: rt.clone(),
            #[cfg(test)]
            sim_http: Default::default(),
            transforms: RwLock::new(HashMap::new()),
            native_egress: Default::default(),
            backend,
            blocking: Arc::new(Semaphore::new(concurrency)),
            client,
            direct_client,
            compiled_poll_lane: Mutex::new(()),
            matrix_lanes: Default::default(),
            options,
            _owner: owner,
        });
        rt.register_consumer::<Work, _>(Arc::downgrade(&engine))?;
        Ok(Self {
            engine,
            intake: Arc::new(Mutex::new(())),
            lanes: Arc::new(Semaphore::new(concurrency)),
        })
    }
    /// Install one trusted host transport implementation before activation/workers.
    pub fn install_native_egress(&self, transport: Arc<dyn crate::NativeEgress>) -> Result<()> {
        self.engine
            .native_egress
            .set(transport)
            .map_err(|_| error("native egress already installed"))
    }

    pub(crate) fn verify_native_egress(&self, plan: &IntegrationPlan) -> Result<()> {
        for (destination, delivery) in plan.native_destinations() {
            if !self
                .engine
                .native_egress
                .get()
                .is_some_and(|port| port.authorized(plan, destination, delivery))
            {
                return Err(error(
                    "native forwarding requires an approved host transport/grant",
                ));
            }
        }
        Ok(())
    }

    pub fn register_transform(
        &self,
        reference: ResolvedTransform,
        transform: Arc<dyn Transform>,
    ) -> Result<()> {
        if self.engine.backend.is_some() {
            return Err(error(
                "native registration disabled with durable transform backend",
            ));
        }
        let mut registry = self
            .engine
            .transforms
            .write()
            .map_err(|_| error("transform registry poisoned"))?;
        // Replacing an existing digest would silently change in-flight behavior.
        if registry.contains_key(&reference) {
            return Err(error("transform reference already registered"));
        }
        registry.insert(reference, transform);
        Ok(())
    }
    pub async fn activate_yaml(&self, yaml: &str) -> Result<IntegrationPlan> {
        let plan = crate::compile_yaml(yaml).map_err(error)?;
        self.activate(&plan).await?;
        Ok(plan)
    }
    pub async fn activate(&self, plan: &IntegrationPlan) -> Result<()> {
        self.activate_inner(plan, false, ScheduleProjection::Inline)
            .await
    }
    /// Reconcile the only desired docket of a dedicated, single-docket host.
    /// Validation happens before the active set changes; old plans are retained.
    pub async fn activate_single(&self, plan: &IntegrationPlan) -> Result<()> {
        self.activate_inner(plan, true, ScheduleProjection::Inline)
            .await
    }
    /// Validate and commit a dedicated plain docket without projecting schedules.
    /// The host must run [`Self::tick`] or [`Self::reconcile_schedules`] separately.
    pub async fn commit_single(&self, plan: &IntegrationPlan) -> Result<()> {
        self.activate_inner(plan, true, ScheduleProjection::Deferred)
            .await
    }
    /// Bind a compiled P01 receiver in an embedded SDK without touching other routes.
    pub async fn activate_keryx_receiver(
        &self,
        candidate: &ReceiverCandidate,
    ) -> Result<ReceiverCapabilities> {
        self.activate_receiver_inner(candidate, false).await
    }

    /// The same binding gate, using the existing single-docket host semantics.
    /// Success marks the registry commit, not schedule projection. Hosts
    /// should install the listener and independently reconcile schedules.
    pub async fn activate_single_keryx_receiver(
        &self,
        candidate: &ReceiverCandidate,
    ) -> Result<ReceiverCapabilities> {
        self.activate_receiver_inner(candidate, true).await
    }

    /// Validate local egress grants without opening or mutating the ledger.
    pub fn verify_egress_credentials(plan: &IntegrationPlan) -> Result<()> {
        crate::forwarding::verify_credentials(plan)
    }

    /// Preflight scoped local grants without opening the Stasis ledger.
    pub fn verify_source_credentials(plan: &IntegrationPlan) -> Result<()> {
        crate::forwarding::verify_source(plan)
    }

    /// Activate one compiled poller and preserve other integrations. For a
    /// dedicated host, `exclusive` replaces the desired set without rewiring
    /// any queued work. The compiled source marker cannot be set by M1 YAML.
    pub async fn activate_keryx_poller(
        &self,
        plan: &IntegrationPlan,
        exclusive: bool,
    ) -> Result<()> {
        self.activate_poller_inner(plan, exclusive, ScheduleProjection::Inline)
            .await
    }

    /// Validate and commit a dedicated poller without projecting schedules.
    /// The host must run [`Self::tick`] or [`Self::reconcile_schedules`] separately.
    pub async fn commit_single_keryx_poller(&self, plan: &IntegrationPlan) -> Result<()> {
        self.activate_poller_inner(plan, true, ScheduleProjection::Deferred)
            .await
    }

    async fn activate_poller_inner(
        &self,
        plan: &IntegrationPlan,
        exclusive: bool,
        projection: ScheduleProjection,
    ) -> Result<()> {
        let _guard = self.intake.lock().await;
        if plan.matrix_pair().is_some() {
            return Err(error("matrix pair requires whole-matrix activation"));
        }
        self.validate_keryx_poller(plan).await?;
        self.retain_active(plan, exclusive)?;
        projection.finish(self).await
    }

    /// Resume a dedicated poller host after rejecting its startup candidate.
    pub async fn resume_single_keryx_poller(&self) -> Result<()> {
        self.resume_poller_inner(ScheduleProjection::Inline).await
    }

    /// Revalidate the retained dedicated poller without projecting schedules.
    pub async fn verify_retained_keryx_poller(&self) -> Result<()> {
        self.resume_poller_inner(ScheduleProjection::Deferred).await
    }

    async fn resume_poller_inner(&self, projection: ScheduleProjection) -> Result<()> {
        let _guard = self.intake.lock().await;
        self.ensure_legacy_registry()?;
        let revisions = self.active_revisions()?;
        let [revision] = revisions.as_slice() else {
            return Err(error("exactly one retained active docket is required"));
        };
        let plan = self.engine.plan(revision)?;
        if plan.matrix_pair().is_some() {
            return Err(error("expected retained single poller"));
        }
        self.validate_keryx_poller(&plan).await?;
        projection.finish(self).await
    }

    /// Atomically replace the desired set on a dedicated matrix host, only
    /// after every pair has passed credential, schedule and WASM preflight.
    pub async fn activate_keryx_matrix(
        &self,
        candidate: &crate::contracts::keryx::MatrixCandidate,
    ) -> Result<()> {
        self.activate_matrix_inner(candidate, ScheduleProjection::Inline)
            .await
    }

    /// Validate and atomically commit a dedicated matrix without projecting schedules.
    /// The host must run [`Self::tick`] or [`Self::reconcile_schedules`] separately.
    pub async fn commit_keryx_matrix(
        &self,
        candidate: &crate::contracts::keryx::MatrixCandidate,
    ) -> Result<()> {
        self.activate_matrix_inner(candidate, ScheduleProjection::Deferred)
            .await
    }

    async fn activate_matrix_inner(
        &self,
        candidate: &crate::contracts::keryx::MatrixCandidate,
        projection: ScheduleProjection,
    ) -> Result<()> {
        let _guard = self.intake.lock().await;
        for plan in candidate.plans() {
            self.validate_keryx_poller(plan).await?;
        }
        self.retain_set(candidate.plans(), true)?;
        projection.finish(self).await
    }

    pub async fn resume_keryx_matrix(&self) -> Result<()> {
        self.resume_matrix_inner(ScheduleProjection::Inline).await
    }

    /// Revalidate all retained dedicated matrix pairs without projecting schedules.
    pub async fn verify_retained_keryx_matrix(&self) -> Result<()> {
        self.resume_matrix_inner(ScheduleProjection::Deferred).await
    }

    async fn resume_matrix_inner(&self, projection: ScheduleProjection) -> Result<()> {
        let _guard = self.intake.lock().await;
        self.ensure_legacy_registry()?;
        let revisions = self.active_revisions()?;
        if revisions.is_empty() {
            return Err(error("no retained active matrix"));
        }
        for revision in revisions {
            let plan = self.engine.plan(&revision)?;
            if plan.matrix_pair().is_none() {
                return Err(error("expected retained matrix pairs"));
            }
            self.validate_keryx_poller(&plan).await?;
        }
        projection.finish(self).await
    }

    pub(crate) async fn validate_keryx_poller(&self, plan: &IntegrationPlan) -> Result<()> {
        crate::contracts::keryx::validate_poller_plan(plan).map_err(|e| error(e.to_string()))?;
        self.validate_schedule(plan)?;
        Self::verify_source_credentials(plan)?;
        Self::verify_egress_credentials(plan)?;
        self.verify_native_egress(plan)?;
        self.verify_receiver_transform(plan.docket().transform.resolved())
            .await?;
        Ok(())
    }

    async fn activate_receiver_inner(
        &self,
        candidate: &ReceiverCandidate,
        exclusive: bool,
    ) -> Result<ReceiverCapabilities> {
        let _guard = self.intake.lock().await;
        Self::verify_egress_credentials(candidate.plan())?;
        self.verify_native_egress(candidate.plan())?;
        let modules = self
            .verify_receiver_transform(candidate.plan().docket().transform.resolved())
            .await?;
        // The registry commit is the activation boundary. The host can now
        // install the verified listener, even if schedule projection is down.
        self.retain_active(candidate.plan(), exclusive)?;
        Ok(candidate.describe(modules))
    }

    pub(crate) async fn verify_receiver_transform(
        &self,
        reference: ResolvedTransform,
    ) -> Result<Vec<WasmCapability>> {
        let backend = self
            .engine
            .backend
            .clone()
            .ok_or_else(|| error("binding: digest-pinned Grapheme backend required"))?;
        let permit = self
            .engine
            .blocking
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| error("binding: transform executor closed"))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            crate::receiver::verify_pinned_wasm(backend.as_ref(), &reference)
        })
        .await
        .map_err(|_| error("binding: transform verification panicked"))?
    }

    async fn activate_inner(
        &self,
        plan: &IntegrationPlan,
        exclusive: bool,
        projection: ScheduleProjection,
    ) -> Result<()> {
        let _guard = self.intake.lock().await;
        self.validate_activation(plan).await?;
        self.retain_active(plan, exclusive)?;
        projection.finish(self).await
    }

    fn retain_active(&self, plan: &IntegrationPlan, exclusive: bool) -> Result<()> {
        self.retain_set(std::slice::from_ref(plan), exclusive)
    }

    fn retain_set(&self, plans: &[IntegrationPlan], exclusive: bool) -> Result<()> {
        self.ensure_legacy_registry()?;
        self.write_registry(plans, exclusive, None)
    }

    fn ensure_legacy_registry(&self) -> Result<()> {
        if self.managed()? {
            return Err(error(
                "managed ledger requires whole desired-set activation",
            ));
        }
        Ok(())
    }

    pub(crate) fn retain_desired(
        &self,
        plans: &[IntegrationPlan],
        retirement: crate::Retirement,
    ) -> Result<()> {
        self.write_registry(plans, true, Some(retirement))
    }

    fn write_registry(
        &self,
        plans: &[IntegrationPlan],
        exclusive: bool,
        retirement: Option<crate::Retirement>,
    ) -> Result<()> {
        self.engine.rt.job_store.session().with_tx(|tx| {
            if let Some(mode) = retirement {
                tx.execute("INSERT OR IGNORE INTO dispositor_desired(id) VALUES (1)", []).map_err(|_|error("retain desired-set marker failed"))?;
                let activated_ms = self.engine.rt.clock().now().timestamp_millis();
                for plan in plans.iter().filter(|p| p.docket().poll.is_some()) {
                    tx.execute("INSERT INTO dispositor_schedule_cutover(revision,activated_ms)
                                SELECT ?1,?2 WHERE NOT EXISTS (SELECT 1 FROM dispositor_active WHERE revision=?1)
                                ON CONFLICT(revision) DO UPDATE SET activated_ms=excluded.activated_ms",
                               (&plan.revision().0, activated_ms)).map_err(|_|error("retain schedule cutover failed"))?;
                }
                for plan in plans {
                    let revision = &plan.revision().0;
                    // A rollback opens admission for this revision again, not
                    // for dead letters from before cancellation. The sweep has
                    // already fenced outstanding work. Record only exclusions
                    // in Dispositor metadata, using the same Stasis v3 selector.
                    tx.execute("INSERT OR IGNORE INTO dispositor_resume_fence(revision,job_id,incarnation)
                                SELECT ?1,job_id,incarnation FROM runtime_job
                                WHERE EXISTS (SELECT 1 FROM dispositor_retirement WHERE revision=?1)
                                AND state='DeadLetter'
                                AND json_extract(payload,'$.job_type')='dispositor.work'
                                AND json_extract(json_extract(payload,'$.payload_ref'),'$.payload.revision')=?1",
                               [revision]).map_err(|_|error("retain dead-letter cancellation fence failed"))?;
                }
                if mode == crate::Retirement::Cancel {
                    // Mark old active revisions, then remove marks for all incoming
                    // revisions below. Unchanged routes never have a retired window.
                    tx.execute("INSERT INTO dispositor_retirement(revision,pending) SELECT revision,1 FROM dispositor_active WHERE true ON CONFLICT(revision) DO UPDATE SET pending=1", []).map_err(|_|error("retain cancellation intent failed"))?;
                }
            }
            if exclusive {
                tx.execute("DELETE FROM dispositor_active", []).map_err(|_|error("replace active docket failed"))?;
            }
            for plan in plans {
                let d = plan.docket();
                let revision = &plan.revision().0;
                if retirement.is_some() {
                    tx.execute("DELETE FROM dispositor_retirement WHERE revision=?1", [revision]).map_err(|_|error("reactivate retained revision failed"))?;
                }
                let json = plan.canonical_json();
                tx.execute("INSERT OR IGNORE INTO dispositor_plan(revision,docket) VALUES (?1,?2)",[revision,&json]).map_err(|_|error("retain plan revision failed"))?;
                tx.execute("INSERT INTO dispositor_active(tenant,integration,revision) VALUES (?1,?2,?3) ON CONFLICT(tenant,integration) DO UPDATE SET revision=excluded.revision",[&d.tenant,&d.integration,revision]).map_err(|_|error("activate plan failed"))?;
            }
            Ok(())
        })
    }
    /// Recover the last successfully activated docket after rejecting a startup
    /// declaration. Never resurrect a removed docket or infer a latest bundle.
    pub async fn resume_single(&self) -> Result<()> {
        self.resume_single_inner(false, ScheduleProjection::Inline)
            .await
            .map(|_| ())
    }

    /// Revalidate the retained dedicated plain docket without projecting schedules.
    pub async fn verify_retained_single(&self) -> Result<()> {
        self.resume_single_inner(false, ScheduleProjection::Deferred)
            .await
            .map(|_| ())
    }

    /// Resume a dedicated P01 host after rejecting its startup candidate.
    pub async fn resume_single_keryx_receiver(&self) -> Result<IntegrationPlan> {
        self.resume_single_inner(true, ScheduleProjection::Deferred)
            .await
    }

    async fn resume_single_inner(
        &self,
        keryx: bool,
        projection: ScheduleProjection,
    ) -> Result<IntegrationPlan> {
        let _guard = self.intake.lock().await;
        self.ensure_legacy_registry()?;
        let revisions = self.active_revisions()?;
        let [revision] = revisions.as_slice() else {
            return Err(error("exactly one retained active docket is required"));
        };
        let plan = self.engine.plan(revision)?;
        if keryx {
            crate::contracts::keryx::validate_receiver_plan(&plan)
                .map_err(|e| error(e.to_string()))?;
            self.verify_native_egress(&plan)?;
            self.verify_receiver_transform(plan.docket().transform.resolved())
                .await?;
        } else {
            self.validate_activation(&plan).await?;
        }
        projection.finish(self).await?;
        Ok(plan)
    }
    pub(crate) async fn validate_activation(&self, plan: &IntegrationPlan) -> Result<()> {
        if plan.http_receiver().is_some()
            || plan.has_http_forwarding()
            || plan.http_source().is_some()
            || plan.native_receiver().is_some()
            || !plan.native_destinations().is_empty()
        {
            return Err(error(
                "compiled policy requires its compiled activation path",
            ));
        }
        self.verify_transform(plan.docket().transform.resolved())
            .await?;
        for destination in &plan.docket().destinations {
            if let Some(reference) = &destination.transform {
                self.verify_transform(reference.resolved()).await?;
            }
        }
        self.validate_schedule(plan)
    }
    fn validate_schedule(&self, plan: &IntegrationPlan) -> Result<()> {
        // Validate scheduler feasibility before committing desired state. A cron
        // expression can parse correctly yet have no future occurrences.
        let _ = schedule_definition(plan, self.engine.rt.clock().now())?;
        if plan
            .docket()
            .poll
            .as_ref()
            .is_some_and(|p| p.max_records_per_page + 2 > self.engine.options.max_pending)
        {
            return Err(error(if plan.http_source().is_some() {
                "scheduler: poll page bound exceeds SDK admission capacity"
            } else {
                "poll page bound exceeds SDK admission capacity"
            }));
        }
        Ok(())
    }
    async fn verify_transform(&self, reference: ResolvedTransform) -> Result<()> {
        if let Some(backend) = &self.engine.backend {
            let backend = backend.clone();
            let permit = self
                .engine
                .blocking
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| error("transform executor closed"))?;
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                backend.verify(&reference)
            })
            .await
            .map_err(|_| error("transform verification panicked"))?
            .map_err(|failure| error(transform_error(failure.kind)))
        } else if self
            .engine
            .transforms
            .read()
            .map_err(|_| error("transform registry poisoned"))?
            .contains_key(&reference)
        {
            Ok(())
        } else {
            Err(error("missing exact transform revision"))
        }
    }
    fn active_revision(&self, tenant: &str, integration: &str) -> Result<Option<String>> {
        self.engine.rt.job_store.session().query_opt(
            "SELECT revision FROM dispositor_active WHERE tenant=?1 AND integration=?2",
            [tenant, integration],
            |r| r.get(0),
        )
    }

    /// Check the durable revision fence without loading a plan. `Ok(false)`
    /// confirms retirement; an error means the registry could not be checked.
    pub fn is_active_revision(&self, plan: &IntegrationPlan) -> Result<bool> {
        let d = plan.docket();
        Ok(self.active_revision(&d.tenant, &d.integration)?.as_ref() == Some(&plan.revision().0))
    }

    pub fn active(&self, tenant: &str, integration: &str) -> Result<IntegrationPlan> {
        self.engine.plan(
            &self
                .active_revision(tenant, integration)?
                .ok_or_else(|| error("integration inactive"))?,
        )
    }
    /// Stops intake and future schedules, without canceling any queued revision.
    pub async fn remove(&self, tenant: &str, integration: &str) -> Result<()> {
        let _guard = self.intake.lock().await;
        self.ensure_legacy_registry()?;
        self.engine.rt.job_store.session().execute(
            "DELETE FROM dispositor_active WHERE tenant=?1 AND integration=?2",
            [tenant, integration],
        )?;
        self.reconcile().await
    }
    /// Clear desired state for a dedicated single-docket host, including when
    /// the declaration was removed while the process was down. Work drains.
    pub async fn clear_active(&self) -> Result<()> {
        self.clear_active_inner(ScheduleProjection::Inline).await
    }

    /// Commit an empty dedicated registry without projecting schedules. Work drains;
    /// the host scheduler disables displaced schedules on its next successful pass.
    pub async fn commit_clear_active(&self) -> Result<()> {
        self.clear_active_inner(ScheduleProjection::Deferred).await
    }

    async fn clear_active_inner(&self, projection: ScheduleProjection) -> Result<()> {
        let _guard = self.intake.lock().await;
        self.ensure_legacy_registry()?;
        self.engine
            .rt
            .job_store
            .session()
            .execute("DELETE FROM dispositor_active", [])?;
        projection.finish(self).await
    }
    pub(crate) fn active_revisions(&self) -> Result<Vec<String>> {
        self.engine.rt.job_store.session().query_map(
            "SELECT revision FROM dispositor_active",
            [],
            |r| r.get(0),
        )
    }
    // Desired configuration is durable separately from execution. Reconcile before
    // every scheduler tick, repairing a failure or crash after registry cutover.
    pub(crate) async fn reconcile(&self) -> Result<()> {
        let rows: Vec<(String, Option<i64>)> = self.engine.rt.job_store.session().query_map(
            "SELECT a.revision,c.activated_ms FROM dispositor_active a
             LEFT JOIN dispositor_schedule_cutover c ON a.revision=c.revision",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut desired = HashMap::new();
        for (revision, activated_ms) in rows {
            let plan = self.engine.plan(&revision)?;
            if plan.docket().poll.is_some() {
                let cutoff = activated_ms
                    .map(|ms| {
                        chrono::DateTime::from_timestamp_millis(ms)
                            .ok_or_else(|| error("invalid retained schedule cutover"))
                    })
                    .transpose()?;
                desired.insert(schedule_id(&revision), (plan, cutoff));
            }
        }
        let existing = self.engine.rt.recurring_store.list().await?;
        for mut schedule in existing
            .iter()
            .filter(|s| s.id.starts_with("dispositor:"))
            .cloned()
        {
            let entry = desired.remove(&schedule.id);
            let enabled = entry.is_some();
            let previous = schedule.next_run_at;
            // A retained split-write lease marks an ambiguous occurrence. Keep
            // its due slot intact for operator reconciliation and Stasis fencing.
            if let Some((_, Some(cutoff))) = entry
                && schedule.lease_owner.is_none()
                && schedule.lease_expires_at.is_none()
                && previous <= cutoff
            {
                // Rollback reuses the identity, not the missed slots from an
                // inactive period. Reapplying an unchanged set never moves it.
                schedule.next_run_at = schedule.compute_next_run_at(cutoff)?;
            }
            if schedule.enabled != enabled || previous != schedule.next_run_at {
                schedule.enabled = enabled;
                self.engine.rt.recurring_store.save(schedule).await?;
            }
        }
        for (_, (plan, cutoff)) in desired {
            let schedule = schedule_definition(
                &plan,
                cutoff.unwrap_or_else(|| self.engine.rt.clock().now()),
            )?
            .ok_or_else(|| error("poll schedule missing"))?;
            self.engine.rt.register_recurring(schedule).await?;
        }
        Ok(())
    }
    /// Repair schedule projection without materializing any occurrences. A
    /// receiver-only host uses this to disable schedules displaced by cutover.
    pub async fn reconcile_schedules(&self) -> Result<()> {
        let _guard = self.intake.lock().await;
        self.reconcile().await
    }

    /// Stasis owns cron materialization, recovery, leases and backoff.
    pub async fn tick(&self) -> Result<usize> {
        let _guard = self.intake.lock().await;
        self.engine.reconcile_cancellations().await?;
        self.reconcile().await?;
        if self.engine.pending_intake()? >= self.engine.options.max_pending {
            return Ok(0);
        }
        self.engine.rt.materialize_recurring_now("dispositor").await
    }
    /// Explicit poll run for embedded callers; a duplicate run key is a no-op.
    pub async fn poll(&self, tenant: &str, integration: &str, run_key: &str) -> Result<String> {
        let _guard = self.intake.lock().await;
        if run_key.is_empty() || run_key.len() > 256 {
            return Err(error("invalid poll run key"));
        }
        let plan = self.active(tenant, integration)?;
        if plan.docket().poll.is_none() {
            return Err(error("poll not configured"));
        }
        let work = if let Some(policy) = plan.http_source().and_then(|s| s.date_window.as_ref()) {
            let window = policy
                .lookback(self.engine.rt.clock().now())
                .map_err(error)?;
            Work::DateStart {
                revision: plan.revision().0.clone(),
                window: Some(window),
            }
        } else {
            Work::root(&plan)
        };
        self.admit(&plan, work, &["poll", tenant, integration, run_key], None)
            .await
            .map_err(Into::into)
    }
    /// Admit one explicit historical [from, until) window on the active reviewed
    /// poll plan. Same tenant/integration/key/boundaries returns the original run.
    /// Does not register or advance a recurrence.
    pub async fn backfill(
        &self,
        tenant: &str,
        integration: &str,
        run_key: &str,
        from: chrono::DateTime<chrono::Utc>,
        until: chrono::DateTime<chrono::Utc>,
    ) -> Result<String> {
        let _guard = self.intake.lock().await;
        if run_key.is_empty() || run_key.len() > 256 {
            return Err(error("invalid backfill run key"));
        }
        if until > self.engine.rt.clock().now() {
            return Err(error("backfill end must not be in the future"));
        }
        let plan = self.active(tenant, integration)?;
        let policy = plan
            .http_source()
            .and_then(|s| s.date_window.as_ref())
            .ok_or_else(|| error("scheduler.date_window: reviewed date-window poller required"))?;
        let window = policy.bind(from, until).map_err(error)?;
        self.admit(
            &plan,
            Work::DateStart {
                revision: plan.revision().0.clone(),
                window: Some(window),
            },
            &[
                "backfill",
                tenant,
                integration,
                run_key,
                &from.timestamp().to_string(),
                &until.timestamp().to_string(),
            ],
            None,
        )
        .await
        .map_err(Into::into)
    }
    /// The HTTP host returns 202 only after this durable call succeeds.
    pub async fn submit(
        &self,
        tenant: &str,
        integration: &str,
        event_key: &str,
        record_id: &str,
        payload: Value,
    ) -> Result<String> {
        let _guard = self.intake.lock().await;
        self.validate_webhook(event_key, record_id, &payload)?;
        let plan = self.active(tenant, integration)?;
        if plan.http_receiver().is_some() || plan.native_receiver().is_some() {
            return Err(error("receiver policy requires authorized intake"));
        }
        self.submit_record(&plan, event_key, record_id, payload, None)
            .await
            .map_err(Into::into)
    }

    /// For a trusted transport adapter that has already enforced the policy on
    /// `authorized`. Recheck that exact scope and revision under the intake lock.
    /// The deadline only bounds the pre-admission phase, never the Stasis write.
    pub async fn submit_authorized_receiver(
        &self,
        authorized: &IntegrationPlan,
        event_key: &str,
        record_id: &str,
        payload: Value,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<String, ReceiverAdmissionError> {
        self.submit_receiver(authorized, event_key, record_id, payload, deadline, false)
            .await
    }

    /// Signed HTTP intake: the durable webhook root is also the replay record.
    /// A retry may use a new signature, but must keep its original record and payload.
    pub async fn submit_signed_receiver(
        &self,
        authorized: &IntegrationPlan,
        event_key: &str,
        record_id: &str,
        payload: Value,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<String, ReceiverAdmissionError> {
        self.submit_receiver(authorized, event_key, record_id, payload, deadline, true)
            .await
    }

    async fn submit_receiver(
        &self,
        authorized: &IntegrationPlan,
        event_key: &str,
        record_id: &str,
        payload: Value,
        deadline: tokio::time::Instant,
        strict_duplicate: bool,
    ) -> std::result::Result<String, ReceiverAdmissionError> {
        use ReceiverAdmissionError as Rejected;
        let _guard = tokio::time::timeout_at(deadline, self.intake.lock())
            .await
            .map_err(|_| Rejected::Deadline)?;
        if !self
            .is_active_revision(authorized)
            .map_err(|_| Rejected::Uncertain)?
        {
            return Err(Rejected::Inactive);
        }
        self.validate_webhook(event_key, record_id, &payload)
            .map_err(|_| Rejected::Invalid)?;
        if tokio::time::Instant::now() >= deadline {
            return Err(Rejected::Deadline);
        }
        if strict_duplicate {
            use stasis::domain::runtime::typed_contract::{StasisJob, TypedJobEnvelope};
            let docket = authorized.docket();
            if !docket.webhook || authorized.native_receiver().is_some() {
                return Err(Rejected::Inactive);
            }
            let id = key(&["webhook", &docket.tenant, &docket.integration, event_key]);
            let existing = tokio::time::timeout_at(
                deadline,
                self.engine.rt.job_store.find_by_idempotency_key(&id),
            )
            .await
            .map_err(|_| Rejected::Deadline)?
            .map_err(|_| Rejected::Uncertain)?;
            if let Some(job) = existing {
                let env = serde_json::from_str::<TypedJobEnvelope<Work>>(&job.payload_ref)
                    .map_err(|_| Rejected::Uncertain)?;
                if env.version != Work::VERSION || job.job_type != Work::NAME {
                    return Err(Rejected::Uncertain);
                }
                return match env.payload {
                    Work::Record {
                        run,
                        record_id: saved_id,
                        payload: saved,
                        ..
                    } if run == id && saved_id == record_id && saved == payload => Ok(job.id),
                    _ => Err(Rejected::Invalid),
                };
            }
        }
        self.submit_record(authorized, event_key, record_id, payload, Some(deadline))
            .await
            .map_err(|e| match e {
                AdmissionFailure::Capacity => Rejected::Capacity,
                AdmissionFailure::Deadline => Rejected::Deadline,
                AdmissionFailure::Ledger(_) => Rejected::Uncertain,
            })
    }

    pub(crate) fn validate_webhook(
        &self,
        event_key: &str,
        record_id: &str,
        payload: &Value,
    ) -> Result<()> {
        if event_key.is_empty()
            || event_key.len() > 256
            || record_id.is_empty()
            || record_id.len() > 256
        {
            return Err(error("invalid event/record identifier"));
        }
        if serde_json::to_vec(payload)
            .map_err(|_| error("invalid payload"))?
            .len()
            > self.engine.options.max_body_bytes
        {
            return Err(error("payload exceeds limit"));
        }
        Ok(())
    }

    async fn submit_record(
        &self,
        plan: &IntegrationPlan,
        event_key: &str,
        record_id: &str,
        payload: Value,
        deadline: Option<tokio::time::Instant>,
    ) -> std::result::Result<String, AdmissionFailure> {
        let d = plan.docket();
        let (tenant, integration) = (d.tenant.as_str(), d.integration.as_str());
        if !plan.docket().webhook {
            return Err(error("webhook not configured").into());
        }
        let run = key(&["webhook", tenant, integration, event_key]);
        self.admit(
            plan,
            Work::Record {
                revision: plan.revision().0.clone(),
                run,
                record_id: record_id.into(),
                payload,
            },
            &["webhook", tenant, integration, event_key],
            deadline,
        )
        .await
    }
    async fn admit(
        &self,
        plan: &IntegrationPlan,
        work: Work,
        identity: &[&str],
        deadline: Option<tokio::time::Instant>,
    ) -> std::result::Result<String, AdmissionFailure> {
        self.admit_with_cause(work, identity, deadline, &plan.revision().0)
            .await
    }

    pub(crate) async fn admit_with_cause(
        &self,
        work: Work,
        identity: &[&str],
        deadline: Option<tokio::time::Instant>,
        causation: &str,
    ) -> std::result::Result<String, AdmissionFailure> {
        let id = key(identity);
        let preflight = async {
            if let Some(existing) = self
                .engine
                .rt
                .job_store
                .find_by_idempotency_key(&id)
                .await?
            {
                return Ok::<_, StasisError>((Some(existing.id), false));
            }
            Ok((
                None,
                self.engine.pending_intake()? >= self.engine.options.max_pending,
            ))
        };
        let (existing, full) = match deadline {
            Some(at) => tokio::time::timeout_at(at, preflight)
                .await
                .map_err(|_| AdmissionFailure::Deadline)??,
            None => preflight.await?,
        };
        if let Some(existing) = existing {
            return Ok(existing);
        }
        if full {
            return Err(AdmissionFailure::Capacity);
        }
        let job = NewJob {
            id: id.clone(),
            queue: "default".into(),
            job_type: "dispositor.work".into(),
            payload_ref: encode_typed_payload(&work)?,
            priority: 100,
            max_attempts: 3,
            idempotency_key: id.clone(),
            correlation_id: id.clone(),
            causation_id: causation.into(),
            trace_id: id.clone(),
            input_provenance: None,
            placement: Default::default(),
            scheduled_at: self.engine.rt.clock().now(),
            backoff_policy: Default::default(),
        }
        .into_job();
        if deadline.is_some_and(|at| tokio::time::Instant::now() >= at) {
            return Err(AdmissionFailure::Deadline);
        }
        // No timeout wraps this write: an expired client deadline does not undo a commit.
        self.engine
            .rt
            .job_store
            .insert_if_new_idempotency_key(job)
            .await
            .map_err(Into::into)
    }
    pub async fn process_once(&self, worker: &str) -> Result<Option<String>> {
        let _lane = self
            .lanes
            .acquire()
            .await
            .map_err(|_| error("SDK closed"))?;
        self.engine.rt.recover_stale_now().await?;
        self.engine.rt.process_once_now("default", worker).await
    }
}
/// Explicit native test fixture. Production hosts register their own exact refs.
pub struct NativeEcho;
impl Transform for NativeEcho {
    fn invoke(&self, input: TransformInvocation) -> std::result::Result<Value, TransformFailure> {
        Ok(input.payload)
    }
}

impl Engine {
    pub(crate) fn plan(&self, revision: &str) -> Result<IntegrationPlan> {
        let json: Option<String> = self.rt.job_store.session().query_opt(
            "SELECT docket FROM dispositor_plan WHERE revision=?1",
            [revision],
            |r| r.get(0),
        )?;
        let plan =
            decode_retained(&json.ok_or_else(|| error("missing plan revision"))?).map_err(error)?;
        if plan.revision().0 != revision {
            return Err(error("plan revision digest mismatch"));
        }
        Ok(plan)
    }
    pub(crate) fn pending_intake(&self) -> Result<usize> {
        self.pending(false)
    }

    pub(crate) fn pending_downstream(&self) -> Result<usize> {
        self.pending(true)
    }

    fn pending(&self, downstream_only: bool) -> Result<usize> {
        // Count in a single SQLite snapshot: workers can move jobs between
        // these states concurrently. Use the same retained row/envelope format
        // as the retirement selector, so existing ledgers need no backfill.
        let count: i64 = self
            .rt
            .job_store
            .session()
            .query_opt(
                "SELECT COUNT(*) FROM runtime_job WHERE state IN ('Enqueued','Leased','Running')
             AND (NOT ?1 OR NOT COALESCE(json_extract(payload,'$.job_type')='dispositor.work'
             AND json_extract(json_extract(payload,'$.payload_ref'),'$.payload.kind')
                 IN ('page','date_start','matrix_start'), 0))",
                [downstream_only],
                |row| row.get(0),
            )?
            .unwrap_or_default();
        Ok(count as usize)
    }
}

#[cfg(test)]
mod receiver_admission_tests {
    use super::*;
    use serde_json::json;
    use tokio::time::Instant;

    #[tokio::test]
    async fn receiver_deadline_and_revision_are_checked_before_any_ledger_write() {
        let tmp = tempfile::tempdir().unwrap();
        let sdk = Sdk::open(
            tmp.path().join("ledger.db").to_str().unwrap(),
            Options::default(),
        )
        .unwrap();
        for artifact in ["a", "b"] {
            sdk.register_transform(
                ResolvedTransform {
                    entrypoint: "echo".into(),
                    artifact_digest: artifact.into(),
                },
                Arc::new(NativeEcho),
            )
            .unwrap();
        }
        let yaml = |artifact| {
            json!({"version":1,"tenant":"fixture","integration":"sample","transform":{"entrypoint":"echo","artifact_digest":artifact},"webhook":true,"destinations":[{"id":"local","url":"http://127.0.0.1/fixture"}]}).to_string()
        };
        let a = sdk.activate_yaml(&yaml("a")).await.unwrap();
        let lock = sdk.intake.lock().await;
        assert_eq!(
            sdk.submit_authorized_receiver(
                &a,
                "timed",
                "r",
                json!({}),
                Instant::now() + Duration::from_millis(10)
            )
            .await,
            Err(ReceiverAdmissionError::Deadline)
        );
        drop(lock);
        let b = sdk.activate_yaml(&yaml("b")).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        assert_eq!(
            sdk.submit_authorized_receiver(&a, "stale", "r", json!({}), deadline)
                .await,
            Err(ReceiverAdmissionError::Inactive)
        );
        assert!(sdk.inspect().await.unwrap().jobs.is_empty());
        let id = sdk
            .submit_authorized_receiver(&b, "live", "r", json!({}), deadline)
            .await
            .unwrap();
        assert_eq!(sdk.inspect().await.unwrap().jobs[0].id, id);
    }
}
