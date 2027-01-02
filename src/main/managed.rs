use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use gemlatch::delegate::{
    BatchManifest, BatchTaskItem, DelegateReport, EXIT_COMPLETED, EXIT_LOCAL_ERROR, TaskAccess,
    advice::{AdvicePolicy, advise},
    prepare_batch_submission, worktree,
};
use gemlatch::exec::AllowlistExecutor;
use gemlatch::guard::ExecutionGuard;
use gemlatch::redact::TextKind;
use gemlatch::runtime_state::{
    BatchCheckpoint, BatchOrigin, BatchSummary, Lease, RuntimeState, WorkerHealth, new_managed_id,
    process_identity, unix_now, validate_batch_id, worker_may_be_alive,
};
use gemlatch::sandbox::strip_verbatim_prefix;
use gemlatch::task_bus::{
    FinalizeTaskRequest, SubmitTaskRequest, TaskRecord, TaskSnapshot, TaskStatus, TaskTemplate,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::server::{LocalAppState, WorkspaceManager, task_bus_status};
use gemlatch::git_diff::resolve_git_head;
use gemlatch::tools::AgentTools;

#[path = "managed/efficiency.rs"]
mod efficiency;
#[path = "managed/resume.rs"]
mod resume;

type HttpError = (StatusCode, Json<Value>);
type HttpResult<T> = Result<T, HttpError>;

fn error(status: StatusCode, code: &str, message: impl std::fmt::Display) -> HttpError {
    (
        status,
        Json(json!({"error": code, "message": message.to_string()})),
    )
}

fn internal(message: impl std::fmt::Display) -> HttpError {
    error(StatusCode::INTERNAL_SERVER_ERROR, "runtime_error", message)
}

pub(super) fn workspace_conflict(message: impl std::fmt::Display) -> HttpError {
    error(StatusCode::CONFLICT, "workspace_conflict", message)
}

impl WorkspaceManager {
    fn refresh_worker_state(&self,id:&str,pid:u32,registered_only:bool)->HttpResult<Option<Value>>{
        let runtime=self.runtime()?;
        let _state=runtime.lock_worker_state();
        let mut lease=runtime.lease_for(id).map_err(internal)?.ok_or_else(||workspace_conflict("task lease is no longer active"))?;
        if pid==0||lease.worker_pid.is_some_and(|old|old!=pid){return Err(workspace_conflict("task already has a worker"));}
        let existing=runtime.worker_health_for(id).map_err(internal)?;
        if existing.as_ref().is_some_and(|h|h.task_id!=id||h.cancellation_unix.is_some()){
            return Err(workspace_conflict("worker health was cancelled or does not match task"));
        }
        let identity=process_identity(pid);
        if existing.as_ref().and_then(|h|h.process_identity.as_ref()).is_some_and(|old|identity.as_ref()!=Some(old)){
            return Err(workspace_conflict("worker process identity changed"));
        }
        if registered_only&&(lease.worker_pid!=Some(pid)||identity.is_none()||existing.as_ref().and_then(|h|h.process_identity.as_ref())!=identity.as_ref()){
            return Ok(None);
        }
        if self.current_tools().task_bus().and_then(|bus|bus.get_task(id).ok()).is_some_and(|s|matches!(s.task.status,TaskStatus::Cancelled|TaskStatus::TimedOut)){
            return Err(workspace_conflict("managed worker cancelled by gateway"));
        }
        let legacy=Self::is_legacy_lease(runtime,id).map_err(internal)?;
        let now=unix_now();
        let mut health=existing.unwrap_or(WorkerHealth{task_id:id.to_owned(),process_identity:identity,heartbeat_unix:now,progress_unix:now,
            phase:"executing".into(),phase_started_unix:now,..Default::default()});
        health.heartbeat_unix=now;
        Self::save_worker_health(runtime,&health,legacy).map_err(internal)?;
        if lease.worker_pid.is_none(){lease.worker_pid=Some(pid);Self::save_lease(runtime,&lease,legacy).map_err(internal)?;}
        Ok(Some(json!({"task_id":id,"worker_pid":pid})))
    }
    fn is_legacy_lease(runtime: &RuntimeState, task_id: &str) -> std::io::Result<bool> {
        Ok(runtime
            .legacy_lease()?
            .is_some_and(|lease| lease.task_id == task_id))
    }

    fn save_lease(runtime: &RuntimeState, lease: &Lease, legacy: bool) -> std::io::Result<()> {
        if legacy {
            runtime.set_lease(lease)
        } else {
            runtime.set_lease_for(lease)
        }
    }

    fn save_worker_health(
        runtime: &RuntimeState,
        health: &WorkerHealth,
        legacy: bool,
    ) -> std::io::Result<()> {
        if legacy {
            runtime.set_worker_health(health)
        } else {
            runtime.set_worker_health_for(health)
        }
    }

    fn record_recovery_or_log(
        &self,
        runtime: &RuntimeState,
        task_id: Option<&str>,
        status: &str,
        reason: &str,
    ) {
        let current = self.current_tools();
        let reason = current.redactor().redact(TextKind::Source, reason);
        let result = match task_id {
            Some(id) => {
                if Self::is_legacy_lease(runtime, id).unwrap_or(false) {
                    runtime.record_recovery(Some(id), status, &reason)
                } else {
                    runtime.record_recovery_for(id, status, &reason)
                }
            }
            None => runtime.record_recovery(None, status, &reason),
        };
        if let Err(error) = result {
            let error = current
                .redactor()
                .redact(TextKind::Source, &error.to_string());
            eprintln!(
                "managed recovery diagnostic persistence failed for {}: {error}; status={status}; reason={reason}; worktree retained",
                task_id.unwrap_or("unknown task")
            );
        }
    }

    pub(super) fn all_managed_leases(&self) -> HttpResult<Vec<Lease>> {
        self.runtime
            .as_ref()
            .map_or(Ok(Vec::new()), |runtime| runtime.all_leases())
            .map_err(internal)
    }

    #[allow(dead_code)]
    pub(super) fn managed_lease(&self) -> HttpResult<Option<Lease>> {
        self.all_managed_leases()
            .map(|leases| leases.into_iter().next())
    }

    fn runtime(&self) -> HttpResult<&Arc<RuntimeState>> {
        self.runtime.as_ref().ok_or_else(|| {
            error(
                StatusCode::FORBIDDEN,
                "delegate_disabled",
                "managed tasks require --enable-delegate",
            )
        })
    }

    pub(super) fn validate_batch_workspace_root(
        &self,
        candidate: &Path,
        read_only: bool,
    ) -> HttpResult<PathBuf> {
        if candidate.as_os_str().is_empty() || !candidate.is_dir() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "invalid_workspace_root",
                format!(
                    "workspace_root must be an existing directory: {}",
                    candidate.display()
                ),
            ));
        }
        let canonical = std::fs::canonicalize(candidate).map_err(|err| {
            error(
                StatusCode::BAD_REQUEST,
                "invalid_workspace_root",
                format!(
                    "cannot resolve workspace_root {}: {err}",
                    candidate.display()
                ),
            )
        })?;
        for protected in &self.protected_paths {
            let resolved_protected = std::fs::canonicalize(protected).unwrap_or_else(|_| {
                protected
                    .parent()
                    .and_then(|parent| std::fs::canonicalize(parent).ok())
                    .and_then(|parent| protected.file_name().map(|name| parent.join(name)))
                    .unwrap_or_else(|| protected.clone())
            });
            if canonical.starts_with(&resolved_protected)
                || resolved_protected.starts_with(&canonical)
            {
                return Err(error(
                    StatusCode::FORBIDDEN,
                    "workspace_root_forbidden",
                    "workspace_root overlaps a protected gateway path",
                ));
            }
        }
        if !self.unrestricted_fs {
            if let Err(err) =
                AllowlistExecutor::ensure_outside_root(&canonical, &self.allowlist_path)
            {
                return Err(error(
                    StatusCode::FORBIDDEN,
                    "workspace_root_forbidden",
                    format!("allowlist.toml cannot reside inside workspace_root: {err}"),
                ));
            }
            if self.key_file_path.exists()
                && let Err(err) =
                    AllowlistExecutor::ensure_outside_root(&canonical, &self.key_file_path)
            {
                return Err(error(
                    StatusCode::FORBIDDEN,
                    "workspace_root_forbidden",
                    format!("secret.key cannot reside inside workspace_root: {err}"),
                ));
            }
            if self.lead_key_file_path.exists()
                && let Err(err) =
                    AllowlistExecutor::ensure_outside_root(&canonical, &self.lead_key_file_path)
            {
                return Err(error(
                    StatusCode::FORBIDDEN,
                    "workspace_root_forbidden",
                    format!("lead.key cannot reside inside workspace_root: {err}"),
                ));
            }
        }
        let current = self.current_tools();
        if canonical == current.root() {
            return Ok(canonical);
        }
        if self.unrestricted_fs {
            return Ok(canonical);
        }
        if read_only
            && self.cli_read_roots.iter().any(|rr| {
                std::fs::canonicalize(&rr.path)
                    .ok()
                    .is_some_and(|root| canonical.starts_with(&root))
            })
        {
            return Ok(canonical);
        }
        Err(error(
            StatusCode::FORBIDDEN,
            "workspace_root_forbidden",
            "cross-workspace batch submission requires --unrestricted-fs or an allowed root",
        ))
    }

    fn validate_batch_roots(
        &self,
        root: &Path,
        manifest: &BatchManifest,
        workspace_root: Option<&Path>,
    ) -> HttpResult<PathBuf> {
        let read_only = |task: &BatchTaskItem| match task.access {
            Some(access) => access == TaskAccess::ReadOnly,
            None => task.template.is_some_and(TaskTemplate::is_read_only),
        };
        let resolve = |raw: &Path| {
            if raw.is_absolute() {
                raw.to_path_buf()
            } else {
                root.join(raw)
            }
        };
        let all_read_only = !manifest.tasks.is_empty() && manifest.tasks.iter().all(read_only);
        let top_level_root = if let Some(raw) = workspace_root
            .or(manifest.workspace_root.as_deref())
            .or(manifest.defaults.workspace.as_deref())
        {
            self.validate_batch_workspace_root(&resolve(raw), all_read_only)?
        } else {
            root.to_path_buf()
        };
        for task in &manifest.tasks {
            if let Some(raw) = task
                .workspace
                .as_deref()
                .or(manifest.defaults.workspace.as_deref())
                .or(workspace_root)
                .or(manifest.workspace_root.as_deref())
            {
                self.validate_batch_workspace_root(&resolve(raw), read_only(task))?;
            }
        }
        Ok(top_level_root)
    }

    fn register_task_tools(&self, id: &str, tools: AgentTools) {
        self.task_tools
            .write()
            .expect("task_tools lock")
            .insert(id.to_owned(), Arc::new(tools));
    }

    fn lease_tools(&self, lease: &Lease, per_task: bool) -> super::AppResult<AgentTools> {
        let mut tools = self.build_tools(&lease.active_root)?;
        if per_task {
            tools = tools.with_bound_task(lease.task_id.clone());
        }
        if let Some(isolation) = &lease.isolation {
            tools = tools.with_isolation(
                isolation.branch.clone(),
                isolation.cargo_target_dir.clone(),
            );
        }
        Ok(tools)
    }

    async fn lock_batch_admission<'a>(&'a self,req:&SubmitTaskRequest,prior:Option<&BatchCheckpoint>,bus:&gemlatch::task_bus::TaskBus)
        ->HttpResult<Option<(tokio::sync::MutexGuard<'a,()>,BatchCheckpoint)>>{
        let Some(batch_id)=req.batch_id.as_deref()else{return Ok(None)};
        let original=prior.ok_or_else(||workspace_conflict("missing original batch admission checkpoint"))?;
        let runtime=self.runtime()?;
        let update=tokio::time::timeout(Duration::from_secs(5),runtime.batch_update.lock()).await
            .map_err(|_|workspace_conflict("batch admission checkpoint busy; no task admitted"))?;
        let current=runtime.batch_progress(batch_id).map_err(internal)?.ok_or_else(||workspace_conflict("batch checkpoint disappeared"))?;
        if current.status!="running"||current.paused_reason.is_some(){return Err(workspace_conflict(format!("batch '{batch_id}' is {}",current.status)));}
        if current.batch_id!=original.batch_id||current.origin!=original.origin||current.scheduler_id!=original.scheduler_id||
            current.manifest_hash!=original.manifest_hash||current.workspace_root!=original.workspace_root||current.items.len()!=original.items.len()||
            (current.max_parallel>1&&!req.allow_concurrent){return Err(workspace_conflict("batch admission identity changed during preparation"));}
        let Some(index)=req.batch_index else{
            if !current.items.is_empty()&&current.schema_version>=2{return Err(workspace_conflict("batch admission requires exact item index"));}
            return Ok(Some((update,current)));
        };
        let item=match current.items.get(index){
            Some(item)=>item,
            None if current.items.is_empty()&&current.schema_version<=1=>return Ok(Some((update,current))),
            None=>return Err(workspace_conflict("batch admission item no longer exists")),
        };
        let old=original.items.get(index).ok_or_else(||workspace_conflict("original batch item missing"))?;
        if item.index!=index||item.id!=old.id||item.workspace_root!=old.workspace_root{
            return Err(workspace_conflict("batch item identity changed during preparation"));
        }
        if let Some(owner)=req.lease_owner.as_deref(){
            if item.task_id.as_deref()!=Some(owner)||item.send_phase!="sent"{return Err(workspace_conflict("review no longer matches its original sent task"));}
        }else{
            if item.task_id.is_some()||item.exit_code.is_some()||item.send_phase!="not_sent"||!matches!(item.status.as_str(),"queued"|"preparing")||
                item.base_head.as_ref().is_some_and(|base|req.base_head.as_ref()!=Some(base)){
                return Err(workspace_conflict("batch item already admitted, finished, or changed base"));
            }
            let same_item=|id:&str|bus.get_task(id).is_ok_and(|s|s.task.batch_id.as_deref()==Some(batch_id)&&s.task.batch_index==Some(index));
            if bus.active_task_ids().iter().any(|id|same_item(id))||
                runtime.all_leases().map_err(internal)?.iter().any(|lease|same_item(&lease.task_id)){
                return Err(workspace_conflict("previous task admission or retained lease exists for this batch item; reconcile it first"));
            }
        }
        Ok(Some((update,current)))
    }

    fn persist_batch_admission(&self,admission:Option<(tokio::sync::MutexGuard<'_,()>,BatchCheckpoint)>,index:Option<usize>,record:&TaskRecord)->HttpResult<()>{
        if let (Some((_update,mut cp)),Some(index))=(admission,index)&&let Some(item)=cp.items.get_mut(index){
            if item.task_id.is_some(){return Err(workspace_conflict("batch item admission already bound"));}
            item.task_id=Some(record.task_id.clone());
            if item.base_head.is_none(){item.base_head=record.base_head.clone();}
            item.isolation_branch=record.isolation_branch.clone();
            let now=gemlatch::clock::Utc::now().to_rfc3339();item.updated_at=now.clone();cp.updated_at=now;
            let runtime=self.runtime()?;
            if let Err(error)=runtime.set_batch_checkpoint(&cp){
                self.record_recovery_or_log(runtime,Some(&record.task_id),"blocked",&format!("durable task admission for batch {} item {index}; checkpoint receipt persistence unconfirmed: {error}; do not replay or remove worktree",cp.batch_id));
                return Err(internal(error));
            }
        }
        Ok(())
    }

    pub(super) async fn submit_task(&self, mut req: SubmitTaskRequest) -> HttpResult<Value> {
        let is_concurrent_or_batch = req.allow_concurrent || req.batch_id.is_some();
        if req.batch_id.is_some() && req.depth == 0 {
            req.depth = 1;
        }
        let slot_deadline = if is_concurrent_or_batch && req.wait_for_global_slot {
            tokio::time::Instant::now() + Duration::from_millis(2_500)
        } else {
            tokio::time::Instant::now()
        };
        let (_switch, current, bus, batch_checkpoint) = loop {
            let switch = if is_concurrent_or_batch && req.wait_for_global_slot {
                tokio::time::timeout_at(slot_deadline,self.switch_lock.lock()).await.map_err(|_|error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "workspace_admission_busy",
                    "workspace admission is busy finishing another task; no submission attempted",
                ))?
            } else { self.switch_lock.lock().await };
            let current = self.current_tools();
            let bus = current.task_bus().ok_or_else(|| {
                error(
                    StatusCode::FORBIDDEN,
                    "delegate_disabled",
                    "restart with --enable-delegate",
                )
            })?;
            let batch_checkpoint = if let Some(batch_id) = req.batch_id.as_deref() {
                let batch = self
                    .runtime()?
                    .batch_progress(batch_id)
                    .map_err(internal)?
                    .ok_or_else(|| workspace_conflict("batch checkpoint not found"))?;
                if batch.status != "running" || batch.paused_reason.is_some() {
                    return Err(workspace_conflict(format!(
                        "batch '{batch_id}' is {}",
                        batch.status
                    )));
                }
                if batch.max_parallel > 1 && !req.allow_concurrent {
                    return Err(workspace_conflict(
                        "parallel batch requires a concurrent worker",
                    ));
                }
                Some(batch)
            } else {
                None
            };
            if req.allow_concurrent
                && let Some(runtime) = &self.runtime
                && runtime.legacy_lease().map_err(internal)?.is_some()
            {
                return Err(workspace_conflict(
                    "legacy single-task lease is active; wait for it to finish or recover before starting swarm mode",
                ));
            }
            if is_concurrent_or_batch {
                let limit = self
                    .max_global_workers
                    .clamp(1, gemlatch::task_bus::MAX_CONCURRENT_TASKS);
                let mut bus_rx = bus.subscribe();
                let mut batch_rx = self
                    .runtime
                    .as_ref()
                    .map(|runtime| runtime.subscribe_batch_changes());
                let active = bus.active_task_count();
                if active >= limit {
                    drop(switch);
                    if !req.wait_for_global_slot || tokio::time::Instant::now() >= slot_deadline {
                        if req.wait_for_global_slot {
                            return Err((
                                StatusCode::TOO_MANY_REQUESTS,
                                Json(json!({
                                    "error": "global_worker_limit",
                                    "message": format!("maximum global workers ({limit}) already active"),
                                    "max_global_workers": limit,
                                    "active_workers": active,
                                })),
                            ));
                        }
                        return Err(workspace_conflict(format!(
                            "maximum global workers ({limit}) already active"
                        )));
                    }
                    tokio::select! {
                        _ = bus_rx.changed() => {}
                        _ = async {
                            match batch_rx.as_mut() {
                                Some(rx) => {
                                    let _ = rx.changed().await;
                                }
                                None => std::future::pending::<()>().await,
                            }
                        } => {}
                        _ = tokio::time::sleep_until(slot_deadline) => {}
                    }
                    continue;
                }
            }
            break (switch, current, bus, batch_checkpoint);
        };
        let is_read_only = req.template.is_some_and(TaskTemplate::is_read_only);
        let effective_root = if let Some(expected) = &req.workspace_root {
            let validated = self.validate_batch_workspace_root(expected, is_read_only)?;
            if let Some(batch) = &batch_checkpoint {
                let item_root = req
                    .batch_index
                    .and_then(|idx| batch.items.get(idx))
                    .and_then(|item| item.workspace_root.as_deref())
                    .and_then(|p| std::fs::canonicalize(p).ok());
                let batch_root = batch
                    .workspace_root
                    .as_deref()
                    .and_then(|p| std::fs::canonicalize(p).ok());
                let allowed = item_root.as_deref() == Some(validated.as_path())
                    || (item_root.is_none() && batch_root.as_deref() == Some(validated.as_path()))
                    || validated.as_path() == current.root();
                if !allowed {
                    return Err(error(
                        StatusCode::FORBIDDEN,
                        "workspace_root_mismatch",
                        "task workspace_root does not match the batch checkpoint workspace_root",
                    ));
                }
            }
            validated
        } else {
            current.root().to_path_buf()
        };
        let map_bus = |e: gemlatch::task_bus::TaskBusError| {
            let text = current.redactor().redact(TextKind::Source, &e.to_string());
            (task_bus_status(&e), Json(json!({"error": text})))
        };

        let submit_unmanaged = |req, tools: Option<AgentTools>| -> HttpResult<TaskRecord> {
            let selected = tools.as_ref().unwrap_or(&current);
            let record = bus
                .submit_checked(req, selected.sandbox(), None, None, |record| {
                    selected.task_payload(record, false).map(drop)
                })
                .map_err(map_bus)?;
            if let Some(tools) = tools {
                let tools = tools.with_bound_task(record.task_id.clone());
                self.register_task_tools(&record.task_id, tools);
            }
            Ok(record)
        };

        let _mutation;
        let (request, per_task, runtime) = if req.allow_concurrent {
            req.require_task_id = true;
            if req.force {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "force cannot be combined with allow_concurrent",
                ));
            }
            if !is_read_only && !req.managed.as_ref().is_some_and(|m| m.isolate) {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    "invalid_isolation",
                    "concurrent write tasks require an isolated worktree",
                ));
            }
            if req.lease_owner.is_some()
                && (req.template != Some(TaskTemplate::Review) || req.managed.is_some())
            {
                return Err(workspace_conflict(
                    "only a read-only review can use a task lease",
                ));
            }
            let Some(request) = req.managed.clone() else {
                let review_lease = if let Some(owner) = &req.lease_owner {
                    let primary = bus.get_task(owner).map_err(map_bus)?.task;
                    if primary.status != TaskStatus::Completed
                        || primary.batch_id != req.batch_id
                        || primary.batch_index != req.batch_index
                    {
                        return Err(workspace_conflict(
                            "review must match its completed primary task",
                        ));
                    }
                    Some(
                        self.runtime()?
                            .lease_for(owner)
                            .map_err(internal)?
                            .ok_or_else(|| {
                                workspace_conflict("review worktree is no longer leased")
                            })?,
                    )
                } else {
                    None
                };
                let root = review_lease
                    .as_ref()
                    .map_or(effective_root.as_path(), |lease| {
                        lease.active_root.as_path()
                    });
                let tools = match &review_lease {
                    Some(lease) => self.lease_tools(lease, false),
                    None => self.build_tools(root),
                }
                .map_err(internal)?
                .with_shell_exec(false);
                if req.base_head.is_none() {
                    req.base_head = resolve_git_head(root).await;
                }
                let index=if req.lease_owner.is_none(){req.batch_index}else{None};
                let admission=self.lock_batch_admission(&req,batch_checkpoint.as_ref(),&bus).await?;
                let record = submit_unmanaged(req, Some(tools))?;
                self.persist_batch_admission(admission,index,&record)?;
                let mut response = submission_response(&record);
                if review_lease.is_some() {
                    let path = self
                        .runtime()?
                        .full_report_path(&record.task_id)
                        .map_err(internal)?;
                    response["report_path"] = json!(strip_verbatim_prefix(path));
                }
                return Ok(response);
            };
            (request, true, self.runtime()?)
        } else {
            let cross_workspace = effective_root != current.root();
            if cross_workspace {
                req.require_task_id = true;
            }
            let leases = self.all_managed_leases()?;
            match leases.as_slice() {
                [lease]
                    if req.lease_owner.as_deref() == Some(&lease.task_id)
                        && req.template == Some(TaskTemplate::Review)
                        && req.managed.is_none()
                        && !req.force
                        && bus
                            .get_task(&lease.task_id)
                            .is_ok_and(|snapshot| snapshot.task.status == TaskStatus::Completed) => {}
                [lease, ..] => {
                    return Err(workspace_conflict(format!(
                        "workspace is leased to task {}",
                        lease.task_id
                    )));
                }
                [] if req.lease_owner.is_some() => {
                    return Err(workspace_conflict("managed task lease is no longer active"));
                }
                [] => {}
            }
            let Some(request) = req.managed.clone() else {
                if req.base_head.is_none() {
                    req.base_head = resolve_git_head(&effective_root).await;
                }
                let runtime = req
                    .lease_owner
                    .as_ref()
                    .map(|_| self.runtime())
                    .transpose()?;
                let tools = if cross_workspace {
                    let mut tools = self.build_tools(&effective_root).map_err(internal)?;
                    if is_read_only {
                        tools = tools.with_shell_exec(false);
                    }
                    Some(tools)
                } else {
                    None
                };
                let index=if req.lease_owner.is_none(){req.batch_index}else{None};
                let admission=self.lock_batch_admission(&req,batch_checkpoint.as_ref(),&bus).await?;
                let record = submit_unmanaged(req, tools)?;
                self.persist_batch_admission(admission,index,&record)?;
                let mut response = submission_response(&record);
                if let Some(runtime) = runtime {
                    let path = runtime
                        .full_report_path(&record.task_id)
                        .map_err(internal)?;
                    response["report_path"] = json!(strip_verbatim_prefix(path));
                }
                return Ok(response);
            };

            let runtime = self.runtime()?;
            _mutation = current
                .mutation_lock()
                .try_lock()
                .map_err(|_| workspace_conflict("a workspace mutation is in progress"))?;
            if bus.in_flight_calls() != 0 || bus.active_task_id().is_some_and(|_| !req.force) {
                return Err(workspace_conflict(
                    "a delegated task or tool call is in progress",
                ));
            }
            (request, cross_workspace, runtime)
        };
        gemlatch::task_bus::TaskBus::validate_submission(&req).map_err(map_bus)?;
        let reports = Arc::clone(runtime);
        tokio::task::spawn_blocking(move || reports.ensure_report_capacity())
            .await
            .map_err(internal)?
            .map_err(|e| error(StatusCode::INSUFFICIENT_STORAGE, "report_capacity_pre_admission", e))?;
        let id = new_managed_id();
        let worktree_started = std::time::Instant::now();
        let mut lease = worktree::prepare(&effective_root, &id, &request)
            .await
            .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_isolation", e))?;
        Self::save_lease(runtime, &lease, !per_task).map_err(internal)?;
        let mut created = false;
        let mut admitted = false;
        let prepared = async {
            worktree::create(&lease, runtime).await.map_err(internal)?;
            created = true;
            worktree::validate_checkout(&lease).map_err(internal)?;
            if let Some(isolation) = lease.isolation.as_mut() {
                isolation.worktree_prepare_ms = worktree_started.elapsed().as_millis() as u64;
            }
            Self::save_lease(runtime, &lease, !per_task).map_err(internal)?;
            self.claim_workspace(&lease.original_root).map_err(internal)?;
            self.claim_workspace(&lease.active_root).map_err(internal)?;
            let tools = if per_task || lease.isolation.is_some() {
                let mut tools = self.lease_tools(&lease, per_task).map_err(internal)?;
                if per_task && is_read_only {
                    tools = tools.with_shell_exec(false);
                }
                Some(tools)
            } else {
                None
            };
            req.base_head = match &lease.isolation {
                Some(isolation) => Some(isolation.base.clone()),
                None => resolve_git_head(&effective_root).await,
            };
            let selected = tools.as_ref().unwrap_or(&current);
            let branch = lease.isolation.as_ref().map(|iso| iso.branch.clone());
            let index=if req.lease_owner.is_none(){req.batch_index}else{None};
            let admission=self.lock_batch_admission(&req,batch_checkpoint.as_ref(),&bus).await?;
            let record = bus
                .submit_checked(req, selected.sandbox(), Some(id.clone()), branch, |record| {
                    selected.task_payload(record, false).map(drop)
                })
                .map_err(map_bus)?;
            admitted=true;
            if let Some(tools) = tools {
                if per_task {
                    self.register_task_tools(&id, tools);
                } else {
                    self.replace_tools(tools);
                }
            }
            self.persist_batch_admission(admission,index,&record)?;
            let mut response = submission_response(&record);
            let path = runtime.full_report_path(&id).map_err(internal)?;
            response["report_path"] = json!(strip_verbatim_prefix(path));
            response["root"] = json!(strip_verbatim_prefix(&lease.active_root));
            response["isolation_branch"] = json!(record.isolation_branch);
            Ok(response)
        }
        .await;
        if prepared.is_err() && !admitted {
            if worktree::remove(&lease, runtime).await.is_ok() {
                if created
                    && let Err(error) = worktree::discard_unsubmitted_branch(&lease, runtime).await
                {
                    eprintln!("isolation setup failed, branch retained: {error}");
                }
                {
                    let _state=runtime.lock_worker_state();
                    if per_task {runtime.clear_lease_for(&id).map_err(internal)?;}
                    else{runtime.clear_lease().map_err(internal)?;}
                }
                self.sync_workspace_locks().map_err(internal)?;
            } else {
                let mut lease = lease;
                lease.worker_pid = None;
                lease.expires_at = gemlatch::clock::Utc::now();
                let _state=runtime.lock_worker_state();
                Self::save_lease(runtime, &lease, !per_task).map_err(internal)?;
            }
        }
        prepared
    }

    pub(super) fn task_response(
        &self,
        snapshot: TaskSnapshot,
        ledger_summary: String,
    ) -> HttpResult<Value> {
        let report = if snapshot.task.managed && snapshot.task.status.is_terminal() {
            let saved = self
                .runtime()?
                .completed_report(&snapshot.task.task_id)
                .map_err(internal)?;
            let cleanup_pending = self
                .runtime()?
                .lease_for(&snapshot.task.task_id)
                .map_err(internal)?
                .is_some();
            saved.filter(|report| {
                !cleanup_pending
                    || report
                        .isolation
                        .as_ref()
                        .is_some_and(|i| i.retained_worktree.is_some())
            })
        } else {
            None
        };
        Ok(json!({
            "task": snapshot.task, "mcp_heartbeat": snapshot.mcp_heartbeat,
            "seq": snapshot.seq, "ledger_summary": ledger_summary, "delegate_report": report,
            "finalizing": self.runtime.as_ref().is_some_and(|r|r.task_finalization_in_progress(&snapshot.task.task_id))
        }))
    }

    pub(super) async fn resume_managed_workspace(&self) -> super::AppResult<()> {
        let Some(runtime) = &self.runtime else {
            return Ok(());
        };
        let bus = self.current_tools().task_bus();
        for lease in runtime.all_leases()? {
            self.claim_workspace(&lease.original_root)?;
            if lease.active_root.is_dir() {
                self.claim_workspace(&lease.active_root)?;
            }
            let legacy = Self::is_legacy_lease(runtime, &lease.task_id)?;
            if !lease.active_root.is_dir() || self.recovery_needed(&lease)? {
                if legacy {
                    self.replace_tools(self.build_tools(&lease.original_root)?);
                }
                continue;
            }
            if let Some(bus) = &bus {
                bus.bind_legacy_workspace(&lease);
            }
            let mut tools = self.lease_tools(&lease, !legacy)?;
            if legacy {
                self.replace_tools(tools);
            } else {
                if bus
                    .as_ref()
                    .and_then(|b| b.get_task(&lease.task_id).ok())
                    .is_some_and(|s| s.task.template.is_some_and(TaskTemplate::is_read_only))
                {
                    tools = tools.with_shell_exec(false);
                }
                self.register_task_tools(&lease.task_id, tools);
            }
        }
        Ok(())
    }

    pub(super) fn monitor_managed_tasks(
        self: &Arc<Self>,
        guard: ExecutionGuard,
        shutdown: CancellationToken,
    ) {
        if self.runtime.is_none() {
            return;
        }
        let manager = Arc::clone(self);
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = timer.tick() => {
                        let _switch = manager.switch_lock.lock().await;
                        let Some(runtime) = &manager.runtime else { continue; };
                        let leases = match runtime.all_leases() {
                            Ok(leases) => leases,
                            Err(error) => {
                                manager.record_recovery_or_log(runtime, None, "blocked", &error.to_string());
                                continue;
                            }
                        };
                        for lease in leases {
                            if runtime.task_finalization_in_progress(&lease.task_id){continue;}
                            match runtime.recovery_diagnostic_for(&lease.task_id) {
                                Ok(Some(record)) if record.next_retry_unix > unix_now() => continue,
                                Err(error) => {
                                    eprintln!(
                                        "managed recovery record unreadable for {}; preserved for inspection: {error}",
                                        lease.task_id
                                    );
                                    continue;
                                }
                                _ => {}
                            }
                            match manager.begin_worker_recovery(&lease) {
                                Ok(false) => continue,
                                Err(error) => {
                                    manager.record_recovery_or_log(runtime,Some(&lease.task_id),"blocked",&error.to_string());
                                    continue;
                                }
                                Ok(true) => {}
                            }
                            guard.cancel_task(&lease.task_id);
                            let current = manager.current_tools();
                            if let Some(bus) = current.task_bus() {
                                if let Ok(snap) = bus.get_task(&lease.task_id)
                                    && !snap.task.status.is_terminal()
                                    && let Err(error) = bus.finalize_task(
                                        &lease.task_id,
                                        FinalizeTaskRequest {
                                            status: TaskStatus::TimedOut,
                                            summary: Some("managed execution deadline or worker health failed".into()),
                                            changed_files: vec![],
                                            verification: None,
                                            blockers: vec![],
                                            questions: vec![],
                                            risk_points: vec![],
                                            abort_inflight: true,
                                            approval_card: false,
                                            actual_model: None,
                                            error_code: Some("timed_out".into()),
                                            duration_ms: None,
                                            approval_tool: None,
                                        },
                                    )
                                {
                                    manager.record_recovery_or_log(
                                        runtime,
                                        Some(&lease.task_id),
                                        "blocked",
                                        &format!("cannot persist task cancellation: {error}"),
                                    );
                                    continue;
                                }
                                if bus.in_flight_calls_for_task(&lease.task_id) > 0 {
                                    manager.record_recovery_or_log(
                                        runtime,
                                        Some(&lease.task_id),
                                        "cancelling",
                                        "waiting for in-flight tools to exit; worktree retained",
                                    );
                                    continue;
                                }
                            }
                            let identity = runtime
                                .worker_health_for(&lease.task_id)
                                .ok()
                                .flatten()
                                .and_then(|h| h.process_identity);
                            if lease.worker_pid.is_some_and(|pid| worker_may_be_alive(pid, identity.as_deref())) {
                                manager.record_recovery_or_log(
                                    runtime,
                                    Some(&lease.task_id),
                                    "blocked",
                                    "worker did not exit after cancellation; stop the recorded worker, then recovery will retry; worktree retained",
                                );
                                continue;
                            }
                            let _finalizer=match runtime.try_begin_task_finalization(&lease.task_id){
                                Ok(Some(guard))=>guard,
                                Ok(None)=>continue,
                                Err(error)=>{manager.record_recovery_or_log(runtime,Some(&lease.task_id),"blocked",&error.to_string());continue;}
                            };
                            if let Err((_,body))=manager.recover(&lease).await{
                                manager.record_recovery_or_log(runtime,Some(&lease.task_id),"blocked",&body.0.to_string());
                            }
                        }
                    }
                }
            }
        });
    }

    fn begin_worker_recovery(&self,lease:&Lease)->std::io::Result<bool>{
        let runtime=self.runtime.as_ref().expect("managed runtime");
        let _state=runtime.lock_worker_state();
        if !self.recovery_needed_locked(lease)?{return Ok(false);}
        let cancellation=(||->std::io::Result<()>{
            if let Some(mut health)=runtime.worker_health_for(&lease.task_id)?{
                if health.task_id!=lease.task_id{return Err(std::io::Error::other("worker health identity mismatch"));}
                health.cancellation_unix.get_or_insert(unix_now());
                Self::save_worker_health(runtime,&health,Self::is_legacy_lease(runtime,&lease.task_id)?)?;
            }
            Ok(())
        })();
        cancellation.map_err(|error|std::io::Error::new(error.kind(),format!("cannot persist worker cancellation: {error}")))?;
        Ok(true)
    }
    fn recovery_needed(&self, lease: &Lease) -> std::io::Result<bool> {
        let runtime=self.runtime.as_ref().expect("managed runtime");
        let _state=runtime.lock_worker_state();
        self.recovery_needed_locked(lease)
    }
    fn recovery_needed_locked(&self, lease: &Lease) -> std::io::Result<bool> {
        if lease.orphaned() {
            return Ok(true);
        }
        let runtime = self.runtime.as_ref().expect("managed runtime");
        let Some(mut health) = runtime
            .worker_health_for(&lease.task_id)?
            .filter(|h| h.task_id == lease.task_id)
        else {
            return Ok(lease.expires_at <= gemlatch::clock::Utc::now());
        };
        let previous = health.clone();
        let now = unix_now();
        if let Some(pid) = lease.worker_pid
            && health.process_identity.is_some()
            && process_identity(pid)
                .is_some_and(|current| health.process_identity.as_deref() != Some(current.as_str()))
        {
            return Ok(true);
        }
        let snapshot = self
            .current_tools()
            .task_bus()
            .and_then(|b| b.get_task(&lease.task_id).ok());
        let accepting = snapshot
            .as_ref()
            .is_some_and(|s| s.mcp_heartbeat.acceptance_in_flight > 0);
        let phase = if accepting { "acceptance" } else { "executing" };
        if health.phase != phase {
            health.phase = phase.into();
            health.phase_started_unix = now;
        }
        if let Some(snapshot) = &snapshot {
            if snapshot.seq != health.progress_seq
                || snapshot.mcp_heartbeat.completed_calls != health.completed_calls
            {
                health.progress_seq = snapshot.seq;
                health.completed_calls = snapshot.mcp_heartbeat.completed_calls;
                health.progress_unix = now;
            }
            if accepting {
                health.phase_started_unix = snapshot.mcp_heartbeat.acceptance_started_unix;
            }
        }
        if health != previous {
            let legacy = Self::is_legacy_lease(runtime, &lease.task_id)?;
            Self::save_worker_health(runtime, &health, legacy)?;
        }
        let progress_extension=now.saturating_sub(health.heartbeat_unix)<=
            gemlatch::runtime_state::WORKER_HEARTBEAT_GRACE_SEC+gemlatch::runtime_state::WORKER_HEARTBEAT_PROGRESS_EXTENSION_SEC&&
            lease.worker_pid.is_some_and(|pid|health.process_identity.as_ref().is_some_and(|expected|process_identity(pid).as_ref()==Some(expected)))&&
            snapshot.as_ref().is_some_and(|s|!s.task.status.is_terminal()&&gemlatch::runtime_state::recent_worker_business_progress(&s.mcp_heartbeat,now));
        let stale_heartbeat = health.heartbeat_stale_at(now)&&!progress_extension;
        let stalled = now.saturating_sub(health.progress_unix) > 900;
        let expired = if accepting {
            let allowance = snapshot
                .as_ref()
                .map_or(600, |s| {
                    s.task
                        .acceptance_timeout_sec
                        .saturating_mul(s.task.acceptance_commands.len().clamp(1, 16) as u64)
                })
                .min(3600)
                .saturating_add(30);
            let overdue_seconds = (gemlatch::clock::Utc::now() - lease.expires_at)
                .num_milliseconds()
                .max(0) as u64
                / 1000;
            let started_before_deadline =
                health.phase_started_unix <= now.saturating_sub(overdue_seconds);
            !started_before_deadline || now.saturating_sub(health.phase_started_unix) > allowance
        } else {
            lease.expires_at <= gemlatch::clock::Utc::now() || stalled
        };
        Ok(expired || stale_heartbeat || health.cancellation_unix.is_some())
    }

    async fn recover_exact_raw_finish(&self,lease:&Lease,snapshot:&TaskSnapshot)->HttpResult<Option<DelegateReport>>{
        let Some(iso)=lease.isolation.as_ref()else{return Ok(None)};
        if snapshot.task.status!=TaskStatus::Completed{return Ok(None);}
        let runtime=self.runtime()?;
        let path=runtime.full_report_path(&lease.task_id).map_err(internal)?;
        let meta=match std::fs::symlink_metadata(&path){
            Ok(m)=>m,
            Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(None),
            Err(e)=>return Err(internal(e)),
        };
        let conflict=||workspace_conflict("raw completed report lacks exact original sent finish evidence; preserve without re-dispatch");
        if !meta.file_type().is_file(){return Err(conflict());}
        let bytes=gemlatch::budgets::read_file(&path,gemlatch::budgets::REPORT_BYTES).map_err(internal)?;
        let _:gemlatch::delegate::FullDelegateReport=serde_json::from_slice(&bytes).map_err(internal)?;
        let raw:DelegateReport=serde_json::from_slice(&bytes).map_err(internal)?;
        let task=&snapshot.task;
        let canonical=std::fs::canonicalize(&path).map_err(internal)?;
        let batch_id=task.batch_id.as_deref().ok_or_else(conflict)?;
        let cp=runtime.batch_progress(batch_id).map_err(internal)?.ok_or_else(conflict)?;
        let mut hits=cp.items.iter().filter(|i|i.task_id.as_deref()==Some(lease.task_id.as_str()));
        let item=hits.next().ok_or_else(conflict)?;
        let root=item.workspace_root.as_ref().or(cp.workspace_root.as_ref()).and_then(|p|std::fs::canonicalize(p).ok());
        let original=std::fs::canonicalize(&lease.original_root).map_err(internal)?;
        let identity=runtime.worker_health_for(&lease.task_id).map_err(internal)?.and_then(|h|h.process_identity);
        if gemlatch::runtime_state::validate_lease(lease).is_err()||task.task_id!=lease.task_id||!task.managed||task.claimed_at.is_none()||
            task.batch_index!=Some(item.index)||task.base_head.as_deref()!=Some(iso.base.as_str())||task.isolation_branch.as_deref()!=Some(iso.branch.as_str())||
            snapshot.mcp_heartbeat.in_flight_calls!=0||snapshot.mcp_heartbeat.acceptance_in_flight!=0||
            cp.batch_id!=batch_id||cp.origin!=BatchOrigin::LocalHost||!matches!(cp.status.as_str(),"paused"|"partial"|"failed"|"aborted"|"cancelled")||
            cp.scheduler_pid.is_none_or(|pid|worker_may_be_alive(pid,cp.scheduler_identity.as_deref()))||
            hits.next().is_some()||item.worker_pid.is_none_or(|pid|worker_may_be_alive(pid,item.process_identity.as_deref()))||
            lease.worker_pid.is_none_or(|pid|Some(pid)!=item.worker_pid||worker_may_be_alive(pid,identity.as_deref()))||
            root.as_ref()!=Some(&original)||item.base_head.as_deref()!=Some(iso.base.as_str())||item.isolation_branch.as_deref().is_some_and(|branch|branch!=iso.branch.as_str())||
            item.status!="gateway_unreachable"||item.exit_code!=Some(10)||item.exit_reason.as_deref()!=Some("gateway_unreachable")||item.send_phase!="sent"||
            item.commit_sha.is_some()||item.artifact_status.is_some()||item.retained_worktree.is_some()||
            raw.task_id!=lease.task_id||raw.status!=TaskStatus::Completed||raw.exit_code!=0||raw.exit_reason!="completed"||
            raw.send_phase.as_deref()!=Some("sent")||raw.target_id.is_none()||raw.target_id!=item.target_id||
            raw.chat_url.as_deref().is_none_or(|url|!url.starts_with("https://gemini.google.com/")||!gemlatch::delegate::is_specific_gemini_chat_url(url))||
            raw.mcp_tool_calls==0||(snapshot.mcp_heartbeat.completed_calls!=0&&snapshot.mcp_heartbeat.completed_calls!=raw.mcp_tool_calls)||raw.partial_output||raw.action_required.is_some()||raw.report_copy_pending_since.is_some()||raw.report_copy_error.is_some()||raw.isolation.is_some()||
            raw.report_path.as_deref().and_then(|p|std::fs::canonicalize(p).ok()).as_ref()!=Some(&canonical)||
            item.report_path.as_deref().is_some_and(|p|std::fs::canonicalize(p).ok().as_ref()!=Some(&canonical)){
            return Err(conflict());
        }
        let reference=format!("refs/gemlatch/deliveries/{}",lease.task_id);
        let mut cmd=tokio::process::Command::from(gemlatch::process::background_git());
        cmd.arg("-C").arg(strip_verbatim_prefix(&iso.repo_root)).args(["show-ref","--verify","--quiet",&reference])
            .env_remove("GIT_DIR").env_remove("GIT_WORK_TREE").env_remove("GIT_INDEX_FILE");
        let found=gemlatch::process::run(cmd,30_000,4096,CancellationToken::new()).await.map_err(internal)?;
        if found.exit_code!=Some(1)||found.timed_out||found.cancelled||found.stdout_truncated{return Err(workspace_conflict("existing or uncertain delivery ref requires exact receipt reconciliation; no second collect"));}
        use sha2::{Digest,Sha256};
        let raw_sha=Sha256::digest(&bytes).iter().map(|b|format!("{b:02x}")).collect::<String>();
        let proof=serde_json::to_vec(&json!({"schema":1,"lease":lease,"batch_id":batch_id,"batch_revision":cp.revision,
            "batch_state_token":RuntimeState::batch_state_token(&cp),"item":item,"raw_sha256":raw_sha,
            "task_id":task.task_id,"claimed_at":task.claimed_at,"completed_at":task.completed_at,"mcp_completed_calls":raw.mcp_tool_calls})).map_err(internal)?;
        worktree::archive_unconfirmed_finish(lease,runtime,&bytes,&proof).await.map_err(internal)?;
        Ok(Some(raw))
    }

    async fn recover(&self, lease: &Lease) -> HttpResult<()> {
        let runtime = self.runtime()?;
        let current = self.current_tools();
        let bus = current
            .task_bus()
            .ok_or_else(|| internal("task bus is unavailable"))?;
        if let Some(saved) = runtime.completed_report(&lease.task_id).map_err(internal)? {
            if saved
                .isolation
                .as_ref()
                .is_some_and(|i| i.retained_worktree.is_some())
            {
                self.finish(lease, saved).await?;
                return Ok(());
            }
            return self.release(lease, runtime).await;
        }
        let snapshot = match bus.get_task(&lease.task_id) {
            Ok(snapshot) => bus.public_snapshot(snapshot),
            Err(gemlatch::task_bus::TaskBusError::NotFound(_)) => {
                return self.release(lease, runtime).await;
            }
            Err(error) => return Err(internal(error)),
        };
        if let Some(raw)=self.recover_exact_raw_finish(lease,&snapshot).await?{
            self.finish(lease,raw).await?;
            return Ok(());
        }
        let mut report = DelegateReport::from_task(&snapshot.task);
        if !report.status.is_terminal() {
            report.status = TaskStatus::TimedOut;
            report.summary =
                "The gateway recovered the managed task lease with no active worker.".into();
        }
        report.partial_output = true;
        report.worker_error =
            Some("Worker report missing. Recovered from the saved task record.".into());
        self.finish(lease, report).await?;
        Ok(())
    }

    fn restore_current_if_leased(&self, lease: &Lease) -> HttpResult<()> {
        let current_root = self.current_tools().root().to_path_buf();
        let active_matches = current_root == lease.active_root
            || std::fs::canonicalize(&lease.active_root)
                .ok()
                .is_some_and(|p| p == current_root);
        let original_matches = current_root == lease.original_root
            || std::fs::canonicalize(&lease.original_root)
                .ok()
                .is_some_and(|p| p == current_root);
        if active_matches && !original_matches {
            let tools = self.build_tools(&lease.original_root).map_err(internal)?;
            self.replace_tools(tools);
        }
        Ok(())
    }

    async fn finish_request(self:Arc<Self>,id:String,report:DelegateReport)->HttpResult<DelegateReport>{
        if report.task_id!=id{return Err(error(StatusCode::BAD_REQUEST,"invalid_task_id","report task ID does not match the URL"));}
        let runtime=Arc::clone(self.runtime()?);
        let finalizer=runtime.try_begin_task_finalization(&id).map_err(internal)?
            .ok_or_else(||error(StatusCode::CONFLICT,"managed_finalization_in_progress","same task is already finalizing; inspect its durable report"))?;
        tokio::spawn(async move{
            let _finalizer=finalizer;
            let lease={
                let _switch=self.switch_lock.lock().await;
                if let Some(saved)=runtime.completed_report(&id).map_err(internal)?{
                    if let Some(lease)=runtime.lease_for(&id).map_err(internal)?&&
                        !saved.isolation.as_ref().is_some_and(|i|i.retained_worktree.is_some()){
                        self.release(&lease,&runtime).await?;
                    }
                    return Ok(saved);
                }
                let lease=runtime.lease_for(&id).map_err(internal)?.ok_or_else(||workspace_conflict("task lease is no longer active"))?;
                let isolated_per_task=lease.isolation.is_some()&&!Self::is_legacy_lease(&runtime,&id).unwrap_or(true);
                if !isolated_per_task{
                    return self.finish(&lease,report).await;
                }
                lease
            };
            self.finish_inner(&lease,report,true).await
        }).await.map_err(internal)?
    }

    async fn finish(
        &self,
        lease: &Lease,
        report: DelegateReport,
    ) -> HttpResult<DelegateReport> {
        self.finish_inner(lease, report, false).await
    }

    async fn finish_inner(
        &self,
        lease: &Lease,
        mut report: DelegateReport,
        lock_switch_on_release: bool,
    ) -> HttpResult<DelegateReport> {
        let runtime = self.runtime()?;
        let current = self.current_tools();
        let bus = current
            .task_bus()
            .ok_or_else(|| internal("task bus is unavailable"))?;
        let lock_tools = self
            .task_tools
            .read()
            .expect("task_tools lock")
            .get(&lease.task_id)
            .cloned()
            .unwrap_or_else(|| current.clone());
        let _mutation = lock_tools.mutation_lock().lock().await;
        let mut value = serde_json::to_value(&report).map_err(internal)?;
        for field in [
            "summary",
            "worker_error",
            "report_copy_error",
            "changed_files",
            "git_diff_stat",
            "acceptance_summary",
            "blockers",
            "questions",
            "risk_points",
            "review",
            "web_reply_excerpt",
            "action_required",
        ] {
            if let Some(field) = value.get_mut(field) {
                current.redactor().redact_value(field);
            }
        }
        report = serde_json::from_value(value).map_err(internal)?;
        if !report.status.is_terminal() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "invalid_status",
                "terminal report required",
            ));
        }
        let snapshot = bus.get_task(&lease.task_id).map_err(internal)?;
        let telemetry_error_code = (report.status != TaskStatus::Completed)
            .then(|| report.exit_reason.clone())
            .filter(|code| !code.is_empty());
        let telemetry_duration_ms = (report.duration_ms > 0).then_some(report.duration_ms);
        let task = if snapshot.task.status.is_terminal() {
            let _ = bus.record_telemetry(
                &lease.task_id,
                report.web_model.clone(),
                telemetry_error_code,
                telemetry_duration_ms,
                None,
            );
            let latest = bus.get_task(&lease.task_id).unwrap_or(snapshot);
            bus.public_snapshot(latest).task
        } else {
            bus.finalize_task(
                &lease.task_id,
                FinalizeTaskRequest {
                    status: report.status,
                    summary: Some(report.summary.clone()),
                    changed_files: report.changed_files.clone(),
                    verification: None,
                    blockers: report.blockers.clone(),
                    questions: report.questions.clone(),
                    risk_points: report.risk_points.clone(),
                    abort_inflight: false,
                    approval_card: false,
                    actual_model: report.web_model.clone(),
                    error_code: telemetry_error_code,
                    duration_ms: telemetry_duration_ms,
                    approval_tool: None,
                },
            )
            .map_err(internal)?;
            bus.public_snapshot(bus.get_task(&lease.task_id).map_err(internal)?)
                .task
        };
        let retry_delivery=incomplete_delivery(&report)&&task.status==TaskStatus::Completed;
        if retry_delivery{archive_incomplete_delivery(runtime,lease).map_err(internal)?;}
        report.reconcile_task(&task);
        let success = report.status == TaskStatus::Completed && report.exit_code == EXIT_COMPLETED;
        report.isolation = worktree::collect(lease, runtime, success, current.redactor())
            .await
            .map_err(internal)?;
        runtime.invalidate_report_usage_cache();
        if let Some(isolation) = &report.isolation {
            report.metrics.worktree_prepare_ms = isolation.worktree_prepare_ms;
        }
        if let Some(isolation) = &report.isolation
            && (isolation.retained_worktree.is_some() || isolation.preservation_error.is_some())
        {
            report.partial_output = true;
            if report.exit_code == EXIT_COMPLETED {
                report.exit_code = EXIT_LOCAL_ERROR;
                report.exit_reason = "delivery_incomplete".into();
            }
            report.action_required=Some("Delivery incomplete. Inspect preservation_error and the retained worktree before recovery.".into());
        }
        if retry_delivery&&report.exit_code==EXIT_COMPLETED&&report.isolation.as_ref().is_some_and(|v|v.artifact_status.as_deref()==Some("verified")&&v.retained_worktree.is_none()&&v.preservation_error.is_none()&&v.commit_sha.is_some()){
            report.action_required=None;report.partial_output=false;
        }
        if report.report_copy_pending_since.is_some() {
            report.report_copy_pending_since = Some(unix_now());
        }
        if report.task_id == lease.task_id
            && let Ok(snapshot) = bus.get_task(&lease.task_id)
        {
            let heartbeat = snapshot.mcp_heartbeat;
            report.mcp_tool_calls = report.mcp_tool_calls.max(heartbeat.total_calls_for_task);
            report.metrics.mcp_tool_calls = report.mcp_tool_calls;
            report.metrics.mcp_tool_time_ms = report
                .metrics
                .mcp_tool_time_ms
                .max(heartbeat.total_tool_duration_ms);
            report.metrics.mcp_request_bytes = report
                .metrics
                .mcp_request_bytes
                .max(heartbeat.mcp_request_bytes);
            report.metrics.mcp_response_bytes = report
                .metrics
                .mcp_response_bytes
                .max(heartbeat.mcp_response_bytes);
        }
        let full_path = runtime.full_report_path(&lease.task_id).map_err(internal)?;
        gemlatch::delegate::update_managed_full_report(&full_path, &report).map_err(internal)?;
        report.report_path = Some(strip_verbatim_prefix(&full_path).display().to_string());
        report = runtime.set_completed_report(&report).map_err(internal)?;
        if report
            .isolation
            .as_ref()
            .is_some_and(|i| i.retained_worktree.is_some())
        {
            let reason = "artifact preservation incomplete; worktree retained; inspect report and retry recovery";
            if Self::is_legacy_lease(runtime, &lease.task_id).unwrap_or(false) {
                runtime
                    .record_recovery(Some(&lease.task_id), "blocked", reason)
                    .map_err(internal)?;
            } else {
                runtime
                    .record_recovery_for(&lease.task_id, "blocked", reason)
                    .map_err(internal)?;
            }
            if let Some(removed) = self
                .task_tools
                .write()
                .expect("task_tools lock")
                .remove(&lease.task_id)
            {
                removed.retire();
            }
            if lock_switch_on_release {
                let _switch = self.switch_lock.lock().await;
                self.restore_current_if_leased(lease)?;
            } else {
                self.restore_current_if_leased(lease)?;
            }
        } else {
            self.release_inner(lease, runtime, lock_switch_on_release).await?;
        }
        Ok(report)
    }

    async fn release(&self, lease: &Lease, runtime: &RuntimeState) -> HttpResult<()> {
        self.release_inner(lease, runtime, false).await
    }

    async fn release_inner(
        &self,
        lease: &Lease,
        runtime: &RuntimeState,
        lock_switch: bool,
    ) -> HttpResult<()> {
        if let Some(removed) = self
            .task_tools
            .write()
            .expect("task_tools lock")
            .remove(&lease.task_id)
        {
            removed.retire();
        }
        if runtime
            .completed_report(&lease.task_id)
            .map_err(internal)?
            .is_some_and(|report| {
                report
                    .isolation
                    .as_ref()
                    .is_some_and(|i| i.retained_worktree.is_some())
            })
        {
            return Err(workspace_conflict(
                "recovery artifact is incomplete; worktree retained",
            ));
        }
        worktree::remove(lease, runtime).await.map_err(internal)?;
        if lock_switch {
            let _switch = self.switch_lock.lock().await;
            self.restore_current_if_leased(lease)?;
            {
                let _state=runtime.lock_worker_state();
                runtime.clear_lease_for(&lease.task_id).map_err(internal)?;
            }
            self.sync_workspace_locks().map_err(internal)?;
        } else {
            self.restore_current_if_leased(lease)?;
            {
                let _state=runtime.lock_worker_state();
                runtime.clear_lease_for(&lease.task_id).map_err(internal)?;
            }
            self.sync_workspace_locks().map_err(internal)?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct WorkerRequest {
    pid: u32,
}

#[derive(Deserialize)]
struct CopyResult {
    error: Option<String>,
}

#[derive(Deserialize)]
struct CooldownRequest {
    model: String,
    retry_after_sec: u64,
}

#[derive(Debug, Default, Deserialize)]
struct BatchItemPatchRequest {
    index: usize,
    #[serde(default)]
    check_review_dispatch: bool,
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    target_id: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    send_phase: Option<String>,
    #[serde(default)]
    worker_pid: Option<u32>,
    #[serde(default)]
    process_identity: Option<String>,
}

fn validate_batch_acceptance(tools: &AgentTools, manifest: &BatchManifest) -> HttpResult<()> {
    for task in &manifest.tasks {
        for command in &task.acceptance {
            tools
                .validate_batch_acceptance_command(command)
                .map_err(|message| {
                    error(
                        StatusCode::BAD_REQUEST,
                        "invalid_batch_acceptance",
                        format!(
                            "task '{}': {message}",
                            task.id.as_deref().unwrap_or("<unnamed>")
                        ),
                    )
                })?;
        }
    }
    Ok(())
}

fn submission_response(record: &TaskRecord) -> Value {
    json!({
        "task_id": record.task_id,
        "prompt_truncated_bytes": record.prompt_truncated_bytes,
        "status": record.status,
        "seq": record.seq,
        "base_head": record.base_head,
    })
}

fn send_phase_rank(phase: &str) -> u8 {
    match phase {
        "" | "not_sent" => 0,
        "sending" => 1,
        "sent" => 2,
        "send_state_unknown" => 3,
        _ => 1,
    }
}

#[derive(Deserialize)]
struct BatchQuery {
    #[serde(default)]
    summary: bool,
    #[serde(default)]
    progress: bool,
}

#[derive(Deserialize)]
struct BatchSubmitRequest {
    manifest: Value,
    #[serde(default)]
    max_parallel: Option<usize>,
    #[serde(default)]
    base_ref: Option<String>,
    #[serde(default)]
    stop_on_error: Option<bool>,
    #[serde(default)]
    cdp_port: Option<u16>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    adaptive_parallelism: Option<bool>,
    #[serde(default)]
    origin: BatchOrigin,
    #[serde(default)]
    workspace_root: Option<PathBuf>,
    #[serde(default)]
    caller_task_id: Option<String>,
    #[serde(default)]
    depth: Option<u32>,
}

#[derive(Deserialize)]
struct BatchAdviceRequest {
    manifest: Value,
    #[serde(default)]
    max_parallel: Option<usize>,
    #[serde(default)]
    base_ref: Option<String>,
    #[serde(default)]
    workspace_root: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchCancelRequest {
    #[serde(default)]
    abort_inflight: bool,
    #[serde(default)]
    cancelled_by: Option<BatchOrigin>,
}

#[derive(Deserialize)]
struct BatchWaitQuery {
    #[serde(default)]
    after_token: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    wake_on: Option<String>,
}

fn batch_readiness_for_response(mut checkpoint: BatchCheckpoint) -> BatchCheckpoint {
    if let Some(readiness) = checkpoint.merge_readiness.as_mut() {
        gemlatch::delegate::merge::invalidate_stale_targets(
            readiness,
            checkpoint.workspace_root.as_deref(),
            &checkpoint.items,
        );
    }
    checkpoint
}

fn batch_terminal_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "partial" | "failed" | "aborted" | "cancelled"
    )
}

fn batch_item_wakes_terminal(status: &str) -> bool {
    matches!(
        status,
        "completed"
            | "failed"
            | "needs_human"
            | "needs_input"
            | "timed_out"
            | "cancelled"
            | "skipped"
            | "rate_limited"
            | "completed_unreported"
            | "paused"
    )
}

fn spawn_batch_scheduler(
    batch_id: &str,
    gateway_port: u16,
    cdp_port: u16,
    ignore_approval_cards: bool,
    log_path: &std::path::Path,
) -> std::io::Result<std::process::Child> {
    use std::process::{Command, Stdio};

    let log_file = std::fs::File::create(log_path)?;
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args([
            "delegate-batch",
            "--resume",
            batch_id,
            "--port",
            &gateway_port.to_string(),
            "--cdp-port",
            &cdp_port.to_string(),
            "--max-stdout-bytes",
            "65536",
            "--format",
            "json",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log_file));
    if ignore_approval_cards {
        command.arg("--ignore-approval-cards");
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;

        command.creation_flags(CREATE_NO_WINDOW);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
    }
    command.env_remove("GEMLATCH_CONTEXT_FILES_BYTES");
    command.env_remove("GEMLATCH_CARGO_TARGET_POOL_SIZE");
    command.env_remove("GEMLATCH_VERIFICATION_CACHE");
    command.env_remove("GEMLATCH_VERIFICATION_CACHE_DIR");
    command.spawn()
}

pub(super) async fn monitor_batch_scheduler(
    mut child: std::process::Child,
    runtime: Arc<RuntimeState>,
    batch_id: String,
    log_path: std::path::PathBuf,
) {
    let wait_result = tokio::task::spawn_blocking(move || child.wait()).await;
    let reason = match wait_result {
        Ok(Ok(status)) if status.success() => {
            "scheduler exited before completing the batch".to_owned()
        }
        Ok(Ok(status)) => format!("scheduler exited with {status}"),
        Ok(Err(error)) => format!("failed to wait for scheduler: {error}"),
        Err(error) => format!("scheduler wait task failed: {error}"),
    };
    let _update = runtime.batch_update.lock().await;
    let Ok(Some(mut checkpoint)) = runtime.batch_progress(&batch_id) else {
        return;
    };
    if !matches!(checkpoint.status.as_str(), "queued" | "running") {
        return;
    }
    checkpoint.status = "failed".into();
    checkpoint.paused_reason = Some(format!(
        "{reason}; scheduler stderr: {}",
        log_path.display()
    ));
    checkpoint.updated_at = gemlatch::clock::Utc::now().to_rfc3339();
    checkpoint.revision = checkpoint.revision.saturating_add(1);
    let _ = runtime.set_batch_checkpoint(&checkpoint);
}

async fn launch_batch_scheduler(
    state: &LocalAppState,
    runtime: Arc<RuntimeState>,
    batch_id: &str,
    cdp_port: u16,
) -> HttpResult<()> {
    if !state
        .batch_scheduler_launches
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(batch_id.to_owned())
    {
        return Ok(());
    }
    let log_path = runtime
        .batch_scheduler_log_path(batch_id)
        .map_err(internal)?;
    let child = match spawn_batch_scheduler(
        batch_id,
        state.port,
        cdp_port,
        state.manager.ignore_approval_cards,
        &log_path,
    ) {
        Ok(child) => child,
        Err(spawn_error) => {
            state
                .batch_scheduler_launches
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(batch_id);
            if let Ok(Some(mut failed)) = runtime.batch_progress(batch_id) {
                failed.status = "failed".into();
                failed.paused_reason = Some("scheduler_spawn_failed".into());
                failed.updated_at = gemlatch::clock::Utc::now().to_rfc3339();
                failed.revision = failed.revision.saturating_add(1);
                let _ = runtime.set_batch_checkpoint(&failed);
            }
            return Err(error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "batch_scheduler_spawn_failed",
                spawn_error,
            ));
        }
    };
    let monitor_runtime = runtime.clone();
    let monitor_batch_id = batch_id.to_owned();
    let scheduler_launches = state.batch_scheduler_launches.clone();
    let monitor_key = monitor_batch_id.clone();
    tokio::spawn(async move {
        monitor_batch_scheduler(child, monitor_runtime, monitor_batch_id, log_path).await;
        scheduler_launches
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&monitor_key);
    });
    Ok(())
}

fn valid_batch_token(token: &str) -> bool {
    token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn terminal_lane_index_matches(task_index: Option<usize>, checkpoint_index: usize) -> bool {
    task_index == Some(checkpoint_index)
}

fn incomplete_delivery(report:&DelegateReport)->bool{
    report.status==TaskStatus::Completed&&report.exit_code==EXIT_LOCAL_ERROR&&report.exit_reason=="delivery_incomplete"&&
        report.action_required.as_deref()==Some("Delivery incomplete. Inspect preservation_error and the retained worktree before recovery.")&&
        report.isolation.as_ref().is_some_and(|v|v.artifact_status.as_deref()==Some("worktree_retained")&&v.retained_worktree.is_some()&&v.preservation_error.is_some())
}
fn archive_incomplete_delivery(runtime:&RuntimeState,lease:&Lease)->std::io::Result<()>{
    use std::io::Write;
    use sha2::{Digest,Sha256};
    let dir=gemlatch::runtime_state::make_directory(&runtime.reports().join("recovery").join(&lease.task_id))?;
    let marker=dir.join("delivery-incomplete-evidence.json");
    let read=|p:&Path|gemlatch::budgets::read_file(p,gemlatch::budgets::REPORT_BYTES);
    let hash=|b:&[u8]|Sha256::digest(b).iter().map(|x|format!("{x:02x}")).collect::<String>();
    let save=|path:&Path,bytes:&[u8]|->std::io::Result<()>{
        if path.exists(){if read(path)?==bytes{return Ok(());}return Err(std::io::Error::other("incomplete delivery archive conflict"));}
        let mut tmp=tempfile::NamedTempFile::new_in(&dir)?;
        tmp.write_all(bytes)?;tmp.as_file().sync_all()?;tmp.persist_noclobber(path).map_err(|e|e.error)?;Ok(())
    };
    let full_archive=dir.join("delivery-incomplete-full.json");
    let compact_archive=dir.join("delivery-incomplete-compact.json");
    if marker.exists(){
        let v:Value=serde_json::from_slice(&read(&marker)?)?;
        if v["lease"]["task_id"]!=lease.task_id||v["full_sha256"]!=hash(&read(&full_archive)?)||v["compact_sha256"]!=hash(&read(&compact_archive)?){
            return Err(std::io::Error::other("incomplete delivery archive identity or hash mismatch"));
        }
        return Ok(());
    }
    let full=read(&runtime.full_report_path(&lease.task_id)?)?;
    let compact=read(&runtime.reports().join(format!("{}.compact.json",lease.task_id)))?;
    let original:DelegateReport=serde_json::from_slice(&full)?;
    let original_compact:DelegateReport=serde_json::from_slice(&compact)?;
    if original.task_id!=lease.task_id||original_compact.task_id!=lease.task_id||!incomplete_delivery(&original)||!incomplete_delivery(&original_compact){
        return Err(std::io::Error::other("original incomplete delivery report identity mismatch"));
    }
    save(&full_archive,&full)?;save(&compact_archive,&compact)?;
    save(&marker,&serde_json::to_vec(&json!({"lease":lease,"full_sha256":hash(&full),"compact_sha256":hash(&compact)}))?)
}

fn terminal_lane_tuple(status: TaskStatus, code: i32, reason: &str, checkpoint_status: &str) -> bool {
    matches!((status, code, reason, checkpoint_status),
        (TaskStatus::Completed, 0, "completed", "completed")
        | (TaskStatus::TimedOut, 5, "timed_out", "timed_out")
        | (TaskStatus::Failed, 10, "gateway_unreachable", "gateway_unreachable")
        | (TaskStatus::Failed, 12, "cdp_unavailable", "cdp_unavailable"))
}
fn terminal_lane_report_phase(code: i32, phase: Option<&str>) -> bool {
    if code == 12 { phase == Some("sent") } else { phase.is_none_or(|p| p == "sent") }
}
#[cfg(test)]
#[test]
fn terminal_lane_tuple_never_accepts_uncertain_or_human_state() {
    assert!(terminal_lane_index_matches(Some(1),1));
    assert!(!terminal_lane_index_matches(Some(0),1));
    assert!(!terminal_lane_index_matches(None,1));
    assert!(terminal_lane_tuple(TaskStatus::Completed, 0, "completed", "completed"));
    assert!(terminal_lane_tuple(TaskStatus::TimedOut, 5, "timed_out", "timed_out"));
    assert!(terminal_lane_tuple(TaskStatus::Failed, 10, "gateway_unreachable", "gateway_unreachable"));
    assert!(terminal_lane_tuple(TaskStatus::Failed, 12, "cdp_unavailable", "cdp_unavailable"));
    assert!(!terminal_lane_tuple(TaskStatus::Failed, 12, "cdp_unavailable", "send_state_unknown"));
    assert!(terminal_lane_report_phase(12, Some("sent")));
    for phase in [None, Some("not_sent"), Some("sending"), Some("send_state_unknown")] {
        assert!(!terminal_lane_report_phase(12, phase));
    }
    for (state,code,reason) in [(TaskStatus::NeedsHuman,12,"needs_human"),(TaskStatus::NeedsInput,3,"needs_input"),
        (TaskStatus::RateLimited,9,"rate_limited"),(TaskStatus::Failed,10,"finalization_unconfirmed"),
        (TaskStatus::Running,0,"completed")] {
        assert!(!terminal_lane_tuple(state,code,reason,reason));
    }
    assert!(!terminal_lane_tuple(TaskStatus::Completed,0,"completed","timed_out"));
}
fn terminal_lane_evidence(manager: &WorkspaceManager, id: &str) -> HttpResult<Value> {
    terminal_lane_evidence_for(manager,id,false)
}
fn unsent_gate_lane_tuple(status:TaskStatus,code:i32,reason:&str,checkpoint_status:&str,phase:Option<&str>)->bool{
    status==TaskStatus::Failed&&code==13&&reason=="gate_mismatch"&&checkpoint_status=="gate_mismatch"&&phase==Some("not_sent")
}
fn terminal_lane_evidence_for(manager: &WorkspaceManager, id: &str, unsent_gate:bool) -> HttpResult<Value> {
    use sha2::{Digest, Sha256};
    let conflict = || workspace_conflict("terminal lane evidence incomplete");
    let runtime = manager.runtime()?;
    let tools = manager.current_tools();
    let bus = tools.task_bus().ok_or_else(conflict)?;
    let snapshot = bus.get_task(id).map_err(|_| conflict())?;
    if snapshot.task.task_id != id || !snapshot.task.managed ||
        snapshot.mcp_heartbeat.in_flight_calls != 0 || snapshot.mcp_heartbeat.acceptance_in_flight != 0 ||
        runtime.lease_for(id).map_err(internal)?.is_some() ||
        (unsent_gate&&(snapshot.task.error_code.as_deref()!=Some("gate_mismatch")||snapshot.task.claimed_at.is_some()||snapshot.mcp_heartbeat.total_calls_for_task!=0||snapshot.mcp_heartbeat.completed_calls!=0)) {
        return Err(conflict());
    }
    let batch_id = snapshot.task.batch_id.as_deref().ok_or_else(conflict)?;
    let cp = runtime.batch_progress(batch_id).map_err(internal)?.ok_or_else(conflict)?;
    if cp.batch_id != batch_id || cp.origin != BatchOrigin::LocalHost ||
        !matches!(cp.status.as_str(), "paused" | "completed" | "partial" | "failed" | "cancelled" | "aborted") ||
        cp.scheduler_pid.is_none_or(|pid| worker_may_be_alive(pid, cp.scheduler_identity.as_deref())) {
        return Err(conflict());
    }
    let mut hits = cp.items.iter().filter(|item| item.task_id.as_deref() == Some(id));
    let item = hits.next().ok_or_else(conflict)?;
    let expected_phase=if unsent_gate{"not_sent"}else{"sent"};
    if hits.next().is_some() || !terminal_lane_index_matches(snapshot.task.batch_index,item.index) || item.send_phase != expected_phase || item.retained_worktree.is_some() ||
        item.worker_pid.is_none_or(|pid| worker_may_be_alive(pid, item.process_identity.as_deref())) {
        return Err(conflict());
    }
    let report = runtime.completed_report(id).map_err(internal)?.ok_or_else(conflict)?;
    let path = runtime.full_report_path(id).map_err(internal)?;
    let canonical = std::fs::canonicalize(&path).map_err(internal)?;
    let canonical_same = |p: Option<&str>| p.and_then(|s| std::fs::canonicalize(s).ok()).as_ref() == Some(&canonical);
    if !canonical_same(item.report_path.as_deref()) || !canonical_same(report.report_path.as_deref()) ||
        !std::fs::symlink_metadata(&path).map_err(internal)?.file_type().is_file() {
        return Err(conflict());
    }
    let bytes = gemlatch::budgets::read_file(&path, gemlatch::budgets::REPORT_BYTES).map_err(internal)?;
    let full: DelegateReport = serde_json::from_slice(&bytes).map_err(internal)?;
    let report_matches = |r: &DelegateReport| r.task_id == id && r.status == snapshot.task.status &&
        Some(r.exit_code) == item.exit_code && item.exit_reason.as_deref() == Some(r.exit_reason.as_str()) &&
        (if unsent_gate{
            unsent_gate_lane_tuple(r.status,r.exit_code,&r.exit_reason,&item.status,r.send_phase.as_deref())&&r.mcp_tool_calls==0&&r.changed_files.is_empty()
        }else{terminal_lane_tuple(r.status,r.exit_code,&r.exit_reason,&item.status)&&terminal_lane_report_phase(r.exit_code,r.send_phase.as_deref())&&
            (r.exit_code!=12||(snapshot.task.error_code.as_deref()==Some("cdp_unavailable")&&snapshot.task.claimed_at.is_some()&&r.mcp_tool_calls>0))}) &&
        r.action_required.is_none() && r.report_copy_pending_since.is_none() && r.report_copy_error.is_none() &&
        r.isolation.as_ref().is_none_or(|v| v.retained_worktree.is_none()) &&
        canonical_same(r.report_path.as_deref());
    if !report_matches(&report) || !report_matches(&full) ||
        full.chat_url != report.chat_url || full.target_id != report.target_id || full.send_phase != report.send_phase ||
        (full.exit_code==12&&full.mcp_tool_calls!=report.mcp_tool_calls) {
        return Err(conflict());
    }
    Ok(json!({"task_id":id,"batch_id":batch_id,"revision":cp.revision,"checkpoint_token":RuntimeState::batch_state_token(&cp),
        "batch_index":item.index,"status":full.status,"exit_code":full.exit_code,"exit_reason":full.exit_reason,
        "target_id":item.target_id,"report_path":canonical,"report_sha256":Sha256::digest(&bytes).iter().map(|x|format!("{x:02x}")).collect::<String>(),
        "lease_absent":true}))
}

fn recovered_finish_lane_evidence(manager:&WorkspaceManager,id:&str)->HttpResult<Value>{
    let runtime=manager.runtime()?;
    let tools=manager.current_tools();
    let conflict=||workspace_conflict("recovered finish lane proof incomplete");
    let bus=tools.task_bus().ok_or_else(conflict)?;
    let snapshot=bus.get_task(id).map_err(|_|conflict())?;
    let batch=snapshot.task.batch_id.as_deref().ok_or_else(conflict)?;
    let cp=runtime.batch_progress(batch).map_err(internal)?.ok_or_else(conflict)?;
    let item=cp.items.iter().find(|i|i.task_id.as_deref()==Some(id)).ok_or_else(conflict)?;
    let v=super::unconfirmed_finish::verify(runtime,&cp,item,&snapshot).map_err(workspace_conflict)?;
    Ok(json!({"task_id":id,"batch_id":batch,"batch_index":item.index,"checkpoint_token":RuntimeState::batch_state_token(&cp),
        "revision":cp.revision,"target_id":item.target_id,"report_path":v.report_path,"report_sha256":v.report_sha256,
        "archive_sha256":v.archive_sha256,"raw_sha256":v.raw_sha256,"chat_url":v.report.chat_url}))
}

pub(super) fn routes() -> Router<LocalAppState> {
    Router::new()
        .route(
            "/local/models/cooldowns",
            get(|State(state): State<LocalAppState>| async move {
                state
                    .manager
                    .runtime()?
                    .cooldowns()
                    .map(Json)
                    .map_err(internal)
            })
            .post(
                |State(state): State<LocalAppState>, Json(req): Json<CooldownRequest>| async move {
                    let model = state
                        .manager
                        .current_tools()
                        .redactor()
                        .redact(TextKind::Source, &req.model);
                    state
                        .manager
                        .runtime()?
                        .record_cooldown(&model, req.retry_after_sec)
                        .map_err(internal)?;
                    Ok::<_, HttpError>(Json(json!({"recorded": true})))
                },
            ),
        )
        .route(
            "/local/tasks/{id}/unsent-gate-lane-evidence",
            get(|State(state): State<LocalAppState>, AxumPath(id): AxumPath<String>| async move {
                let _switch = state.manager.switch_lock.lock().await;
                terminal_lane_evidence_for(&state.manager,&id,true).map(Json)
            }),
        )
        .route(
            "/local/tasks/{id}/recovered-finish-lane-evidence",
            get(|State(state): State<LocalAppState>, AxumPath(id): AxumPath<String>| async move {
                let _switch=state.manager.switch_lock.lock().await;
                recovered_finish_lane_evidence(&state.manager,&id).map(Json)
            }),
        )
        .route(
            "/local/tasks/{id}/terminal-lane-evidence",
            get(|State(state): State<LocalAppState>, AxumPath(id): AxumPath<String>| async move {
                let _switch = state.manager.switch_lock.lock().await;
                terminal_lane_evidence(&state.manager, &id).map(Json)
            }),
        )
        .route(
            "/local/tasks/{id}/worker",
            post(
                |State(state): State<LocalAppState>,
                 AxumPath(id): AxumPath<String>,
                 Json(req): Json<WorkerRequest>| async move {
                    if let Some(heartbeat)=state.manager.refresh_worker_state(&id,req.pid,true)?{
                        return Ok(Json(heartbeat));
                    }
                    let _switch=state.manager.switch_lock.lock().await;
                    state.manager.refresh_worker_state(&id,req.pid,false)?.map(Json).ok_or_else(||workspace_conflict("worker registration not confirmed"))
                },
            ),
        )
        .route(
            "/local/tasks/{id}/recover",
            post(
                |State(state): State<LocalAppState>, AxumPath(id): AxumPath<String>| async move {
                    let _switch = state.manager.switch_lock.lock().await;
                    let runtime = state.manager.runtime()?;
                    if runtime.task_finalization_in_progress(&id){return Err(workspace_conflict("task already finalizing; wait for its durable receipt"));}
                    let lease = runtime
                        .lease_for(&id)
                        .map_err(internal)?
                        .ok_or_else(|| workspace_conflict("no retained lease for this task"))?;
                    let identity = runtime
                        .worker_health_for(&id)
                        .map_err(internal)?
                        .and_then(|h| h.process_identity);
                    if lease
                        .worker_pid
                        .is_some_and(|pid| worker_may_be_alive(pid, identity.as_deref()))
                    {
                        return Err(workspace_conflict(
                            "recorded worker must exit before recovery",
                        ));
                    }
                    if state
                        .manager
                        .current_tools()
                        .task_bus()
                        .is_some_and(|b| b.in_flight_calls_for_task(&id) != 0)
                    {
                        return Err(workspace_conflict(
                            "wait for in-flight calls to exit before recovery",
                        ));
                    }
                    let _finalizer=runtime.try_begin_task_finalization(&id).map_err(internal)?
                        .ok_or_else(||workspace_conflict("task already finalizing; wait for its durable receipt"))?;
                    if let Some(saved) = runtime.completed_report(&id).map_err(internal)? {
                        state.manager.finish(&lease, saved).await.map(Json)
                    } else {
                        state.manager.recover(&lease).await?;
                        let report = runtime
                            .completed_report(&id)
                            .map_err(internal)?
                            .ok_or_else(|| internal("recovery has no task report"))?;
                        Ok(Json(report))
                    }
                },
            ),
        )
        .route(
            "/local/tasks/{id}/report-copy",
            post(
                |State(state): State<LocalAppState>,
                 AxumPath(id): AxumPath<String>,
                 Json(result): Json<CopyResult>| async move {
                    let _switch = state.manager.switch_lock.lock().await;
                    let runtime = state.manager.runtime()?;
                    let mut report = runtime
                        .completed_report(&id)
                        .map_err(internal)?
                        .ok_or_else(|| workspace_conflict("no completed report"))?;
                    if report.report_copy_pending_since.take().is_some() {
                        report.report_copy_error = result.error.map(|reason| {
                            state.manager.current_tools().redactor().redact(
                                TextKind::Source,
                                &gemlatch::guard::truncate_utf8(&reason, 1024, "..."),
                            )
                        });
                        let path = runtime.full_report_path(&id).map_err(internal)?;
                        gemlatch::delegate::save_report_copy_result(
                            &path,
                            &path,
                            report.report_copy_error.clone(),
                        )
                        .map_err(internal)?;
                        report = runtime.set_completed_report(&report).map_err(internal)?;
                    }
                    Ok::<_, HttpError>(Json(report))
                },
            ),
        )
        .route(
            "/local/tasks/{id}/finish",
            post(
                |State(state): State<LocalAppState>,
                 AxumPath(id): AxumPath<String>,
                 Json(report): Json<DelegateReport>| async move {
                    state.manager.finish_request(id,report).await.map(Json)
                },
            ),
        )
        .route(
            "/local/batches:advice",
            post(
                |State(state): State<LocalAppState>, Json(request): Json<BatchAdviceRequest>| async move {
                    let runtime = state.manager.runtime()?.clone();
                    let current_tools = state.manager.current_tools();
                    let root = current_tools.root().to_path_buf();
                    let BatchAdviceRequest {
                        manifest,
                        max_parallel,
                        base_ref,
                        workspace_root,
                    } = request;
                    let manifest: BatchManifest =
                        serde_json::from_value(manifest).map_err(|err| {
                            error(
                                StatusCode::BAD_REQUEST,
                                "invalid_batch_manifest",
                                format!("invalid batch manifest: {err}"),
                            )
                        })?;
                    state.manager.validate_batch_roots(
                        &root,
                        &manifest,
                        workspace_root.as_deref(),
                    )?;
                    let prepare_root = root.clone();
                    let workspace_override = workspace_root.clone();
                    let prepared = tokio::task::spawn_blocking(move || {
                        prepare_batch_submission(
                            manifest,
                            max_parallel,
                            base_ref.as_deref(),
                            false,
                            &prepare_root,
                            workspace_override.as_deref(),
                            true,
                        )
                    })
                    .await
                    .map_err(internal)?
                    .map_err(|message| {
                        error(
                            StatusCode::BAD_REQUEST,
                            "invalid_batch_manifest",
                            message,
                        )
                    })?;
                    validate_batch_acceptance(&current_tools, &prepared.manifest)?;
                    let policy = efficiency::adaptive_policy(&runtime, state.manager.max_global_workers);
                    let cooldowns = runtime.cooldowns().map_err(internal)?;
                    let advice = advise(
                        &prepared.manifest,
                        max_parallel,
                        &cooldowns,
                        &policy,
                    )
                    .map_err(|message| {
                        error(
                            StatusCode::BAD_REQUEST,
                            "invalid_batch_manifest",
                            message,
                        )
                    })?;
                    Ok::<_, HttpError>(Json(advice))
                },
            ),
        )
        .route(
            "/local/batches:submit",
            post(
                |State(state): State<LocalAppState>,
                 Json(request): Json<BatchSubmitRequest>| async move {
                    if state.jobs.as_ref().is_some_and(|jobs| !jobs.permits_batch(request.manifest.get("batch_id").and_then(Value::as_str))) {return Err(workspace_conflict("Managed Lead owns this gateway; legacy batch submission is blocked until the job finishes"));}
                    let runtime = state.manager.runtime()?.clone();
                    let current_tools = state.manager.current_tools();
                    let root = current_tools.root().to_path_buf();
                    let manifest_depth = request
                        .manifest
                        .as_object()
                        .and_then(|obj| obj.get("depth"))
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    if request.depth.unwrap_or(0) >= 1 || manifest_depth >= 1 {
                        return Err(error(
                            StatusCode::FORBIDDEN,
                            "recursion_depth_exceeded",
                            "nested batch submission is forbidden (depth >= 1)",
                        ));
                    }
                    let mut candidate_callers: Vec<&str> = Vec::new();
                    if let Some(caller_id) = request
                        .caller_task_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        candidate_callers.push(caller_id);
                    }
                    if let Some(obj) = request.manifest.as_object() {
                        if let Some(caller_id) = obj
                            .get("caller_task_id")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            candidate_callers.push(caller_id);
                        }
                        if let Some(task_id) = obj
                            .get("task_id")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            candidate_callers.push(task_id);
                        }
                    }
                    if !candidate_callers.is_empty() {
                        let active_ids = current_tools
                            .task_bus()
                            .map(|bus| bus.active_task_ids())
                            .unwrap_or_default();
                        let task_tools_guard =
                            state.manager.task_tools.read().expect("task_tools lock");
                        for caller_id in candidate_callers {
                            if active_ids.iter().any(|id| id == caller_id)
                                || task_tools_guard.contains_key(caller_id)
                            {
                                return Err(error(
                                    StatusCode::FORBIDDEN,
                                    "worker_recursion_blocked",
                                    format!(
                                        "active worker task '{caller_id}' cannot submit nested batches"
                                    ),
                                ));
                            }
                        }
                    }
                    let fixed_width = state.jobs.as_ref()
                        .and_then(|jobs| jobs.fixed_width(&request.manifest, request.max_parallel));
                    let mut manifest: BatchManifest = serde_json::from_value(request.manifest)
                        .map_err(|err| {
                            error(
                                StatusCode::BAD_REQUEST,
                                "invalid_batch_manifest",
                                format!("invalid batch manifest: {err}"),
                            )
                        })?;
                    let top_level_root = state.manager.validate_batch_roots(
                        &root,
                        &manifest,
                        request.workspace_root.as_deref(),
                    )?;
                    let idempotency_key_hash = request.idempotency_key.as_deref().map(|key| {
                        let key = key.trim();
                        if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
                            Err(error(StatusCode::BAD_REQUEST, "invalid_idempotency_key", "idempotency_key must contain 1..=256 non-control characters"))
                        } else {
                            use sha2::{Digest, Sha256};
                            Ok(Sha256::digest(key.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect::<String>())
                        }
                    }).transpose()?;
                    if let Some(key_hash) = &idempotency_key_hash
                        && manifest.batch_id.as_deref().map(str::trim).filter(|id| !id.is_empty()).is_none()
                    {
                        manifest.batch_id = Some(format!("batch_idem_{}", &key_hash[..24]));
                    }
                    let idempotency = if let Some(key_hash) = idempotency_key_hash {
                            let mut request_identity = json!({
                                "manifest": &manifest,
                                "max_parallel": request.max_parallel,
                                "base_ref": &request.base_ref,
                                "stop_on_error": request.stop_on_error,
                                "cdp_port": request.cdp_port,
                                "workspace_root": strip_verbatim_prefix(&top_level_root),
                            });
                            if request.adaptive_parallelism.unwrap_or(false) {
                                request_identity["adaptive_parallelism"] = true.into();
                            }
                            let request_hash = serde_json::to_vec(&request_identity).map(|bytes| {
                                use sha2::{Digest, Sha256};
                                Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect::<String>()
                            })
                                .map_err(internal)?;
                            Some((key_hash, request_hash))
                    } else {
                        None
                    };
                    let ws_override = request.workspace_root.clone();
                    let prepared = tokio::task::spawn_blocking(move || {
                        prepare_batch_submission(
                            manifest,
                            request.max_parallel,
                            request.base_ref.as_deref(),
                            request.stop_on_error.unwrap_or(false),
                            &root,
                            ws_override.as_deref(),
                            true,
                        )
                    })
                    .await
                    .map_err(internal)?
                    .map_err(|message| {
                        error(
                            StatusCode::BAD_REQUEST,
                            "invalid_batch_manifest",
                            message,
                        )
                    })?;
                    validate_batch_acceptance(&current_tools, &prepared.manifest)?;
                    let update = runtime.batch_update.lock().await;
                    if let Some((key_hash, request_hash)) = &idempotency
                        && let Some(record) =
                            runtime.batch_idempotency_record(key_hash).map_err(internal)?
                    {
                        if record.request_hash != *request_hash {
                            return Err(workspace_conflict("idempotency_key was already used with a different batch request"));
                        }
                        if let Some(checkpoint) = runtime
                            .batch_progress(&record.batch_id)
                            .map_err(internal)?
                        {
                            let checkpoint_path = runtime
                                .batch_checkpoint_path(&record.batch_id)
                                .map_err(internal)?;
                            let token = RuntimeState::batch_state_token(&checkpoint);
                            let needs_scheduler =
                                checkpoint.status == "queued"
                                    && checkpoint.scheduler_pid.is_none()
                                    && !state
                                        .batch_scheduler_launches
                                        .lock()
                                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                                        .contains(&record.batch_id);
                            if needs_scheduler {
                                launch_batch_scheduler(
                                    &state,
                                    runtime.clone(),
                                    &record.batch_id,
                                    request.cdp_port.unwrap_or(9222),
                                )
                                .await?;
                            }
                            drop(update);
                            return Ok(Json(json!({
                                "batch_id": checkpoint.batch_id,
                                "status": checkpoint.status,
                                "origin": checkpoint.origin,
                                "max_parallel": checkpoint.max_parallel,
                                "revision": checkpoint.revision,
                                "checkpoint_path": strip_verbatim_prefix(checkpoint_path),
                                "token": token.clone(),
                                "next_token": token,
                                "idempotent_replay": true,
                            })));
                        }
                    }
                    let mut checkpoint = prepared.checkpoint;
                    checkpoint.origin = request.origin;
                    let redactions = if let Some(manifest) = checkpoint.manifest_json.as_mut() {
                        state.manager.current_tools().redactor().redact_value(manifest)
                    } else { 0 };
                    if redactions == 0 && let Some(existing) = efficiency::active_duplicate(&runtime, &checkpoint).map_err(internal)? {
                        if let Some((key_hash, request_hash)) = &idempotency {
                            runtime.set_batch_idempotency_record(key_hash, &gemlatch::runtime_state::BatchIdempotencyRecord {
                                request_hash: request_hash.clone(), batch_id: existing.batch_id.clone(),
                                created_at: gemlatch::clock::Utc::now().to_rfc3339(),
                            }).map_err(internal)?;
                        }
                        let token = RuntimeState::batch_state_token(&existing);
                        let checkpoint_path = runtime.batch_checkpoint_path(&existing.batch_id).map_err(internal)?;
                        drop(update);
                        return Ok(Json(json!({"batch_id":existing.batch_id,"status":existing.status,"origin":existing.origin,
                            "max_parallel":existing.max_parallel,"revision":existing.revision,"checkpoint_path":strip_verbatim_prefix(checkpoint_path),
                            "token":token.clone(),"next_token":token,"idempotent_replay":true,"semantic_duplicate":true})));
                    }
                    let requested_parallel = checkpoint.max_parallel;
                    let adaptive_applied = request.adaptive_parallelism.unwrap_or(false);
                    checkpoint.adaptive_parallelism = adaptive_applied;
                    if adaptive_applied {
                        let cooldowns = runtime.cooldowns().map_err(internal)?;
                        let policy = match fixed_width {
                            Some(width) => AdvicePolicy::fixed_lanes(width.min(state.manager.max_global_workers)),
                            None => efficiency::adaptive_policy(&runtime, state.manager.max_global_workers),
                        };
                        let advice = advise(&prepared.manifest, Some(requested_parallel), &cooldowns, &policy)
                            .map_err(|msg| error(StatusCode::BAD_REQUEST, "invalid_batch_manifest", msg))?;
                        if advice.recommended_max_parallel == 0 || !advice.blocked_tasks.is_empty() {
                            return Err(error(StatusCode::TOO_MANY_REQUESTS, "model_cooldown",
                                format!("Adaptive scheduler paused before dispatch; model cooldown applies to {} task(s). Respect provider cooldown and retry the original request later.", advice.blocked_tasks.len())));
                        }
                        checkpoint.max_parallel = advice.recommended_max_parallel.min(requested_parallel).max(1);
                    }
                    runtime
                        .prepare_batch_manifest(&mut checkpoint)
                        .map_err(internal)?;
                    checkpoint.revision = 1;
                    if let Some(existing) = runtime
                        .batch_progress(&prepared.batch_id)
                        .map_err(internal)?
                    {
                        if let Some((key_hash, request_hash)) = &idempotency {
                            if existing.manifest_hash != checkpoint.manifest_hash {
                                return Err(workspace_conflict(
                                    "idempotency key resolves to an existing batch with different content",
                                ));
                            }
                            runtime
                                .set_batch_idempotency_record(
                                    key_hash,
                                    &gemlatch::runtime_state::BatchIdempotencyRecord {
                                        request_hash: request_hash.clone(),
                                        batch_id: existing.batch_id.clone(),
                                        created_at: gemlatch::clock::Utc::now().to_rfc3339(),
                                    },
                                )
                                .map_err(internal)?;
                            let checkpoint_path = runtime
                                .batch_checkpoint_path(&existing.batch_id)
                                .map_err(internal)?;
                            let token = RuntimeState::batch_state_token(&existing);
                            let needs_scheduler =
                                existing.status == "queued"
                                    && existing.scheduler_pid.is_none()
                                    && !state
                                        .batch_scheduler_launches
                                        .lock()
                                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                                        .contains(&existing.batch_id);
                            if needs_scheduler {
                                launch_batch_scheduler(
                                    &state,
                                    runtime.clone(),
                                    &existing.batch_id,
                                    request.cdp_port.unwrap_or(9222),
                                )
                                .await?;
                            }
                            drop(update);
                            return Ok(Json(json!({
                                "batch_id": existing.batch_id,
                                "status": existing.status,
                                "origin": existing.origin,
                                "max_parallel": existing.max_parallel,
                                "revision": existing.revision,
                                "checkpoint_path": strip_verbatim_prefix(checkpoint_path),
                                "token": token.clone(),
                                "next_token": token,
                                "idempotent_replay": true,
                            })));
                        }
                        return Err(workspace_conflict(format!(
                            "batch '{}' already exists",
                            prepared.batch_id
                        )));
                    }
                    let checkpoint_path = runtime
                        .set_batch_checkpoint(&checkpoint)
                        .map_err(internal)?;
                    if let Some((key_hash, request_hash)) = &idempotency {
                        runtime.set_batch_idempotency_record(key_hash, &gemlatch::runtime_state::BatchIdempotencyRecord {
                            request_hash: request_hash.clone(),
                            batch_id: checkpoint.batch_id.clone(),
                            created_at: gemlatch::clock::Utc::now().to_rfc3339(),
                        }).map_err(internal)?;
                    }
                    let batch_id = checkpoint.batch_id.clone();
                    let cdp_port = request.cdp_port.unwrap_or(9222);
                    launch_batch_scheduler(&state, runtime.clone(), &batch_id, cdp_port).await?;
                    drop(update);
                    let token = RuntimeState::batch_state_token(&checkpoint);
                    Ok::<_, HttpError>(Json(json!({
                        "batch_id": batch_id,
                        "status": "queued",
                        "origin": checkpoint.origin,
                        "max_parallel": checkpoint.max_parallel,
                        "revision": checkpoint.revision,
                        "checkpoint_path": strip_verbatim_prefix(checkpoint_path),
                        "token": token.clone(),
                        "next_token": token,
                        "idempotent_replay": false,
                        "adaptive_parallelism": adaptive_applied,
                        "requested_max_parallel": requested_parallel,
                    })))
                },
            )
            .layer(DefaultBodyLimit::max(gemlatch::budgets::HTTP_BODY_BYTES)),
        )
        .route("/local/batches/{batch_id}/resume", post(resume::resume_batch))
        .route(
            "/local/batches/{batch_id}/wait",
            get(
                |State(state): State<LocalAppState>,
                 AxumPath(batch_id): AxumPath<String>,
                 Query(query): Query<BatchWaitQuery>| async move {
                    validate_batch_id(&batch_id)
                        .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_batch_id", e))?;
                    let after_token = query.after_token.filter(|token| !token.is_empty());
                    if after_token
                        .as_deref()
                        .is_some_and(|token| !valid_batch_token(token))
                    {
                        return Err(error(
                            StatusCode::BAD_REQUEST,
                            "invalid_wait_token",
                            "after_token must be a 64-digit state token returned by batch_status or batch_wait",
                        ));
                    }
                    let wake_on = query.wake_on.as_deref().unwrap_or("terminal");
                    if !matches!(wake_on, "terminal" | "any_change") {
                        return Err(error(
                            StatusCode::BAD_REQUEST,
                            "invalid_wake_on",
                            "wake_on must be 'terminal' or 'any_change'",
                        ));
                    }
                    let runtime = state.manager.runtime()?.clone();
                    let checkpoint_path = runtime.batch_checkpoint_path(&batch_id).map_err(internal)?;
                    let timeout =
                        Duration::from_millis(query.timeout_ms.unwrap_or(15_000).min(90_000));
                    let deadline = tokio::time::Instant::now() + timeout;
                    let mut changes = runtime.subscribe_batch_changes();
                    let mut observed = after_token.clone();
                    let mut subscription_closed = false;
                    loop {
                        let Some(checkpoint) =
                            runtime.batch_progress(&batch_id).map_err(internal)?
                        else {
                            return Err(error(
                                StatusCode::NOT_FOUND,
                                "batch_not_found",
                                format!("batch checkpoint '{batch_id}' not found"),
                            ));
                        };
                        let token = RuntimeState::batch_state_token(&checkpoint);
                        let terminal = batch_terminal_status(&checkpoint.status);
                        let attention = terminal || checkpoint.status == "paused";
                        let observed_change = observed
                            .as_deref()
                            .is_some_and(|previous| previous != token);
                        let (observed_items, observed_gap) = runtime
                            .batch_changed_items_since(&checkpoint, observed.as_deref())
                            .map_err(internal)?;
                        let changed_terminal = observed_items.iter().any(|index| {
                            checkpoint
                                .items
                                .get(*index)
                                .is_some_and(|item| batch_item_wakes_terminal(&item.status))
                        });
                        let resync_now = observed_gap && observed.is_some();
                        let should_return = attention
                            || resync_now
                            || if wake_on == "any_change" {
                                observed_change
                            } else {
                                changed_terminal
                            };
                        let remaining =
                            deadline.saturating_duration_since(tokio::time::Instant::now());
                        if should_return || remaining.is_zero() || subscription_closed {
                            let (changed_items, resync_required) = runtime
                                .batch_changed_items_since(&checkpoint, after_token.as_deref())
                                .map_err(internal)?;
                            let checkpoint = if checkpoint.merge_readiness.is_some() {
                                tokio::task::spawn_blocking(move || batch_readiness_for_response(checkpoint))
                                    .await
                                    .map_err(internal)?
                            } else {
                                checkpoint
                            };
                            return Ok::<_, HttpError>(Json(json!({
                                "checkpoint": checkpoint,
                                "token": token,
                                "changed_items": changed_items,
                                "resync_required": resync_required,
                                "timed_out": !should_return,
                                "wake_on": wake_on,
                                "checkpoint_path": strip_verbatim_prefix(&checkpoint_path),
                            })));
                        }
                        observed = Some(token);
                        subscription_closed =
                            !matches!(tokio::time::timeout(remaining, changes.changed()).await, Ok(Ok(())));
                    }
                },
            ),
        )
        .route(
            "/local/batches",
            get(|State(state): State<LocalAppState>, Query(query): Query<BatchQuery>| async move {
                let runtime = state.manager.runtime()?.clone();
                tokio::task::spawn_blocking(move || {
                    if query.summary {
                        Ok::<_, HttpError>(Json(runtime.list_batch_summaries().map_err(internal)?).into_response())
                    } else {
                        let bytes = runtime.batch_history_json().map_err(|err| {
                            if err.kind() == std::io::ErrorKind::InvalidData {
                                error(StatusCode::PAYLOAD_TOO_LARGE, "resource_limit", err)
                            } else {
                                internal(err)
                            }
                        })?;
                        Ok(([(axum::http::header::CONTENT_TYPE, "application/json")], bytes).into_response())
                    }
                }).await.map_err(internal)?
            }),
        )
        .route(
            "/local/batches/{batch_id}",
            get(
                |State(state): State<LocalAppState>, AxumPath(batch_id): AxumPath<String>, Query(query): Query<BatchQuery>| async move {
                    validate_batch_id(&batch_id)
                        .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_batch_id", e))?;
                    let runtime = state.manager.runtime()?.clone();
                    let batch_id_for_read = batch_id.clone();
                    let record = tokio::task::spawn_blocking(move || {
                        let checkpoint = if query.summary || query.progress {
                            runtime.batch_progress(&batch_id_for_read)
                        } else {
                            runtime.batch_checkpoint(&batch_id_for_read)
                        }.map_err(internal)?;
                        if query.summary {
                            Ok::<_, HttpError>(checkpoint)
                        } else {
                            Ok(checkpoint.map(batch_readiness_for_response))
                        }
                    }).await.map_err(internal)??;
                    match record {
                        Some(cp) if query.summary => Ok(Json(BatchSummary::from(cp)).into_response()),
                        Some(cp) => {
                            let body = gemlatch::budgets::encode_json(&cp, gemlatch::budgets::HTTP_BODY_BYTES)
                                .map_err(|_| error(StatusCode::PAYLOAD_TOO_LARGE, "resource_limit",
                                    "batch detail exceeds the response budget. Use task batch-status --summary"))?;
                            Ok(([(axum::http::header::CONTENT_TYPE, "application/json")], body).into_response())
                        }
                        None => Err(error(
                            StatusCode::NOT_FOUND,
                            "batch_not_found",
                            format!("batch checkpoint '{batch_id}' not found"),
                        )),
                    }
                },
            )
            .post(
                |State(state): State<LocalAppState>,
                 AxumPath(batch_id): AxumPath<String>,
                 Json(mut checkpoint): Json<BatchCheckpoint>| async move {
                    validate_batch_id(&batch_id)
                        .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_batch_id", e))?;
                    if checkpoint.manifest_external {
                        return Err(workspace_conflict("external manifest references are managed by the gateway"));
                    }
                    if checkpoint.batch_id != batch_id {
                        return Err(error(
                            StatusCode::BAD_REQUEST,
                            "invalid_batch_id",
                            "checkpoint batch_id does not match the URL",
                        ));
                    }
                    let runtime = state.manager.runtime()?;
                    let _update = runtime.batch_update.lock().await;
                    let current = state.manager.current_tools();
                    let redactor = current.redactor();
                    if let Some(manifest) = checkpoint.manifest_json.as_mut() {
                        redactor.redact_value(manifest);
                    }
                    if let Some(reason) = &mut checkpoint.paused_reason {
                        *reason = redactor.redact(TextKind::Source, reason);
                    }
                    for item in &mut checkpoint.items {
                        if let Some(summary) = &mut item.summary {
                            *summary = redactor.redact(TextKind::Source, summary);
                        }
                        if let Some(err) = &mut item.error {
                            *err = redactor.redact(TextKind::Source, err);
                        }
                    }
                    let supplied_manifest = checkpoint.manifest_json.is_some();
                    if let Some(existing) = runtime.batch_progress(&batch_id).map_err(internal)? {
                        let resuming = checkpoint.scheduler_id != existing.scheduler_id;
                        if checkpoint.items.len() != existing.items.len() || checkpoint.revision != existing.revision || (resuming && (
                            checkpoint.resume_history.len() != existing.resume_history.len() + 1
                            || existing.status == "cancelled"
                            || existing.scheduler_pid.is_some_and(|pid| worker_may_be_alive(pid, existing.scheduler_identity.as_deref()))
                        )) {
                            return Err(workspace_conflict("batch already exists, is active or changed. Use --resume with the latest checkpoint"));
                        }
                        if checkpoint.manifest_json.is_none() {
                            if checkpoint.manifest_hash != existing.manifest_hash {
                                return Err(workspace_conflict("batch manifest changed"));
                            }
                            checkpoint.manifest_external = existing.manifest_external;
                            checkpoint.manifest_json = existing.manifest_json;
                        }
                        checkpoint.origin = existing.origin;
                        if existing.status == "cancelled" {
                            checkpoint.status = "cancelled".into();
                            checkpoint.paused_reason = None;
                        }
                        for (incoming, prev) in
                            checkpoint.items.iter_mut().zip(existing.items.iter())
                        {
                            if incoming.id != prev.id {
                                return Err(workspace_conflict("batch task identity changed"));
                            }
                            if incoming.workspace_root.is_none() {
                                incoming.workspace_root = prev.workspace_root.clone();
                            }
                            if incoming.base_head.is_none() {
                                incoming.base_head = prev.base_head.clone();
                            }
                            if resuming {
                                continue;
                            }
                            if incoming.task_id.as_ref().zip(prev.task_id.as_ref()).is_some_and(|(incoming,prior)|incoming!=prior){
                                return Err(workspace_conflict("batch task admission identity changed"));
                            }
                            if incoming.task_id.is_none() && prev.task_id.is_some() {
                                incoming.task_id = prev.task_id.clone();
                                if incoming.target_id.is_none(){incoming.target_id = prev.target_id.clone();}
                            }
                            if incoming.isolation_branch.is_none(){incoming.isolation_branch=prev.isolation_branch.clone();}
                            if send_phase_rank(&prev.send_phase) > send_phase_rank(&incoming.send_phase) {
                                incoming.send_phase = prev.send_phase.clone();
                            }
                            if incoming.worker_pid.is_none() {
                                incoming.worker_pid = prev.worker_pid;
                            }
                            if incoming.process_identity.is_none() {
                                incoming.process_identity = prev.process_identity.clone();
                            }
                            if incoming.exit_code.is_none()
                                && matches!(incoming.status.as_str(), "preparing" | "running")
                            {
                                if incoming.task_id.is_none() {
                                    incoming.task_id = prev.task_id.clone();
                                }
                                if incoming.target_id.is_none() {
                                    incoming.target_id = prev.target_id.clone();
                                }
                                if incoming.status == "preparing" && prev.status == "running" {
                                    incoming.status = prev.status.clone();
                                }
                            }
                        }
                    } else if checkpoint.revision != 0 {
                        return Err(workspace_conflict("batch checkpoint disappeared during dispatch"));
                    }
                    if supplied_manifest {
                        runtime.prepare_batch_manifest(&mut checkpoint).map_err(internal)?;
                    }
                    checkpoint.revision = checkpoint.revision.saturating_add(1);
                    let path = runtime
                        .set_batch_checkpoint(&checkpoint)
                        .map_err(internal)?;
                    Ok::<_, HttpError>(Json(json!({
                        "batch_id": batch_id,
                        "status": checkpoint.status,
                        "revision": checkpoint.revision,
                        "manifest_hash": checkpoint.manifest_hash,
                        "checkpoint_path": strip_verbatim_prefix(path),
                    })))
                },
            ).layer(DefaultBodyLimit::max(gemlatch::budgets::HTTP_BODY_BYTES)),
        )
        .route(
            "/local/batches/{batch_id}/manifest",
            get(|State(state): State<LocalAppState>, AxumPath(batch_id): AxumPath<String>| async move {
                validate_batch_id(&batch_id)
                    .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_batch_id", e))?;
                let runtime = state.manager.runtime()?.clone();
                tokio::task::spawn_blocking(move || {
                    let manifest = runtime.batch_checkpoint(&batch_id).map_err(internal)?
                        .and_then(|cp| cp.manifest_json)
                        .ok_or_else(|| error(StatusCode::NOT_FOUND, "batch_manifest_not_found", batch_id))?;
                    Ok::<_, HttpError>(Json(manifest).into_response())
                }).await.map_err(internal)?
            }),
        )
        .route(
            "/local/batches/{batch_id}/item",
            post(
                |State(state): State<LocalAppState>,
                 AxumPath(batch_id): AxumPath<String>,
                 Json(patch): Json<BatchItemPatchRequest>| async move {
                    validate_batch_id(&batch_id)
                        .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_batch_id", e))?;
                    let runtime = state.manager.runtime()?;
                    let _update = runtime.batch_update.lock().await;
                    let Some(mut checkpoint) =
                        runtime.batch_progress(&batch_id).map_err(internal)?
                    else {
                        return Err(error(
                            StatusCode::NOT_FOUND,
                            "batch_not_found",
                            format!("batch checkpoint '{batch_id}' not found"),
                        ));
                    };
                    let sending = patch.send_phase.as_deref() == Some("sending");
                    if (sending || patch.check_review_dispatch || patch.status.as_deref() == Some("preparing"))
                        && (checkpoint.status != "running" || checkpoint.paused_reason.is_some()) {
                        return Err(workspace_conflict(format!("batch is {}", checkpoint.status)));
                    }
                    let Some(item) = checkpoint.items.get_mut(patch.index) else {
                        return Err(error(
                            StatusCode::NOT_FOUND,
                            "batch_item_not_found",
                            format!(
                                "batch checkpoint '{batch_id}' has no item at index {}",
                                patch.index
                            ),
                        ));
                    };
                    if item.exit_code.is_some() || (sending && send_phase_rank(&item.send_phase) > 0) {
                        return Err(workspace_conflict("batch item already sent or finished"));
                    }
                    if patch.check_review_dispatch {
                        if item.send_phase != "sent" {
                            return Err(workspace_conflict("review requires a dispatched primary task"));
                        }
                        return Ok(Json(json!({"updated": true})));
                    }
                    if let Some(task_id) = patch.task_id {
                        if item.task_id.as_ref().is_some_and(|bound| bound != &task_id) {
                            return Err(workspace_conflict("batch item already belongs to another worker"));
                        }
                        item.task_id = Some(task_id);
                    }
                    if let Some(target_id) = patch.target_id {
                        item.target_id = Some(target_id);
                    }
                    if let Some(status) = patch.status {
                        item.status = status;
                    }
                    if let Some(send_phase) = patch.send_phase
                        && send_phase_rank(&send_phase) >= send_phase_rank(&item.send_phase) {
                        item.send_phase = send_phase;
                    }
                    if let Some(worker_pid) = patch.worker_pid {
                        item.worker_pid = Some(worker_pid);
                    }
                    if let Some(identity) = patch.process_identity {
                        item.process_identity = Some(identity);
                    }
                    let now = gemlatch::clock::Utc::now().to_rfc3339();
                    item.updated_at = now.clone();
                    checkpoint.updated_at = now;
                    let path = runtime
                        .set_batch_checkpoint(&checkpoint)
                        .map_err(internal)?;
                    Ok::<_, HttpError>(Json(json!({
                        "batch_id": batch_id,
                        "index": patch.index,
                        "updated": true,
                        "checkpoint_path": strip_verbatim_prefix(path),
                    })))
                },
            ),
        )
        .route(
            "/local/batches/{batch_id}/cancel",
            post(
                |State(state): State<LocalAppState>,
                 AxumPath(batch_id): AxumPath<String>,
                 body: Option<Json<BatchCancelRequest>>| async move {
                    validate_batch_id(&batch_id)
                        .map_err(|e| error(StatusCode::BAD_REQUEST, "invalid_batch_id", e))?;
                    let runtime = state.manager.runtime()?;
                    let bus = state.server.task_bus().ok_or_else(|| {
                        error(
                            StatusCode::FORBIDDEN,
                            "delegate_disabled",
                            "delegate mode is disabled; restart with --enable-delegate",
                        )
                    })?;
                    let req = body.map(|Json(v)| v).unwrap_or_default();
                    let _switch = state.manager.switch_lock.lock().await;
                    let _update = runtime.batch_update.lock().await;
                    let mut checkpoint = runtime.batch_progress(&batch_id).map_err(internal)?
                        .ok_or_else(|| error(StatusCode::NOT_FOUND, "batch_not_found", &batch_id))?;
                    if matches!(checkpoint.status.as_str(), "queued" | "running" | "paused") {
                        checkpoint.status = "cancelled".into();
                        checkpoint.paused_reason = None;
                        checkpoint.updated_at = gemlatch::clock::Utc::now().to_rfc3339();
                        checkpoint.revision = checkpoint.revision.saturating_add(1);
                        runtime.set_batch_checkpoint(&checkpoint).map_err(internal)?;
                    }
                    let mut cancelled_task_ids = Vec::new();
                    let mut aborted_inflight = 0usize;
                    for tid in bus.active_task_ids() {
                        let matches_batch = bus
                            .get_task(&tid)
                            .ok()
                            .is_some_and(|snap| snap.task.batch_id.as_deref() == Some(batch_id.as_str()));
                        if !matches_batch {
                            continue;
                        }
                        if let Ok((record, changed)) = bus.cancel_with_transition(&tid) {
                            if changed {
                                cancelled_task_ids.push(tid.clone());
                                if req.abort_inflight {
                                    aborted_inflight += state.server.execution_guard().cancel_task(&tid);
                                }
                            }
                            if record.status.is_terminal() && !record.managed {
                                state
                                    .manager
                                    .task_tools
                                    .write()
                                    .expect("task_tools lock")
                                    .remove(&tid);
                            }
                        }
                    }
                    Ok::<_, HttpError>(Json(json!({
                        "batch_id": batch_id,
                        "origin": checkpoint.origin,
                        "cancelled_by": req.cancelled_by.unwrap_or(BatchOrigin::LocalHost),
                        "cancelled_task_ids": cancelled_task_ids,
                        "aborted_inflight": aborted_inflight,
                    })))
                },
            ),
        )
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use gemlatch::clock::{TimeDelta, Utc};
    use gemlatch::tools::AgentTools;
    fn fixture() -> (tempfile::TempDir, WorkspaceManager, Lease) {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let allowlist = temp.path().join("allowlist.toml");
        std::fs::write(&allowlist, include_str!("../../allowlist.toml")).unwrap();
        let tools = AgentTools::new_with_options(&root, &allowlist, false, vec![allowlist.clone()])
            .unwrap()
            .with_delegate(true)
            .unwrap();
        let runtime = Arc::new(RuntimeState::open(temp.path(), 3011).unwrap());
        let manager = WorkspaceManager {
            workspace_lock: std::sync::Mutex::new(std::collections::HashMap::new()),
            current: Arc::new(std::sync::RwLock::new(Arc::new(tools))),
            task_tools: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            switch_lock: tokio::sync::Mutex::new(()),
            allowlist_path: allowlist,
            key_file_path: temp.path().join("key"),
            lead_key_file_path: temp.path().join("lead.key"),
            allow_shell_exec: false,
            enable_delegate: true,
            ignore_approval_cards: false,
            enable_web_lead: false,
            max_global_workers: 4,
            allow_read_image: false,
            unrestricted_fs: false,
            protected_paths: vec![],
            cli_read_roots: vec![],
            allow_broad_read_root: false,
            no_redact: false,
            redaction_keys: vec![],
            runtime: Some(runtime),
        };
        let lease = Lease {
            task_id: "t_abc".into(),
            original_root: root.clone(),
            active_root: root,
            worker_pid: Some(std::process::id()),
            expires_at: Utc::now() + TimeDelta::seconds(600),
            isolation: None,
        };
        (temp, manager, lease)
    }

    #[tokio::test]
    async fn unsent_gate_lane_evidence_cannot_be_used_as_sent_receipt() {
        let (_temp,manager,_)=fixture();
        let runtime=manager.runtime().unwrap();
        let batch_id="j_0123456789abcdef0123-c0-w0";
        let mut cp=BatchCheckpoint{schema_version:1,batch_id:batch_id.into(),status:"running".into(),max_parallel:1,..Default::default()};
        runtime.set_batch_checkpoint(&cp).unwrap();
        let req=serde_json::from_value(json!({"prompt":"test fixture","template":"recon","managed":{},"batch_id":batch_id,"batch_index":0})).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        let id=response["task_id"].as_str().unwrap();
        let lease=runtime.lease_for(id).unwrap().unwrap();
        assert!(terminal_lane_evidence_for(&manager,id,true).is_err());
        let finished=manager.finish(&lease,DelegateReport{task_id:id.into(),status:TaskStatus::Failed,exit_code:13,exit_reason:"gate_mismatch".into(),send_phase:Some("not_sent".into()),summary:"pre-send gate mismatch".into(),..Default::default()}).await.unwrap();
        assert_eq!(finished.send_phase.as_deref(),Some("not_sent"));
        assert!(runtime.lease_for(id).unwrap().is_none());
        cp=runtime.batch_progress(batch_id).unwrap().unwrap();
        cp.status="partial".into();cp.scheduler_pid=Some(u32::MAX);
        cp.items=vec![gemlatch::runtime_state::BatchCheckpointItem{
            id:"unit".into(),index:0,task_id:Some(id.into()),status:"gate_mismatch".into(),send_phase:"not_sent".into(),
            exit_code:Some(13),exit_reason:Some("gate_mismatch".into()),worker_pid:Some(u32::MAX),
            report_path:Some(runtime.full_report_path(id).unwrap().display().to_string()),..Default::default()
        }];
        runtime.set_batch_checkpoint(&cp).unwrap();
        let evidence=terminal_lane_evidence_for(&manager,id,true).unwrap();
        assert_eq!(evidence["exit_code"],13);assert_eq!(evidence["status"],"failed");
        assert!(terminal_lane_evidence(&manager,id).is_err());
        cp.items[0].send_phase="sent".into();runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence_for(&manager,id,true).is_err());
        cp.items[0].send_phase="not_sent".into();cp.items[0].worker_pid=Some(std::process::id());runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence_for(&manager,id,true).is_err());
    }

    #[tokio::test]
    async fn sent_cdp_lane_evidence_survives_heartbeat_reset_but_requires_matching_durable_calls() {
        let (_temp,manager,_)=fixture();
        let runtime=manager.runtime().unwrap();
        let batch_id="j_0123456789abcdef0123-c0-w0";
        let mut cp=BatchCheckpoint{schema_version:1,batch_id:batch_id.into(),status:"running".into(),max_parallel:1,..Default::default()};
        runtime.set_batch_checkpoint(&cp).unwrap();
        let req=serde_json::from_value(json!({"prompt":"test fixture","template":"recon","managed":{},"batch_id":batch_id,"batch_index":0})).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        let id=response["task_id"].as_str().unwrap();
        let lease=runtime.lease_for(id).unwrap().unwrap();
        let bus=manager.current_tools().task_bus().unwrap();
        bus.claim_pending_task(Some(id)).unwrap().unwrap();
        for _ in 0..2 {
            bus.on_tool_start("code_search");
            bus.on_tool_finish("code_search",true,1);
        }
        assert!(bus.get_task(id).unwrap().mcp_heartbeat.completed_calls>0);
        let finished=manager.finish(&lease,DelegateReport{task_id:id.into(),status:TaskStatus::Failed,exit_code:12,exit_reason:"cdp_unavailable".into(),send_phase:Some("sent".into()),summary:"sent CDP observation failed".into(),..Default::default()}).await.unwrap();
        assert!(finished.mcp_tool_calls>0);
        assert!(runtime.lease_for(id).unwrap().is_none());
        cp=runtime.batch_progress(batch_id).unwrap().unwrap();
        cp.status="paused".into();cp.scheduler_pid=Some(u32::MAX);
        cp.items=vec![gemlatch::runtime_state::BatchCheckpointItem{
            id:"unit".into(),index:0,task_id:Some(id.into()),status:"cdp_unavailable".into(),send_phase:"sent".into(),
            exit_code:Some(12),exit_reason:Some("cdp_unavailable".into()),worker_pid:Some(u32::MAX),
            report_path:Some(runtime.full_report_path(id).unwrap().display().to_string()),..Default::default()
        }];
        runtime.set_batch_checkpoint(&cp).unwrap();
        let root=manager.current_tools().root().to_path_buf();
        drop(bus);
        let fresh=AgentTools::new_with_options(&root,&manager.allowlist_path,false,vec![manager.allowlist_path.clone()]).unwrap().with_delegate(true).unwrap();
        manager.replace_tools(fresh);
        let snapshot=manager.current_tools().task_bus().unwrap().get_task(id).unwrap();
        assert!(snapshot.task.claimed_at.is_some());
        assert_eq!(snapshot.mcp_heartbeat.completed_calls,0);
        let proof=terminal_lane_evidence(&manager,id).unwrap();
        assert_eq!(proof["exit_code"],12);
        let path=runtime.full_report_path(id).unwrap();
        let mut full:DelegateReport=serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(full.mcp_tool_calls,finished.mcp_tool_calls);
        full.mcp_tool_calls+=1;
        std::fs::write(&path,serde_json::to_vec(&full).unwrap()).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
        full.mcp_tool_calls=0;
        std::fs::write(&path,serde_json::to_vec(&full).unwrap()).unwrap();
        runtime.set_completed_report(&full).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
    }

    #[tokio::test]
    async fn terminal_lane_evidence_requires_exact_sent_checkpoint_and_dead_worker() {
        let (_temp,manager,_)=fixture();
        let runtime=manager.runtime().unwrap();
        let batch_id="j_0123456789abcdef0123-c0-w0";
        let mut cp=BatchCheckpoint{schema_version:1,batch_id:batch_id.into(),status:"running".into(),max_parallel:1,..Default::default()};
        runtime.set_batch_checkpoint(&cp).unwrap();
        let req=serde_json::from_value(json!({"prompt":"test fixture","template":"recon","managed":{},"batch_id":batch_id,"batch_index":0})).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        let id=response["task_id"].as_str().unwrap();
        let lease=runtime.lease_for(id).unwrap().unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
        let finalize=serde_json::from_value(json!({"status":"completed","summary":"fixture done"})).unwrap();
        manager.current_tools().task_bus().unwrap().finalize_task(id,finalize).unwrap();
        manager.recover(&lease).await.unwrap();
        assert!(runtime.lease_for(id).unwrap().is_none());
        cp=runtime.batch_progress(batch_id).unwrap().unwrap();
        cp.status="paused".into();cp.scheduler_pid=Some(u32::MAX);
        cp.items=vec![gemlatch::runtime_state::BatchCheckpointItem{
            id:"unit".into(),index:0,task_id:Some(id.into()),status:"completed".into(),send_phase:"sent".into(),
            exit_code:Some(0),exit_reason:Some("completed".into()),worker_pid:Some(u32::MAX),
            report_path:Some(runtime.full_report_path(id).unwrap().display().to_string()),..Default::default()
        }];
        runtime.set_batch_checkpoint(&cp).unwrap();
        let evidence=terminal_lane_evidence(&manager,id).unwrap();
        assert_eq!(evidence["task_id"],id);assert_eq!(evidence["batch_id"],batch_id);
        assert_eq!(evidence["lease_absent"],true);assert_eq!(evidence["batch_index"],0);
        cp.items[0].index=1;runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
        cp.items[0].index=0;
        cp.items[0].retained_worktree=Some(PathBuf::from("retained"));runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
        cp.items[0].retained_worktree=None;
        cp.items[0].worker_pid=Some(std::process::id());runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
        cp.items[0].worker_pid=Some(u32::MAX);cp.items[0].send_phase="send_state_unknown".into();runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
        cp.items[0].send_phase="sent".into();cp.items[0].exit_reason=Some("wrong".into());runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(terminal_lane_evidence(&manager,id).is_err());
    }

    #[tokio::test]
    async fn oversized_worker_report_is_readable_and_preserves_the_saved_terminal_state() {
        let (_temp, manager, _) = fixture();
        let req = serde_json::from_value(json!({"prompt":"start", "managed":{}})).unwrap();
        manager.submit_task(req).await.unwrap();
        let lease = manager.managed_lease().unwrap().unwrap();
        let id = &lease.task_id;
        manager
            .current_tools()
            .task_bus()
            .unwrap()
            .cancel_task(id)
            .unwrap();
        let stat = "文\n\"\\".repeat(200_000);
        let report = DelegateReport {
            task_id: id.clone(),
            status: TaskStatus::Failed,
            summary: "late worker failure".into(),
            git_diff_stat: stat.clone(),
            ..Default::default()
        };
        let finished = manager.finish(&lease, report).await.unwrap();
        assert!(finished.partial_output);
        assert_eq!(finished.status, TaskStatus::Cancelled);
        assert!(
            finished
                .worker_error
                .as_deref()
                .unwrap()
                .contains("late worker failure")
        );
        let runtime = manager.runtime().unwrap();
        let saved = runtime.completed_report(id).unwrap().unwrap();
        assert_eq!(saved.status, finished.status);
        assert!(serde_json::to_vec(&saved).unwrap().len() <= 1024 * 1024);
        let full: Value =
            serde_json::from_slice(&std::fs::read(runtime.full_report_path(id).unwrap()).unwrap())
                .unwrap();
        assert_eq!(full["status"], "cancelled");
        assert_eq!(full["git_diff_stat"], stat);
        assert!(manager.managed_lease().unwrap().is_none());
    }

    #[tokio::test]
    async fn exact_dead_worker_raw_finish_archives_before_native_collect_without_replay() {
        let (_temp,manager,root)=git_fixture();
        let runtime=manager.runtime().unwrap();
        let initial=AgentTools::new_with_options(&root,&manager.allowlist_path,false,vec![manager.allowlist_path.clone()]).unwrap().with_delegate(true).unwrap().with_global_task_store(runtime.tasks_path()).unwrap();
        manager.replace_tools(initial);
        let batch_id="j_0123456789abcdef0123-c0-w0";
        let mut cp=BatchCheckpoint{schema_version:gemlatch::runtime_state::BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:batch_id.into(),origin:BatchOrigin::LocalHost,status:"running".into(),max_parallel:1,workspace_root:Some(root.clone()),items:vec![gemlatch::runtime_state::BatchCheckpointItem{id:"whole".into(),index:0,status:"preparing".into(),send_phase:"not_sent".into(),workspace_root:Some(root.clone()),..Default::default()}],..Default::default()};
        runtime.set_batch_checkpoint(&cp).unwrap();
        let req=serde_json::from_value(json!({"prompt":"write exact fixture","managed":{"isolate":true},"batch_id":batch_id,"batch_index":0})).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        let id=response["task_id"].as_str().unwrap();
        assert_eq!(runtime.batch_progress(batch_id).unwrap().unwrap().items[0].task_id.as_deref(),Some(id));
        let mut lease=runtime.lease_for(id).unwrap().unwrap();let iso=lease.isolation.clone().unwrap();
        std::fs::write(lease.active_root.join("output.txt"),"preserved draft").unwrap();
        let bus=manager.current_tools().task_bus().unwrap();bus.claim_pending_task(Some(id)).unwrap();
        assert_eq!(bus.on_tool_start("safe_patch").as_deref(),Some(id));bus.on_tool_finish("safe_patch",true,1);
        bus.finalize_task(id,serde_json::from_value(json!({"status":"completed","summary":"saved browser completion"})).unwrap()).unwrap();
        let dead=u32::MAX;lease.worker_pid=Some(dead);
        WorkspaceManager::save_lease(runtime,&lease,WorkspaceManager::is_legacy_lease(runtime,id).unwrap()).unwrap();
        let target="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        cp.status="paused".into();cp.paused_reason=Some("gateway_unreachable".into());cp.revision=2;cp.scheduler_pid=Some(dead);
        cp.items[0]=gemlatch::runtime_state::BatchCheckpointItem{id:"whole".into(),index:0,task_id:Some(id.into()),status:"gateway_unreachable".into(),send_phase:"sent".into(),exit_code:Some(10),exit_reason:Some("gateway_unreachable".into()),target_id:Some(target.into()),workspace_root:Some(root.clone()),base_head:Some(iso.base.clone()),worker_pid:Some(dead),..Default::default()};
        runtime.set_batch_checkpoint(&cp).unwrap();
        let path=runtime.full_report_path(id).unwrap();
        let mut report=gemlatch::delegate::FullDelegateReport{task_id:id.into(),status:TaskStatus::Completed,exit_code:0,exit_reason:"completed".into(),summary:"saved browser completion".into(),send_phase:Some("sent".into()),target_id:Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),chat_url:Some("https://gemini.google.com/app/fixture".into()),mcp_tool_calls:1,report_path:Some(strip_verbatim_prefix(&path).display().to_string()),..Default::default()};
        gemlatch::runtime_state::write_atomic(&path,&serde_json::to_vec(&report).unwrap()).unwrap();
        let snapshot=bus.get_task(id).unwrap();
        assert!(manager.recover_exact_raw_finish(&lease,&snapshot).await.is_err());assert!(runtime.lease_for(id).unwrap().is_some());
        report.target_id=Some(target.into());let raw=serde_json::to_vec(&report).unwrap();gemlatch::runtime_state::write_atomic(&path,&raw).unwrap();
        cp.scheduler_pid=Some(std::process::id());runtime.set_batch_checkpoint(&cp).unwrap();
        assert!(manager.recover_exact_raw_finish(&lease,&snapshot).await.is_err());
        cp.scheduler_pid=Some(dead);runtime.set_batch_checkpoint(&cp).unwrap();
        assert_eq!(snapshot.mcp_heartbeat.completed_calls,1);
        report.mcp_tool_calls=2;
        gemlatch::runtime_state::write_atomic(&path,&serde_json::to_vec(&report).unwrap()).unwrap();
        assert!(manager.recover_exact_raw_finish(&lease,&snapshot).await.is_err(),"live mismatched count must fail closed");
        drop(bus);
        let fresh=AgentTools::new_with_options(&root,&manager.allowlist_path,false,vec![manager.allowlist_path.clone()]).unwrap().with_delegate(true).unwrap().with_global_task_store(runtime.tasks_path()).unwrap();
        manager.replace_tools(fresh);
        let restarted=manager.current_tools().task_bus().unwrap().get_task(id).unwrap();
        assert_eq!(restarted.task.status,TaskStatus::Completed);
        assert_eq!(restarted.task.claimed_at,snapshot.task.claimed_at);
        assert_eq!(restarted.task.completed_at,snapshot.task.completed_at);
        assert_eq!(restarted.mcp_heartbeat.completed_calls,0);
        assert_eq!(restarted.mcp_heartbeat.total_calls_for_task,0);
        report.mcp_tool_calls=0;
        gemlatch::runtime_state::write_atomic(&path,&serde_json::to_vec(&report).unwrap()).unwrap();
        assert!(manager.recover_exact_raw_finish(&lease,&restarted).await.is_err(),"zero durable calls must fail closed");
        gemlatch::runtime_state::write_atomic(&path,&raw).unwrap();
        let token=RuntimeState::batch_state_token(&cp);
        manager.recover(&lease).await.unwrap();
        let compact=runtime.completed_report(id).unwrap().unwrap();
        assert_eq!(compact.exit_code,0);assert_eq!(compact.send_phase.as_deref(),Some("sent"));assert_eq!(compact.target_id.as_deref(),Some(target));assert!(!compact.partial_output);
        let preserved=compact.isolation.unwrap();assert_eq!(preserved.artifact_status.as_deref(),Some("verified"));assert!(preserved.commit_sha.is_some());
        assert!(runtime.lease_for(id).unwrap().is_none());
        let archive=runtime.reports().join("recovery").join(id);
        assert_eq!(std::fs::read(archive.join("unconfirmed-finish-raw.json")).unwrap(),raw);
        let proof:Value=serde_json::from_slice(&std::fs::read(archive.join("unconfirmed-finish-evidence.json")).unwrap()).unwrap();
        assert_eq!(proof["batch_state_token"],token);assert_eq!(proof["item"]["status"],"gateway_unreachable");assert_eq!(proof["mcp_completed_calls"],1);
        assert_eq!(RuntimeState::batch_state_token(&runtime.batch_progress(batch_id).unwrap().unwrap()),token);
        assert!(terminal_lane_evidence(&manager,id).is_err(),"old exit10 checkpoint must not be silently adopted");
    }

    #[tokio::test]
    async fn recovery_without_worker_report_preserves_completion_and_risks() {
        let (_temp, manager, _) = fixture();
        let req = serde_json::from_value(json!({"prompt":"start", "managed":{}})).unwrap();
        manager.submit_task(req).await.unwrap();
        let lease = manager.managed_lease().unwrap().unwrap();
        let req =
            serde_json::from_value(json!({"status":"completed", "risk_points":["follow up"]}))
                .unwrap();
        manager
            .current_tools()
            .task_bus()
            .unwrap()
            .finalize_task(&lease.task_id, req)
            .unwrap();
        manager.recover(&lease).await.unwrap();
        let saved = manager
            .runtime()
            .unwrap()
            .completed_report(&lease.task_id)
            .unwrap()
            .unwrap();
        assert_eq!(saved.status, TaskStatus::Completed);
        assert_eq!(saved.exit_code, EXIT_COMPLETED);
        assert_eq!(saved.risk_points, ["follow up"]);
        assert!(saved.worker_error.is_some());
    }

    #[tokio::test]
    async fn workspace_switch_claim_is_transactional_across_instances() {
        use gemlatch::runtime_state::WorkspaceLock;
        let (temp, manager, lease) = fixture();
        let target = temp.path().join("target");
        std::fs::create_dir(&target).unwrap();
        manager.claim_workspace(&lease.original_root).unwrap();
        let current = manager.current_tools();

        let competing_owner = WorkspaceLock::acquire(&target).unwrap();
        assert_eq!(
            manager.switch_root(&target).await.unwrap_err().0,
            StatusCode::CONFLICT
        );
        assert!(Arc::ptr_eq(&current, &manager.current_tools()));
        drop(competing_owner);

        let config = std::fs::read(&manager.allowlist_path).unwrap();
        std::fs::write(&manager.allowlist_path, "invalid = [").unwrap();
        assert_eq!(
            manager.switch_root(&target).await.unwrap_err().0,
            StatusCode::BAD_REQUEST
        );
        assert!(Arc::ptr_eq(&current, &manager.current_tools()));
        assert!(WorkspaceLock::acquire(&lease.original_root).is_err());
        drop(WorkspaceLock::acquire(&target).expect("failed switch leaked target lock"));

        std::fs::write(&manager.allowlist_path, config).unwrap();
        manager.switch_root(&target).await.unwrap();
        assert_eq!(
            manager.current_tools().root(),
            std::fs::canonicalize(&target).unwrap()
        );
        assert!(WorkspaceLock::acquire(&target).is_err());
        drop(WorkspaceLock::acquire(&lease.original_root).expect("old workspace remained locked"));
        drop(manager);
        drop(WorkspaceLock::acquire(&target).expect("shutdown did not release workspace"));
    }

    #[tokio::test]
    async fn restart_reclaims_both_managed_roots_only_after_previous_owner_exits() {
        use gemlatch::runtime_state::WorkspaceLock;
        let (temp, manager, mut lease) = fixture();
        lease.active_root = temp.path().join("active");
        std::fs::create_dir(&lease.active_root).unwrap();
        manager.runtime.as_ref().unwrap().set_lease(&lease).unwrap();
        manager.resume_managed_workspace().await.unwrap();
        assert_eq!(
            manager.current_tools().root(),
            std::fs::canonicalize(&lease.active_root).unwrap()
        );
        assert!(WorkspaceLock::acquire(&lease.original_root).is_err());
        assert!(WorkspaceLock::acquire(&lease.active_root).is_err());

        let (_other_temp, mut restarted, _) = fixture();
        restarted.runtime = Some(Arc::new(RuntimeState::open(temp.path(), 3011).unwrap()));
        assert!(restarted.resume_managed_workspace().await.is_err());
        drop(manager);
        restarted.resume_managed_workspace().await.unwrap();
        assert!(WorkspaceLock::acquire(&lease.original_root).is_err());
        assert!(WorkspaceLock::acquire(&lease.active_root).is_err());
        assert!(restarted.switch_root(&lease.original_root).await.is_err());
        drop(restarted);
        drop(WorkspaceLock::acquire(&lease.original_root).unwrap());
        drop(WorkspaceLock::acquire(&lease.active_root).unwrap());
    }

    #[test]
    fn task_report_waits_for_cleanup_but_exposes_retained_worktree() {
        use gemlatch::runtime_state::IsolationResult;
        let (_temp, manager, mut lease) = fixture();
        let bus = manager.current_tools().task_bus().unwrap();
        let task = bus
            .submit_task(serde_json::from_value(json!({"prompt":"build"})).unwrap())
            .unwrap();
        bus.cancel_task(&task.task_id).unwrap();
        let mut snapshot = bus.get_task(&task.task_id).unwrap();
        snapshot.task.managed = true;
        lease.task_id = task.task_id.clone();
        let runtime = manager.runtime.as_ref().unwrap();
        runtime.set_lease(&lease).unwrap();
        let mut report = DelegateReport {
            task_id: task.task_id,
            status: TaskStatus::Cancelled,
            isolation: Some(IsolationResult {
                artifact_status: Some("verified".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        runtime.set_completed_report(&report).unwrap();
        assert!(
            manager
                .task_response(snapshot.clone(), String::new())
                .unwrap()["delegate_report"]
                .is_null()
        );

        report.isolation.as_mut().unwrap().artifact_status = Some("worktree_retained".into());
        report.isolation.as_mut().unwrap().retained_worktree = Some(lease.active_root.clone());
        runtime.set_completed_report(&report).unwrap();
        let visible = manager
            .task_response(snapshot.clone(), String::new())
            .unwrap();
        assert_eq!(
            visible["delegate_report"]["artifact_status"],
            "worktree_retained"
        );
        assert_eq!(
            visible["delegate_report"]["retained_worktree"],
            json!(lease.active_root)
        );

        report.isolation.as_mut().unwrap().retained_worktree = None;
        runtime.set_completed_report(&report).unwrap();
        runtime.clear_lease().unwrap();
        assert!(
            manager
                .task_response(snapshot.clone(), String::new())
                .unwrap()["delegate_report"]
                .is_object()
        );
        lease.task_id = "t_def".into();
        runtime.set_lease(&lease).unwrap();
        assert!(
            manager.task_response(snapshot, String::new()).unwrap()["delegate_report"].is_object()
        );
    }

    #[test]
    fn acceptance_is_independent_of_other_tools_and_has_own_deadline() {
        let (_temp, manager, mut lease) = fixture();
        let bus = manager.current_tools().task_bus().unwrap();
        let request: SubmitTaskRequest = serde_json::from_value(json!({"prompt":"build", "acceptance_commands":["check"], "acceptance_timeout_sec":600})).unwrap();
        let task = bus.submit_task(request).unwrap();
        lease.task_id = task.task_id.clone();
        bus.claim_pending_task(Some(&task.task_id)).unwrap();
        bus.on_tool_start("report_task_done");
        let acceptance = bus.begin_acceptance(&task.task_id, 1).unwrap();
        bus.on_tool_start("batch_read");
        bus.on_tool_finish("batch_read", true, 1);
        lease.expires_at = Utc::now();
        let now = unix_now();
        manager
            .runtime
            .as_ref()
            .unwrap()
            .set_worker_health(&WorkerHealth {
                task_id: lease.task_id.clone(),
                process_identity: process_identity(std::process::id()),
                heartbeat_unix: now,
                progress_unix: now,
                ..Default::default()
            })
            .unwrap();
        assert!(!manager.recovery_needed(&lease).unwrap());
        drop(acceptance);
        bus.on_tool_finish("report_task_done", true, 1);
        assert!(manager.recovery_needed(&lease).unwrap());
    }
    #[tokio::test]
    async fn monitor_keeps_lease_when_cancellation_record_is_unreadable() {
        let (temp, manager, mut lease) = fixture();
        lease.worker_pid = None;
        lease.expires_at = Utc::now() - TimeDelta::seconds(1);
        let runtime = manager.runtime.as_ref().unwrap().clone();
        runtime.set_lease(&lease).unwrap();
        std::fs::write(
            temp.path().join(".runtime/3011/worker_health.json"),
            "broken health record",
        )
        .unwrap();
        let manager = Arc::new(manager);
        let guard = ExecutionGuard::new();
        let active_call = guard.register("in-flight").unwrap();
        let shutdown = CancellationToken::new();
        manager.monitor_managed_tasks(guard, shutdown.clone());
        let diagnostic = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(record) = runtime.recovery_diagnostic().unwrap() {
                    break record;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        shutdown.cancel();
        assert_eq!(diagnostic.status, "blocked");
        assert!(
            diagnostic
                .reason
                .contains("cannot persist worker cancellation")
        );
        assert!(!active_call.is_cancelled());
        assert!(runtime.lease().unwrap().is_some());
        assert!(lease.active_root.is_dir());
    }
    #[test]
    fn completed_tools_refresh_progress_without_task_sequence_changes() {
        let (_temp, manager, mut lease) = fixture();
        let bus = manager.current_tools().task_bus().unwrap();
        let task = bus
            .submit_task(serde_json::from_value(json!({"prompt":"build"})).unwrap())
            .unwrap();
        lease.task_id = task.task_id.clone();
        let now = unix_now();
        manager
            .runtime
            .as_ref()
            .unwrap()
            .set_worker_health(&WorkerHealth {
                task_id: task.task_id.clone(),
                process_identity: process_identity(std::process::id()),
                heartbeat_unix: now,
                progress_unix: now - 901,
                progress_seq: bus.get_task(&task.task_id).unwrap().seq,
                ..Default::default()
            })
            .unwrap();
        bus.on_tool_start("safe_patch");
        bus.on_tool_finish("safe_patch", true, 1);
        assert!(!manager.recovery_needed(&lease).unwrap());
    }
    #[test]
    fn live_pid_does_not_keep_expired_legacy_lease_forever() {
        let (_temp, manager, mut lease) = fixture();
        lease.expires_at = Utc::now() - TimeDelta::seconds(1);
        assert!(manager.recovery_needed(&lease).unwrap());
    }
    #[tokio::test]
    async fn batch_pause_during_isolation_preparation_rolls_back_only_unadmitted_worktree() {
        let (_temp,manager,root)=git_fixture();let manager=Arc::new(manager);
        let runtime=Arc::clone(manager.runtime().unwrap());let bus=manager.current_tools().task_bus().unwrap();
        let batch_id="j_0123456789abcdef0123-c0-w0";
        let mut cp=BatchCheckpoint{schema_version:gemlatch::runtime_state::BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:batch_id.into(),origin:BatchOrigin::LocalHost,status:"running".into(),max_parallel:2,workspace_root:Some(root.clone()),items:vec![gemlatch::runtime_state::BatchCheckpointItem{id:"whole".into(),index:0,status:"preparing".into(),send_phase:"not_sent".into(),workspace_root:Some(root),..Default::default()}],..Default::default()};
        runtime.set_batch_checkpoint(&cp).unwrap();
        let update=runtime.batch_update.lock().await;
        let runner=Arc::clone(&manager);
        let submit=tokio::spawn(async move{
            let req=serde_json::from_value(json!({"prompt":"racing prep","managed":{"isolate":true},"batch_id":batch_id,"batch_index":0,"allow_concurrent":true,"wait_for_global_slot":true})).unwrap();
            runner.submit_task(req).await
        });
        let checkout=tokio::time::timeout(Duration::from_secs(15),async{
            loop{
                if let Some(lease)=runtime.all_leases().unwrap().into_iter().find(|l|l.active_root.is_dir()){break lease.isolation.unwrap().worktree_path;}
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        assert_eq!(bus.active_task_count(),0);
        cp.status="paused".into();cp.paused_reason=Some("gateway_unreachable".into());runtime.set_batch_checkpoint(&cp).unwrap();
        drop(update);
        let (status,body)=tokio::time::timeout(Duration::from_secs(15),submit).await.unwrap().unwrap().unwrap_err();
        assert_eq!(status,StatusCode::CONFLICT,"{body:?}");
        assert_eq!(bus.active_task_count(),0);assert!(runtime.all_leases().unwrap().is_empty());assert!(!checkout.exists());
        let current=runtime.batch_progress(batch_id).unwrap().unwrap();assert_eq!(current.status,"paused");assert!(current.items[0].task_id.is_none());
    }

    #[tokio::test]
    async fn report_capacity_rejection_is_pre_admission_and_side_effect_free() {
        let (_temp,manager,_)=fixture();
        let runtime=manager.runtime().unwrap();
        let bus=manager.current_tools().task_bus().unwrap();
        let reports=runtime.reports().to_path_buf();
        // Make only the temporary fixture's report storage inaccessible.
        let saved=reports.with_file_name("reports-fixture-backup");
        std::fs::rename(&reports,&saved).unwrap();
        let req:SubmitTaskRequest=serde_json::from_value(json!({"prompt":"capacity fixture","managed":{}})).unwrap();
        let (status,body)=manager.submit_task(req.clone()).await.unwrap_err();
        assert_eq!(status,StatusCode::INSUFFICIENT_STORAGE);
        assert_eq!(body.0["error"],"report_capacity_pre_admission");
        assert_eq!(bus.active_task_count(),0);
        assert!(runtime.all_leases().unwrap().is_empty());
        std::fs::rename(&saved,&reports).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        assert!(response["task_id"].is_string());
    }

    #[tokio::test]
    async fn rolling_admission_busy_has_no_side_effect_and_retries_after_switch_unlock() {
        let (_temp,manager,_)=fixture();
        let bus=manager.current_tools().task_bus().unwrap();
        let req:SubmitTaskRequest=serde_json::from_value(json!({"prompt":"rolling fixture","template":"recon","allow_concurrent":true,"wait_for_global_slot":true})).unwrap();
        let switch=manager.switch_lock.lock().await;
        let (status,body)=manager.submit_task(req.clone()).await.unwrap_err();
        assert_eq!(status,StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(body.0["error"],"workspace_admission_busy");
        assert_eq!(bus.active_task_count(),0);assert!(manager.all_managed_leases().unwrap().is_empty());
        drop(switch);
        let response=manager.submit_task(req).await.unwrap();
        assert!(response["task_id"].is_string());assert_eq!(bus.active_task_count(),1);
    }

    #[tokio::test]
    async fn detached_finish_survives_request_abort_and_refuses_duplicate_collection() {
        let (_temp,manager,_)=fixture();let manager=Arc::new(manager);
        let req=serde_json::from_value(json!({"prompt":"finish fixture","managed":{}})).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        let id=response["task_id"].as_str().unwrap().to_owned();
        let runtime=Arc::clone(manager.runtime().unwrap());
        let first=DelegateReport{task_id:id.clone(),status:TaskStatus::Completed,exit_code:0,exit_reason:"completed".into(),summary:"first exact durable finish".into(),send_phase:Some("sent".into()),..Default::default()};
        let switch=manager.switch_lock.lock().await;
        let runner=Arc::clone(&manager);let task_id=id.clone();let original=first.clone();
        let outer=tokio::spawn(async move{runner.finish_request(task_id,original).await});
        tokio::time::timeout(Duration::from_secs(2),async{
            while !runtime.task_finalization_in_progress(&id){tokio::task::yield_now().await;}
        }).await.unwrap();
        let duplicate=tokio::time::timeout(Duration::from_secs(1),Arc::clone(&manager).finish_request(id.clone(),first.clone())).await.unwrap().unwrap_err();
        assert_eq!(duplicate.0,StatusCode::CONFLICT);assert_eq!(duplicate.1.0["error"],"managed_finalization_in_progress");
        outer.abort();assert!(outer.await.unwrap_err().is_cancelled());
        drop(switch);
        let saved=tokio::time::timeout(Duration::from_secs(10),async {
            loop{
                if !runtime.task_finalization_in_progress(&id)&&runtime.lease_for(&id).unwrap().is_none(){
                    return runtime.completed_report(&id).unwrap().unwrap();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        assert_eq!(saved.task_id,id);assert_eq!(saved.summary,"first exact durable finish");assert_eq!(saved.exit_code,0);
        let altered=DelegateReport{summary:"later duplicate must not overwrite".into(),..first};
        let repeated=Arc::clone(&manager).finish_request(id.clone(),altered).await.unwrap();
        assert_eq!(repeated.summary,saved.summary);
    }

    #[tokio::test]
    async fn registered_worker_heartbeat_avoids_switch_contention_and_cannot_revive_cancelled_lease() {
        let (_temp,manager,_)=fixture();
        let req=serde_json::from_value(json!({"prompt":"heartbeat fixture","managed":{}})).unwrap();
        let response=manager.submit_task(req).await.unwrap();
        let id=response["task_id"].as_str().unwrap();
        let runtime=manager.runtime().unwrap();let pid=std::process::id();
        assert!(manager.refresh_worker_state(id,pid,true).unwrap().is_none());
        manager.refresh_worker_state(id,pid,false).unwrap().unwrap();
        let lease=runtime.lease_for(id).unwrap().unwrap();
        let tools=manager.current_tools();let bus=tools.task_bus().unwrap();
        bus.claim_pending_task(Some(id)).unwrap();
        assert_eq!(bus.on_tool_start("inspect_pdf").as_deref(),Some(id));
        bus.on_tool_finish("inspect_pdf",true,1);
        {
            let _switch=manager.switch_lock.lock().await;
            assert!(manager.refresh_worker_state(id,pid,true).unwrap().is_some());
            assert!(manager.refresh_worker_state(id,pid.saturating_add(1),true).is_err());
        }
        let now=unix_now();let mut health=runtime.worker_health_for(id).unwrap().unwrap();
        health.heartbeat_unix=now-(gemlatch::runtime_state::WORKER_HEARTBEAT_GRACE_SEC+1);
        WorkspaceManager::save_worker_health(runtime,&health,WorkspaceManager::is_legacy_lease(runtime,id).unwrap()).unwrap();
        assert!(!manager.recovery_needed(&lease).unwrap());
        health.heartbeat_unix=now-(gemlatch::runtime_state::WORKER_HEARTBEAT_GRACE_SEC+gemlatch::runtime_state::WORKER_HEARTBEAT_PROGRESS_EXTENSION_SEC+1);
        WorkspaceManager::save_worker_health(runtime,&health,WorkspaceManager::is_legacy_lease(runtime,id).unwrap()).unwrap();
        assert!(manager.begin_worker_recovery(&lease).unwrap());
        assert!(runtime.worker_health_for(id).unwrap().unwrap().cancellation_unix.is_some());
        assert!(manager.refresh_worker_state(id,pid,true).is_err());
        {
            let _state=runtime.lock_worker_state();runtime.clear_lease_for(id).unwrap();
        }
        assert!(manager.refresh_worker_state(id,pid,true).is_err());
        assert!(runtime.worker_health_for(id).unwrap().is_none());
    }

    #[test]
    fn stale_heartbeat_pid_reuse_and_restart_are_detected() {
        let (_temp, manager, lease) = fixture();
        let runtime = manager.runtime.as_ref().unwrap();
        let now = unix_now();
        let mut health = WorkerHealth {
            task_id: lease.task_id.clone(),
            process_identity: process_identity(std::process::id()),
            heartbeat_unix: now,
            progress_unix: now,
            phase: "executing".into(),
            ..Default::default()
        };
        runtime.set_worker_health(&health).unwrap();
        assert!(!manager.recovery_needed(&lease).unwrap());
        let grace = gemlatch::runtime_state::WORKER_HEARTBEAT_GRACE_SEC;
        assert!(!health.heartbeat_stale_at(now + grace));
        assert!(health.heartbeat_stale_at(now + grace + 1));
        health.heartbeat_unix = now - (grace - 5);
        runtime.set_worker_health(&health).unwrap();
        assert!(!manager.recovery_needed(&lease).unwrap());
        health.heartbeat_unix = now - (grace + 1);
        runtime.set_worker_health(&health).unwrap();
        assert!(manager.recovery_needed(&lease).unwrap());
        health.heartbeat_unix = now;
        health.cancellation_unix = Some(now);
        runtime.set_worker_health(&health).unwrap();
        assert!(manager.recovery_needed(&lease).unwrap());
        health.cancellation_unix = None;
        health.process_identity = Some("previous-process-start".into());
        runtime.set_worker_health(&health).unwrap();
        assert!(manager.recovery_needed(&lease).unwrap());
        let reopened = RuntimeState::open(_temp.path(), 3011).unwrap();
        assert_eq!(
            reopened.worker_health().unwrap().unwrap().process_identity,
            health.process_identity
        );
    }

    fn git_fixture() -> (tempfile::TempDir, WorkspaceManager, std::path::PathBuf) {
        let (temp, manager, lease) = fixture();
        let root = lease.original_root;
        std::fs::write(root.join("README.md"), "hello\n").unwrap();
        let run_git = |args: &[&str]| {
            let status = gemlatch::process::background_git()
                .args(args)
                .current_dir(&root)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?} failed");
        };
        run_git(&["init", "-q"]);
        run_git(&["config", "user.email", "test@example.com"]);
        run_git(&["config", "user.name", "Test"]);
        run_git(&["add", "README.md"]);
        run_git(&["commit", "-q", "-m", "init"]);
        manager.claim_workspace(&root).unwrap();
        (temp, manager, root)
    }

    #[tokio::test]
    async fn concurrent_review_uses_completed_writer_worktree() {
        let (_temp, manager, _) = git_fixture();
        let writer = manager
            .submit_task(
                serde_json::from_value(json!({
                    "prompt":"write", "allow_concurrent":true, "managed":{"isolate":true}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let owner = writer["task_id"].as_str().unwrap();
        let second = manager
            .submit_task(
                serde_json::from_value(json!({
                    "prompt":"other write", "allow_concurrent":true, "managed":{"isolate":true}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let other_owner = second["task_id"].as_str().unwrap();
        let review = json!({"prompt":"review", "template":"review", "allow_concurrent":true, "lease_owner":owner});
        assert!(
            manager
                .submit_task(serde_json::from_value(review.clone()).unwrap())
                .await
                .is_err()
        );
        let bus = manager.current_tools().task_bus().unwrap();
        bus.finalize_task(
            owner,
            serde_json::from_value(json!({"status":"completed"})).unwrap(),
        )
        .unwrap();
        let result = manager
            .submit_task(serde_json::from_value(review).unwrap())
            .await
            .unwrap();
        let reviewer = result["task_id"].as_str().unwrap();
        assert_ne!(reviewer, owner);
        {
            let registry = manager.task_tools.read().unwrap();
            assert_eq!(registry[reviewer].root(), registry[owner].root());
            assert_ne!(registry[reviewer].root(), registry[other_owner].root());
            assert_ne!(registry[reviewer].root(), manager.current_tools().root());
        }
        assert!(result["report_path"].is_string());
        bus.cancel_with_transition(reviewer).unwrap();
        let lease = manager
            .runtime()
            .unwrap()
            .lease_for(owner)
            .unwrap()
            .unwrap();
        manager.recover(&lease).await.unwrap();
        bus.cancel_with_transition(other_owner).unwrap();
        let other_lease = manager
            .runtime()
            .unwrap()
            .lease_for(other_owner)
            .unwrap()
            .unwrap();
        manager.recover(&other_lease).await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_writers_must_request_isolation() {
        let (_temp, manager, _) = git_fixture();
        for managed in [Value::Null, json!({"isolate": false})] {
            let request = serde_json::from_value(
                json!({"prompt":"write", "allow_concurrent":true, "managed":managed}),
            )
            .unwrap();
            let (status, _) = manager.submit_task(request).await.unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
        assert!(manager.all_managed_leases().unwrap().is_empty());
    }

    #[tokio::test]
    async fn restart_binds_legacy_task_to_healthy_per_task_lease() {
        let (temp, manager, root) = git_fixture();
        let req = serde_json::from_value(json!({
            "prompt": "write",
            "allow_concurrent": true,
            "managed": { "isolate": true }
        }))
        .unwrap();
        let response = manager.submit_task(req).await.unwrap();
        let id = response["task_id"].as_str().unwrap();
        let lease = manager.runtime().unwrap().lease_for(id).unwrap().unwrap();
        drop(manager);

        let path = root.join(".mcp-trash/tasks.json");
        let mut store: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let task = &mut store["tasks"][0];
        assert_eq!(task["task_id"], id);
        let key = task.as_object_mut().unwrap().remove("workspace_key").unwrap();
        assert!(key.is_string());
        std::fs::write(&path, serde_json::to_vec(&store).unwrap()).unwrap();

        let (_other_temp, mut restarted, _) = fixture();
        restarted.runtime = Some(Arc::new(RuntimeState::open(temp.path(), 3011).unwrap()));
        let tools = AgentTools::new_with_options(&root, &restarted.allowlist_path, false, vec![])
            .unwrap()
            .with_delegate(true)
            .unwrap();
        let bus = tools.task_bus().unwrap();
        restarted.replace_tools(tools);
        let snapshot = || serde_json::to_value(bus.get_task(id).unwrap()).unwrap();
        assert!(snapshot()["task"].get("workspace_key").is_none());

        restarted.resume_managed_workspace().await.unwrap();
        let bound = restarted.task_tools.read().unwrap()[id].clone();
        assert_eq!(bound.bound_task_id(), Some(id));
        assert_eq!(bound.root(), std::fs::canonicalize(&lease.active_root).unwrap());
        assert!(Arc::ptr_eq(&bound.task_bus().unwrap(), &bus));
        assert_eq!(snapshot()["task"]["workspace_key"], key);
    }

    #[tokio::test]
    async fn concurrent_isolated_tasks_keep_independent_leases_locks_and_recovery() {
        use gemlatch::runtime_state::WorkspaceLock;
        let (_temp, manager, root) = git_fixture();
        let canonical_root = std::fs::canonicalize(&root).unwrap();
        let req_a: SubmitTaskRequest = serde_json::from_value(json!({
            "prompt": "concurrent A",
            "allow_concurrent": true,
            "managed": { "isolate": true }
        }))
        .unwrap();
        let req_b: SubmitTaskRequest = serde_json::from_value(json!({
            "prompt": "concurrent B",
            "allow_concurrent": true,
            "managed": { "isolate": true }
        }))
        .unwrap();

        let resp_a = manager.submit_task(req_a).await.unwrap();
        let resp_b = manager.submit_task(req_b).await.unwrap();
        let id_a = resp_a["task_id"].as_str().unwrap().to_owned();
        let id_b = resp_b["task_id"].as_str().unwrap().to_owned();
        assert_ne!(id_a, id_b);
        assert_eq!(manager.current_tools().root(), canonical_root);
        assert_eq!(manager.all_managed_leases().unwrap().len(), 2);
        assert_eq!(manager.task_tools.read().unwrap().len(), 2);

        let runtime = manager.runtime().unwrap().clone();
        let mut lease_a = runtime.lease_for(&id_a).unwrap().unwrap();
        let mut lease_b = runtime.lease_for(&id_b).unwrap().unwrap();
        assert_ne!(lease_a.active_root, lease_b.active_root);
        assert!(WorkspaceLock::acquire(&lease_a.active_root).is_err());
        assert!(WorkspaceLock::acquire(&lease_b.active_root).is_err());

        lease_a.worker_pid = None;
        lease_a.expires_at = Utc::now() - TimeDelta::seconds(5);
        runtime.set_lease_for(&lease_a).unwrap();

        lease_b.worker_pid = Some(std::process::id());
        lease_b.expires_at = Utc::now() + TimeDelta::seconds(600);
        runtime.set_lease_for(&lease_b).unwrap();
        let now = unix_now();
        runtime
            .set_worker_health_for(&WorkerHealth {
                task_id: id_b.clone(),
                process_identity: process_identity(std::process::id()),
                heartbeat_unix: now,
                progress_unix: now,
                phase: "executing".into(),
                phase_started_unix: now,
                ..Default::default()
            })
            .unwrap();

        let manager = Arc::new(manager);
        let guard = ExecutionGuard::new();
        let shutdown = CancellationToken::new();
        manager.monitor_managed_tasks(guard, shutdown.clone());

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if runtime.lease_for(&id_a).unwrap().is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        shutdown.cancel();

        let bus = manager.current_tools().task_bus().unwrap();
        assert_eq!(
            bus.get_task(&id_a).unwrap().task.status,
            TaskStatus::TimedOut
        );
        assert!(!bus.get_task(&id_b).unwrap().task.status.is_terminal());
        assert!(runtime.lease_for(&id_b).unwrap().is_some());
        assert!(!manager.task_tools.read().unwrap().contains_key(&id_a));
        assert!(manager.task_tools.read().unwrap().contains_key(&id_b));
        assert!(WorkspaceLock::acquire(&root).is_err());
        assert!(WorkspaceLock::acquire(&lease_b.active_root).is_err());

        manager.release(&lease_b, &runtime).await.unwrap();
    }

    #[tokio::test]
    async fn legacy_lease_rejects_concurrent_submission_with_conflict() {
        let (_temp, manager, lease) = fixture();
        manager.runtime.as_ref().unwrap().set_lease(&lease).unwrap();
        let req: SubmitTaskRequest = serde_json::from_value(json!({
            "prompt": "swarm task",
            "allow_concurrent": true
        }))
        .unwrap();
        let err = manager.submit_task(req).await.unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert!(
            err.1.0["message"]
                .as_str()
                .unwrap()
                .contains("legacy single-task lease is active")
        );
    }

    #[tokio::test]
    async fn local_batches_checkpoint_and_cancel_roundtrip() {
        use gemlatch::local_http::{get_json, post_json};
        use gemlatch::tools::{McpServer, ToolOptions};

        let (temp, manager, _) = fixture();
        let key_file = temp.path().join("secret.key");
        let key = crate::auth::load_key(&key_file, false).unwrap();
        let server = McpServer::from_shared_with_registry(
            manager.current.clone(),
            manager.task_tools.clone(),
            ExecutionGuard::new(),
            ToolOptions {
                allow_shell_exec: false,
                enable_delegate: true,
                allow_read_image: false,
            },
        );
        let manager = Arc::new(manager);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port();
        let shutdown = CancellationToken::new();
        let router = crate::server::app(server, manager.clone(), key, None, port, shutdown.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let batch_id = "batch_stage2_01";
        let cp = BatchCheckpoint {
            schema_version: 1,
            batch_id: batch_id.into(),
            status: "running".into(),
            max_parallel: 2,
            ..Default::default()
        };
        let timeout = Duration::from_secs(5);
        let saved: Value = post_json(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&cp).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        assert_eq!(saved["batch_id"], batch_id);
        assert!(saved["checkpoint_path"].as_str().is_some());

        for idx in 0..2 {
            let req: SubmitTaskRequest = serde_json::from_value(json!({
                "prompt": format!("batch item {idx}"),
                "template": "recon",
                "allow_concurrent": true,
                "batch_id": batch_id,
                "batch_index": idx
            }))
            .unwrap();
            manager.submit_task(req).await.unwrap();
        }

        let fetched: BatchCheckpoint =
            get_json(port, &format!("/local/batches/{batch_id}"), timeout)
                .await
                .unwrap();
        assert_eq!(fetched.batch_id, batch_id);
        assert_eq!(fetched.status, "running");

        let listed: Vec<BatchCheckpoint> = get_json(port, "/local/batches", timeout).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].batch_id, batch_id);

        let cancelled: Value = post_json(
            port,
            &format!("/local/batches/{batch_id}/cancel"),
            &json!({"abort_inflight": true}),
            timeout,
        )
        .await
        .unwrap();
        assert_eq!(cancelled["batch_id"], batch_id);
        assert_eq!(cancelled["cancelled_task_ids"].as_array().unwrap().len(), 2);

        let after: BatchCheckpoint = get_json(port, &format!("/local/batches/{batch_id}"), timeout)
            .await
            .unwrap();
        assert_eq!(after.status, "cancelled");
        assert!(manager.task_tools.read().unwrap().is_empty());

        shutdown.cancel();
        handle.abort();
    }

    #[tokio::test]
    async fn batch_wait_wake_on_filters_intermediate_changes_and_returns_terminal_attention() {
        use gemlatch::local_http::{get_json, post_json};
        use gemlatch::tools::{McpServer, ToolOptions};

        let (temp, manager, _) = fixture();
        let key_file = temp.path().join("secret.key");
        let key = crate::auth::load_key(&key_file, false).unwrap();
        let server = McpServer::from_shared_with_registry(
            manager.current.clone(),
            manager.task_tools.clone(),
            ExecutionGuard::new(),
            ToolOptions {
                allow_shell_exec: false,
                enable_delegate: true,
                allow_read_image: false,
            },
        );
        let manager = Arc::new(manager);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shutdown = CancellationToken::new();
        let router = crate::server::app(server, manager.clone(), key, None, port, shutdown.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let batch_id = "batch_wait_wake";
        let timeout = Duration::from_secs(5);
        let mut checkpoint = BatchCheckpoint {
            schema_version: 1,
            batch_id: batch_id.into(),
            status: "running".into(),
            max_parallel: 2,
            ..Default::default()
        };
        checkpoint
            .items
            .push(gemlatch::runtime_state::BatchCheckpointItem {
                id: "one".into(),
                index: 0,
                status: "queued".into(),
                ..Default::default()
            });
        checkpoint
            .items
            .push(gemlatch::runtime_state::BatchCheckpointItem {
                id: "two".into(),
                index: 1,
                status: "queued".into(),
                ..Default::default()
            });
        post_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&checkpoint).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        let initial = get_json::<Value>(port, &format!("/local/batches/{batch_id}"), timeout)
            .await
            .unwrap();
        let token = gemlatch::runtime_state::RuntimeState::batch_state_token(
            &serde_json::from_value::<BatchCheckpoint>(initial).unwrap(),
        );

        let any_path = format!(
            "/local/batches/{batch_id}/wait?timeout_ms=2000&wake_on=any_change&after_token={token}"
        );
        let any_waiter =
            tokio::spawn(async move { get_json::<Value>(port, &any_path, timeout).await });
        let waiter = tokio::spawn({
            let batch_id = batch_id.to_owned();
            async move {
                get_json::<Value>(
                    port,
                    &format!(
                        "/local/batches/{batch_id}/wait?timeout_ms=2000&wake_on=terminal&after_token={token}"
                    ),
                    Duration::from_secs(4),
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        checkpoint.status = "running".into();
        checkpoint.items[0].status = "running".into();
        checkpoint.revision += 1;
        checkpoint.updated_at = gemlatch::clock::Utc::now().to_rfc3339();
        post_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&checkpoint).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !waiter.is_finished(),
            "terminal wait must not wake for a non-terminal item transition"
        );
        let any = any_waiter.await.unwrap().unwrap();
        assert_eq!(any["timed_out"], false, "{any}");
        assert_eq!(any["changed_items"], json!([0]), "{any}");

        checkpoint.items[1].status = "completed".into();
        checkpoint.items[1].exit_code = Some(0);
        checkpoint.revision += 1;
        checkpoint.updated_at = gemlatch::clock::Utc::now().to_rfc3339();
        post_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&checkpoint).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        let terminal = waiter.await.unwrap().unwrap();
        assert_eq!(terminal["timed_out"], false, "{terminal}");
        assert_eq!(terminal["wake_on"], "terminal");
        assert_eq!(terminal["changed_items"], json!([0, 1]), "{terminal}");
        assert_eq!(terminal["resync_required"], false, "{terminal}");
        let terminal_token = terminal["token"].as_str().unwrap().to_owned();
        let second_waiter = tokio::spawn({
            let batch_id = batch_id.to_owned();
            async move {
                get_json::<Value>(
                    port,
                    &format!(
                        "/local/batches/{batch_id}/wait?timeout_ms=300&wake_on=terminal&after_token={terminal_token}"
                    ),
                    Duration::from_secs(2),
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !second_waiter.is_finished(),
            "a previously completed item must not wake unchanged terminal waits"
        );
        let second = second_waiter.await.unwrap().unwrap();
        assert_eq!(second["timed_out"], true, "{second}");
        assert_eq!(second["changed_items"], json!([]), "{second}");

        let missing = "0".repeat(64);
        let expired = get_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}/wait?timeout_ms=100&wake_on=terminal&after_token={missing}"),
            timeout,
        )
        .await
        .unwrap();
        assert_eq!(expired["resync_required"], true, "{expired}");
        assert_eq!(expired["changed_items"], json!([0, 1]), "{expired}");
        assert_eq!(expired["timed_out"], false, "{expired}");

        checkpoint.status = "completed".into();
        checkpoint.revision += 1;
        checkpoint.merge_readiness = Some(
            serde_json::from_value(json!({
                "schema_version": 1,
                "available": true,
                "tasks": [{
                    "id": "two", "ready": true, "can_fast_forward": true,
                    "files": [], "overlapping_files": [], "conflict_files": [],
                    "reason": "legacy_preflight"
                }],
                "pairs": [], "direct_merge_candidates": ["two"], "suggested_order": ["two"],
                "different_bases": [], "merge_preflight_ms": 25
            }))
            .unwrap(),
        );
        post_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&checkpoint).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        let detail = get_json::<Value>(port, &format!("/local/batches/{batch_id}"), timeout)
            .await
            .unwrap();
        let waited = get_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}/wait?timeout_ms=0"),
            timeout,
        )
        .await
        .unwrap();
        let persisted = manager
            .runtime()
            .unwrap()
            .batch_progress(batch_id)
            .unwrap()
            .unwrap();
        assert!(persisted.merge_readiness.as_ref().unwrap().tasks[0].can_fast_forward);
        assert_eq!(waited["token"], RuntimeState::batch_state_token(&persisted));
        for readiness in [
            &detail["merge_readiness"],
            &waited["checkpoint"]["merge_readiness"],
        ] {
            assert_eq!(
                readiness["tasks"][0]["can_fast_forward"], false,
                "{readiness}"
            );
            assert_eq!(
                readiness["tasks"][0]["reason"],
                "stale_target_rerun_preflight"
            );
            assert_eq!(readiness["direct_merge_candidates"], json!([]));
        }

        shutdown.cancel();
        handle.abort();
    }

    #[tokio::test]
    async fn batch_checkpoint_redacts_manifest_json_and_item_patch_updates_atomically() {
        use gemlatch::local_http::{LocalHttpError, get_json, post_json};
        use gemlatch::runtime_state::BatchCheckpointItem;
        use gemlatch::tools::{McpServer, ToolOptions};

        let (temp, manager, _lease) = fixture();
        let key_file = temp.path().join("secret.key");
        let key = crate::auth::load_key(&key_file, false).unwrap();
        let server = McpServer::from_shared_with_registry(
            manager.current.clone(),
            manager.task_tools.clone(),
            ExecutionGuard::new(),
            ToolOptions {
                allow_shell_exec: false,
                enable_delegate: true,
                allow_read_image: false,
            },
        );
        let manager = Arc::new(manager);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shutdown = CancellationToken::new();
        let router = crate::server::app(server, manager.clone(), key, None, port, shutdown.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let timeout = Duration::from_secs(5);
        let batch_id = "batch_redact_patch_01";

        let missing = post_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}/item"),
            &json!({"index": 0, "status": "preparing"}),
            timeout,
        )
        .await;
        assert!(matches!(
            missing,
            Err(LocalHttpError::HttpStatus { status: 404, .. })
        ));

        let fake_secret = format!("{}{}", "ghp_", "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8");
        let cp = BatchCheckpoint {
            schema_version: 1,
            batch_id: batch_id.into(),
            status: "running".into(),
            max_parallel: 2,
            manifest_json: Some(json!({
                "tasks": [
                    { "id": "t0", "prompt": format!("Use token {fake_secret} to test") },
                    { "id": "t1", "prompt": "Untouched sibling" }
                ]
            })),
            items: vec![
                BatchCheckpointItem {
                    id: "t0".into(),
                    index: 0,
                    status: "preparing".into(),
                    send_phase: "not_sent".into(),
                    ..Default::default()
                },
                BatchCheckpointItem {
                    id: "t1".into(),
                    index: 1,
                    status: "queued".into(),
                    send_phase: "not_sent".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let saved: Value = post_json(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&cp).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        let cp_path = saved["checkpoint_path"].as_str().unwrap();
        let raw_on_disk = std::fs::read_to_string(cp_path).unwrap();
        assert!(
            !raw_on_disk.contains(&fake_secret),
            "secret in manifest_json must be redacted on disk"
        );
        assert!(
            raw_on_disk.contains("[REDACTED"),
            "expected redaction marker on disk, got: {raw_on_disk}"
        );

        let patched: Value = post_json(
            port,
            &format!("/local/batches/{batch_id}/item"),
            &json!({
                "index": 0,
                "task_id": "task_20261215_000001_abcdef",
                "target_id": "TAB_7",
                "status": "running",
                "send_phase": "sending",
                "worker_pid": 4242,
                "process_identity": "pid-ident-4242"
            }),
            timeout,
        )
        .await
        .unwrap();
        assert_eq!(patched["updated"], true);

        let fetched: BatchCheckpoint =
            get_json(port, &format!("/local/batches/{batch_id}"), timeout)
                .await
                .unwrap();
        assert_eq!(
            fetched.items[0].task_id.as_deref(),
            Some("task_20261215_000001_abcdef")
        );
        assert_eq!(fetched.manifest_hash, fetched.saved_manifest_hash());
        assert_eq!(fetched.items[0].target_id.as_deref(), Some("TAB_7"));
        assert_eq!(fetched.items[0].status, "running");
        assert_eq!(fetched.items[0].send_phase, "sending");
        assert_eq!(fetched.items[0].worker_pid, Some(4242));
        assert_eq!(
            fetched.items[0].process_identity.as_deref(),
            Some("pid-ident-4242")
        );
        assert!(!fetched.items[0].updated_at.is_empty());
        assert_eq!(fetched.items[1].status, "queued");
        assert_eq!(fetched.items[1].send_phase, "not_sent");
        assert!(fetched.items[1].task_id.is_none());

        shutdown.cancel();
        handle.abort();
    }

    #[tokio::test]
    async fn batch_submit_anti_recursion_depth_and_active_worker_guard() {
        use gemlatch::local_http::{LocalHttpError, post_json};
        use gemlatch::tools::{McpServer, ToolOptions};

        let (temp, manager, _) = fixture();
        let key_file = temp.path().join("secret.key");
        let key = crate::auth::load_key(&key_file, false).unwrap();
        let server = McpServer::from_shared_with_registry(
            manager.current.clone(),
            manager.task_tools.clone(),
            ExecutionGuard::new(),
            ToolOptions {
                allow_shell_exec: false,
                enable_delegate: true,
                allow_read_image: false,
            },
        );
        let manager = Arc::new(manager);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shutdown = CancellationToken::new();
        let router = crate::server::app(server, manager.clone(), key, None, port, shutdown.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let timeout = Duration::from_secs(5);
        let err = post_json::<Value>(
            port,
            "/local/batches:submit",
            &json!({
                "depth": 1,
                "manifest": {
                    "tasks": [{ "id": "t1", "prompt": "recon", "template": "recon" }]
                }
            }),
            timeout,
        )
        .await
        .unwrap_err();
        match err {
            LocalHttpError::HttpStatus { status, body } => {
                assert_eq!(status, 403);
                assert!(body.contains("recursion_depth_exceeded"), "{body}");
            }
            other => panic!("expected 403 HttpStatus, got {other:?}"),
        }

        let err = post_json::<Value>(
            port,
            "/local/batches:submit",
            &json!({
                "manifest": {
                    "depth": 2,
                    "tasks": [{ "id": "t1", "prompt": "recon", "template": "recon" }]
                }
            }),
            timeout,
        )
        .await
        .unwrap_err();
        match err {
            LocalHttpError::HttpStatus { status, body } => {
                assert_eq!(status, 403);
                assert!(body.contains("recursion_depth_exceeded"), "{body}");
            }
            other => panic!("expected 403 HttpStatus, got {other:?}"),
        }

        let req: SubmitTaskRequest = serde_json::from_value(json!({
            "prompt": "active worker",
            "template": "recon",
            "allow_concurrent": true,
        }))
        .unwrap();
        let submitted = manager.submit_task(req).await.unwrap();
        let active_id = submitted["task_id"].as_str().unwrap().to_owned();

        let err = post_json::<Value>(
            port,
            "/local/batches:submit",
            &json!({
                "caller_task_id": active_id,
                "manifest": {
                    "tasks": [{ "id": "t1", "prompt": "recon", "template": "recon" }]
                }
            }),
            timeout,
        )
        .await
        .unwrap_err();
        match err {
            LocalHttpError::HttpStatus { status, body } => {
                assert_eq!(status, 403);
                assert!(body.contains("worker_recursion_blocked"), "{body}");
            }
            other => panic!("expected 403 HttpStatus, got {other:?}"),
        }

        let err = post_json::<Value>(
            port,
            "/local/batches:submit",
            &json!({
                "manifest": {
                    "task_id": active_id,
                    "tasks": [{ "id": "t1", "prompt": "recon", "template": "recon" }]
                }
            }),
            timeout,
        )
        .await
        .unwrap_err();
        match err {
            LocalHttpError::HttpStatus { status, body } => {
                assert_eq!(status, 403);
                assert!(body.contains("worker_recursion_blocked"), "{body}");
            }
            other => panic!("expected 403 HttpStatus, got {other:?}"),
        }

        shutdown.cancel();
        handle.abort();
    }

    #[tokio::test]
    async fn batch_origin_persists_across_upsert_and_cancel() {
        use gemlatch::local_http::{get_json, post_json};
        use gemlatch::tools::{McpServer, ToolOptions};

        let (temp, manager, _) = fixture();
        let key_file = temp.path().join("secret.key");
        let key = crate::auth::load_key(&key_file, false).unwrap();
        let server = McpServer::from_shared_with_registry(
            manager.current.clone(),
            manager.task_tools.clone(),
            ExecutionGuard::new(),
            ToolOptions {
                allow_shell_exec: false,
                enable_delegate: true,
                allow_read_image: false,
            },
        );
        let manager = Arc::new(manager);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shutdown = CancellationToken::new();
        let router = crate::server::app(server, manager.clone(), key, None, port, shutdown.clone());
        let handle = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        let timeout = Duration::from_secs(5);
        let batch_id = "batch_origin_01";
        let cp = BatchCheckpoint {
            schema_version: 2,
            batch_id: batch_id.into(),
            status: "running".into(),
            origin: BatchOrigin::WebLead,
            max_parallel: 2,
            scheduler_id: Some("sched_1".into()),
            ..Default::default()
        };
        let saved: Value = post_json(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&cp).unwrap(),
            timeout,
        )
        .await
        .unwrap();
        let rev = saved["revision"].as_u64().unwrap();

        let mut updated = cp.clone();
        updated.origin = BatchOrigin::LocalHost;
        updated.revision = rev;
        post_json::<Value>(
            port,
            &format!("/local/batches/{batch_id}"),
            &serde_json::to_value(&updated).unwrap(),
            timeout,
        )
        .await
        .unwrap();

        let fetched: BatchCheckpoint =
            get_json(port, &format!("/local/batches/{batch_id}"), timeout)
                .await
                .unwrap();
        assert_eq!(fetched.origin, BatchOrigin::WebLead);

        let cancelled: Value = post_json(
            port,
            &format!("/local/batches/{batch_id}/cancel"),
            &json!({ "abort_inflight": true, "cancelled_by": "local_host" }),
            timeout,
        )
        .await
        .unwrap();
        assert_eq!(cancelled["origin"], "web_lead");
        assert_eq!(cancelled["cancelled_by"], "local_host");

        shutdown.cancel();
        handle.abort();
    }

    #[tokio::test]
    async fn global_worker_limit_caps_active_workers_and_wakes_waiter_on_completion() {
        let (_temp, mut manager, _) = fixture();
        manager.max_global_workers = 2;
        let manager = Arc::new(manager);
        let bus = manager.current_tools().task_bus().unwrap();

        let mut task_ids = Vec::new();
        for idx in 0..2 {
            let req: SubmitTaskRequest = serde_json::from_value(json!({
                "prompt": format!("worker {idx}"),
                "template": "recon",
                "allow_concurrent": true,
            }))
            .unwrap();
            let resp = manager.submit_task(req).await.unwrap();
            task_ids.push(resp["task_id"].as_str().unwrap().to_owned());
        }
        assert_eq!(bus.active_task_count(), 2);

        let immediate_req: SubmitTaskRequest = serde_json::from_value(json!({
            "prompt": "worker immediate",
            "template": "recon",
            "allow_concurrent": true,
            "wait_for_global_slot": false,
        }))
        .unwrap();
        let (status, _) = manager.submit_task(immediate_req).await.unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);

        let wait_manager = Arc::clone(&manager);
        let waiter = tokio::spawn(async move {
            let wait_req: SubmitTaskRequest = serde_json::from_value(json!({
                "prompt": "worker waiting",
                "template": "recon",
                "allow_concurrent": true,
                "wait_for_global_slot": true,
            }))
            .unwrap();
            wait_manager.submit_task(wait_req).await
        });

        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(bus.active_task_count(), 2);
        assert!(!waiter.is_finished(), "waiter must stay blocked at cap");

        let started = std::time::Instant::now();
        bus.cancel_with_transition(&task_ids[0]).unwrap();
        let waited_resp = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("waiter should wake immediately when slot frees")
            .unwrap()
            .unwrap();
        assert!(waited_resp["task_id"].as_str().is_some());
        assert!(
            started.elapsed() < Duration::from_millis(1_000),
            "expected prompt wakeup, took {:?}",
            started.elapsed()
        );
        assert_eq!(bus.active_task_count(), 2);
    }
}
