use super::*;
use gemlatch::runtime_state::{BATCH_CHECKPOINT_SCHEMA_VERSION, BatchCheckpointItem, WorkspaceLock};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResumeRequest {
    dry_run: Option<bool>,
    expected_revision: Option<u64>,
    expected_state_token: Option<String>,
    blocker_resolved: Option<bool>,
}

fn conflict(message: impl std::fmt::Display) -> HttpError {
    error(StatusCode::CONFLICT, "batch_resume_blocked", message)
}

// This is only a conservative preview. The durable scheduler independently
// reconciles task IDs, gateway reports and send phases before dispatching.
fn candidate(item: &BatchCheckpointItem) -> bool {
    if item.status == "completed"
        || item.exit_code == Some(EXIT_COMPLETED)
        || item.retained_worktree.is_some()
        || item.send_phase != "not_sent"
    {
        return false;
    }
    match item.task_id {
        None => matches!(item.status.as_str(), "queued" | "skipped" | "paused" | "preparing" | "needs_human"),
        Some(_) => matches!(item.status.as_str(), "preparing" | "needs_human" | "rate_limited"),
    }
}

pub(super) async fn resume_batch(
    State(state): State<LocalAppState>,
    AxumPath(batch_id): AxumPath<String>,
    Json(request): Json<ResumeRequest>,
) -> HttpResult<Json<Value>> {
    validate_batch_id(&batch_id)
        .map_err(|err| error(StatusCode::BAD_REQUEST, "invalid_batch_id", err))?;
    let runtime = state.manager.runtime()?.clone();
    let _update = runtime.batch_update.lock().await;
    let cp = runtime.batch_checkpoint(&batch_id).map_err(internal)?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "batch_not_found", "No saved batch checkpoint"))?;
    if cp.origin != BatchOrigin::LocalHost {
        return Err(error(StatusCode::FORBIDDEN, "batch_origin_mismatch", "Only local-host batches are eligible for this tool"));
    }
    if cp.status != "paused" {
        return Err(conflict(format!("Only paused batches may resume; current status: {}", cp.status)));
    }
    if cp.batch_id != batch_id
        || !(1..=BATCH_CHECKPOINT_SCHEMA_VERSION).contains(&cp.schema_version)
        || cp.manifest_json.is_none()
        || (cp.schema_version >= 2 && cp.manifest_hash != cp.saved_manifest_hash())
    {
        return Err(conflict("Saved checkpoint identity, schema or manifest hash is invalid"));
    }
    let manifest: BatchManifest = serde_json::from_value(cp.manifest_json.clone().unwrap())
        .map_err(|_| conflict("Saved batch manifest is invalid"))?;
    if cp.items.is_empty() || manifest.tasks.len() != cp.items.len() {
        return Err(conflict("Saved batch task count does not match its manifest"));
    }
    // Use the same token as batch_status/batch_wait (the progress record
    // excludes an externally stored manifest).
    let progress = runtime.batch_progress(&batch_id).map_err(internal)?
        .ok_or_else(|| conflict("Checkpoint disappeared"))?;
    let token = RuntimeState::batch_state_token(&progress);
    let dry_run = request.dry_run.unwrap_or(true);
    if request.expected_revision.is_some_and(|revision| revision != cp.revision)
        || request.expected_state_token.as_ref().is_some_and(|expected| expected != &token)
    {
        return Err(conflict("Checkpoint changed; fetch a fresh batch_resume dry run"));
    }
    if !dry_run && (request.expected_revision.is_none() || request.expected_state_token.is_none()) {
        return Err(error(StatusCode::BAD_REQUEST, "batch_resume_revision_required",
            "Run batch_resume with dry_run=true first, then pass its revision and state_token with dry_run=false"));
    }

    let (already_requested, other_launch) = {
        let launches = state.batch_scheduler_launches.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        (launches.contains(&batch_id), !launches.is_empty())
    };
    if already_requested {
        return Ok(Json(json!({
            "batch_id": batch_id, "status": cp.status, "revision": cp.revision, "state_token": token,
            "resume_requested": true, "already_requested": true
        })));
    }
    let items = cp.items.iter().filter(|item| candidate(item)).count();
    let preserved = cp.items.len() - items;
    let human_blocker = cp.paused_reason.as_deref() != Some("rate_limited")
        && cp.paused_reason.as_deref() != Some("gateway_unreachable");
    let mut blockers = Vec::<String>::new();
    if items == 0 {
        blockers.push("no_items_eligible_for_reconciliation".into());
    }
    if human_blocker && !request.blocker_resolved.unwrap_or(false) {
        blockers.push("review_pause_reason_and_confirm_blocker_resolved".into());
    }
    if other_launch {
        blockers.push("another_batch_scheduler_is_launching_or_running".into());
    }
    // The cached history is lightweight and also covers CLI schedulers
    // not started by this gateway instance.
    let summaries = runtime.list_batch_summaries().map_err(internal)?;
    if summaries.iter().any(|summary| {
        let Ok(value) = serde_json::to_value(summary) else { return true; };
        value.get("batch_id").and_then(Value::as_str) != Some(batch_id.as_str())
            && matches!(value.get("status").and_then(Value::as_str), Some("queued" | "running"))
    }) {
        blockers.push("another_batch_is_queued_or_running".into());
    }
    if cp.scheduler_pid.is_some_and(|pid| worker_may_be_alive(pid, cp.scheduler_identity.as_deref())) {
        blockers.push("previous_scheduler_is_still_alive".into());
    }
    if cp.items.iter().any(|item| item.worker_pid.is_some_and(|pid| worker_may_be_alive(pid, item.process_identity.as_deref()))) {
        blockers.push("previous_worker_is_still_alive".into());
    }

    let active_ids = state.manager.current_tools().task_bus()
        .map(|bus| bus.active_task_ids()).unwrap_or_default();
    let leases = runtime.all_leases().map_err(internal)?;
    if cp.items.iter().filter_map(|item| item.task_id.as_ref()).any(|task_id|
        active_ids.iter().any(|id| id == task_id)
        || leases.iter().any(|lease| &lease.task_id == task_id && !lease.orphaned())
    ) {
        blockers.push("previous_task_is_still_active_or_leased".into());
    }

    let mut retry_after_sec = cp.cooldown_until_unix.unwrap_or(0).saturating_sub(unix_now());
    if let Some(seconds) = runtime.cooldowns().map_err(internal)?.get("*") {
        retry_after_sec = retry_after_sec.max(*seconds);
    }
    if retry_after_sec > 0 {
        blockers.push("quota_cooldown_active".into());
    }

    // An external CLI scheduler may own the same batch even before its PID
    // reaches the checkpoint. The real scheduler reacquires this OS lock.
    match WorkspaceLock::acquire_batch(state.port, &batch_id) {
        Ok(lock) => drop(lock),
        Err(_) => blockers.push("batch_scheduler_lock_is_unavailable".into()),
    }
    if !dry_run && blockers.is_empty() {
        launch_batch_scheduler(&state, runtime.clone(), &batch_id, 9222).await?;
    }
    Ok(Json(json!({
        "batch_id": batch_id, "status": cp.status, "revision": cp.revision, "state_token": token,
        "dry_run": dry_run, "resume_requested": !dry_run && blockers.is_empty(),
        "eligible_for_scheduler_reconciliation": items, "preserved_without_replay": preserved,
        "paused_reason": cp.paused_reason, "retry_after_sec": retry_after_sec, "blockers": blockers,
        "note": "Scheduler revalidates task state before dispatch. Completed, retained and unknown-send items are never replayed. Observe batch_status after launch."
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_only_reconciles_known_not_sent() {
        let mut item = BatchCheckpointItem { status: "queued".into(), send_phase: "not_sent".into(), ..Default::default() };
        assert!(candidate(&item));
        item.send_phase = "sent".into();
        assert!(!candidate(&item));
        item.send_phase = "send_state_unknown".into();
        assert!(!candidate(&item));
        item.send_phase = "not_sent".into();
        item.exit_code = Some(EXIT_COMPLETED);
        assert!(!candidate(&item));
        item.exit_code = None;
        item.retained_worktree = Some(PathBuf::from("retained"));
        assert!(!candidate(&item));
        item.retained_worktree = None;
        item.task_id = Some("previous".into());
        assert!(!candidate(&item));
        item.status = "needs_human".into();
        assert!(candidate(&item));
        item.task_id = None;
        assert!(candidate(&item));
        item.send_phase = "sent".into();
        assert!(!candidate(&item));
        item.send_phase = "not_sent".into();
        item.status = "running".into();
        assert!(!candidate(&item));
    }
}
