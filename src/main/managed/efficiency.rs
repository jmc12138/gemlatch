use super::*;
use gemlatch::clock::{DateTime, TimeDelta, Utc};

const RECENT_BATCHES: usize = 12;
const HISTORY_WINDOW_SECS: i64 = 12 * 3600;

#[derive(Default, Debug, Clone, Copy)]
struct HistorySample {
    completed: usize,
    failures: usize,
    cooldowns: usize,
    clean_parallel_width: usize,
}

fn history_ceiling(sample: HistorySample, cap: usize) -> usize {
    let n = sample.completed.saturating_add(sample.failures);
    let recommended = if sample.cooldowns > 0
        || (n >= 4 && sample.failures.saturating_mul(4) >= n)
    {
        1
    } else if sample.completed >= 8 && sample.clean_parallel_width >= 3 {
        4
    } else if sample.completed >= 4 && sample.clean_parallel_width >= 2 {
        3
    } else {
        2
    };
    recommended.min(cap).max(1)
}

fn summarize_history(runtime: &RuntimeState) -> std::io::Result<HistorySample> {
    let cutoff = Utc::now() - TimeDelta::seconds(HISTORY_WINDOW_SECS);
    let mut sample = HistorySample::default();
    for cp in runtime.recent_batch_progress(RECENT_BATCHES)? {
        let Ok(at) = DateTime::parse_from_rfc3339(&cp.updated_at) else { continue };
        if at < cutoff { continue; }
        if !matches!(cp.status.as_str(), "completed" | "partial" | "failed" | "paused") {
            continue;
        }
        let mut successful_models = 0;
        let mut clean = true;
        for item in &cp.items {
            if item.send_phase != "sent" { continue; }
            if item.metrics.rate_limit_events > 0 || item.status == "rate_limited" {
                sample.cooldowns += 1;
                clean = false;
            }
            if matches!(item.status.as_str(), "timed_out" | "failed" | "completed_unreported") {
                sample.failures += 1;
                clean = false;
            }
            if item.status != "completed" { continue; }
            let Some(id) = item.task_id.as_deref() else { continue };
            let Ok(Some(report)) = runtime.completed_report(id) else { continue };
            if report.web_model.as_deref().is_some_and(|v| !v.trim().is_empty()) {
                sample.completed += 1;
                successful_models += 1;
            }
        }
        if clean && cp.status == "completed" && successful_models >= 2 {
            sample.clean_parallel_width = sample.clean_parallel_width.max(cp.max_parallel.min(successful_models));
        }
    }
    Ok(sample)
}

#[doc = " Respect explicit operator ceilings. Adapt only on local measured outcomes;"]
#[doc = " this is not a provider quota estimate and never bypasses cooldowns."]
pub(super) fn adaptive_policy(runtime: &RuntimeState, max_workers: usize) -> AdvicePolicy {
    let mut policy = AdvicePolicy::from_environment(max_workers);
    let Ok(sample) = summarize_history(runtime) else { return policy };
    let ceiling = history_ceiling(sample, policy.global_ceiling);
    let configured = policy.source == "environment_overrides";
    if configured {
        policy.deep_ceiling = policy.deep_ceiling.min(ceiling);
    } else {
        policy.deep_ceiling = ceiling;
    }
    if sample.cooldowns > 0 || (sample.completed + sample.failures >= 4 &&
        sample.failures.saturating_mul(4) >= sample.completed + sample.failures)
    {
        policy.standard_ceiling = policy.standard_ceiling.min(1);
        policy.unknown_ceiling = policy.unknown_ceiling.min(1);
        policy.deep_ceiling = policy.deep_ceiling.min(1);
    }
    policy.source = format!("{}+recent_outcomes", policy.source);
    policy
}

fn logical_manifest(value: &Value) -> Option<Value> {
    let encoded = value.to_string();
    if encoded.contains("[REDACTED") { return None; }
    let mut normalized = value.clone();
    let object = normalized.as_object_mut()?;
    object.remove("batch_id");
    object.remove("max_parallel");
    Some(normalized)
}

fn same_logical_work(current: &BatchCheckpoint, existing: &BatchCheckpoint) -> bool {
    current.batch_id != existing.batch_id
        && current.origin == existing.origin
        && current.workspace_root == existing.workspace_root
        && matches!(existing.status.as_str(), "queued" | "running")
        && current.manifest_json.as_ref().and_then(logical_manifest)
            .zip(existing.manifest_json.as_ref().and_then(logical_manifest))
            .is_some_and(|(a,b)| a == b)
}

#[doc = " Reads only presently active checkpoints, under the gateway batch-update lock."]
pub(super) fn active_duplicate(runtime: &RuntimeState, candidate: &BatchCheckpoint) -> std::io::Result<Option<BatchCheckpoint>> {
    if candidate.manifest_json.as_ref().and_then(logical_manifest).is_none() {
        return Ok(None);
    }
    for id in runtime.active_batch_ids()? {
        if id == candidate.batch_id { continue; }
        if let Some(existing) = runtime.batch_checkpoint(&id)? {
            if same_logical_work(candidate, &existing) {
                return runtime.batch_progress(&id);
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn measured_neon_history_adapts_within_cap() {
        assert_eq!(history_ceiling(HistorySample::default(), 4), 2);
        assert_eq!(history_ceiling(HistorySample { completed: 8, clean_parallel_width: 3, ..Default::default() }, 4), 4);
        assert_eq!(history_ceiling(HistorySample { completed: 5, clean_parallel_width: 2, ..Default::default() }, 4), 3);
        assert_eq!(history_ceiling(HistorySample { completed: 10, cooldowns: 1, ..Default::default() }, 4), 1);
        assert_eq!(history_ceiling(HistorySample { completed: 2, failures: 2, ..Default::default() }, 4), 1);
        assert_eq!(history_ceiling(HistorySample { completed: 10, clean_parallel_width: 4, ..Default::default() }, 2), 2);
    }

    #[test]
    fn summarize_history_counts_non_neon_completed_models() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = RuntimeState::open(dir.path(), 43130).unwrap();
        let now = Utc::now().to_rfc3339();
        let mut items = Vec::new();
        for idx in 0..4 {
            let tid = format!("t_{idx:032x}");
            runtime.set_completed_report(&gemlatch::delegate::DelegateReport {
                task_id: tid.clone(),
                status: gemlatch::task_bus::TaskStatus::Completed,
                exit_code: 0,
                exit_reason: "completed".into(),
                web_model: Some("Carbon".into()),
                ..Default::default()
            }).unwrap();
            items.push(gemlatch::runtime_state::BatchCheckpointItem {
                id: format!("item{idx}"),
                index: idx,
                task_id: Some(tid),
                status: "completed".into(),
                send_phase: "sent".into(),
                ..Default::default()
            });
        }
        let cp = BatchCheckpoint {
            schema_version: 2,
            batch_id: "b_carbon_hist".into(),
            status: "completed".into(),
            max_parallel: 4,
            updated_at: now,
            items,
            ..Default::default()
        };
        runtime.set_batch_checkpoint(&cp).unwrap();
        let sample = summarize_history(&runtime).unwrap();
        assert_eq!(sample.completed, 4);
        assert_eq!(sample.clean_parallel_width, 4);
        assert_eq!(history_ceiling(sample, 4), 3);
    }
    #[test]
    fn duplicate_receipt_finds_existing_durable_active_record() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = RuntimeState::open(dir.path(), 43129).unwrap();
        let mut existing = BatchCheckpoint { schema_version: 2, batch_id: "old-durable".into(), status: "queued".into(), workspace_root: Some(PathBuf::from("workspace")), manifest_json: Some(json!({"batch_id":"old-durable","tasks":[{"id":"a","prompt":"exact"}]})), ..Default::default() };
        runtime.prepare_batch_manifest(&mut existing).unwrap();
        runtime.set_batch_checkpoint(&existing).unwrap();
        let candidate = BatchCheckpoint { batch_id: "new-durable".into(), workspace_root: existing.workspace_root.clone(), manifest_json: Some(json!({"batch_id":"new-durable","tasks":[{"id":"a","prompt":"exact"}]})), ..Default::default() };
        let found=active_duplicate(&runtime,&candidate).unwrap().unwrap();
        assert_eq!(found.batch_id, "old-durable");
        existing.status="completed".into();
        runtime.set_batch_checkpoint(&existing).unwrap();
        assert!(active_duplicate(&runtime,&candidate).unwrap().is_none());
    }

    #[test]
    fn duplicate_matches_only_same_active_logical_work() {
        let current = BatchCheckpoint { batch_id: "new".into(), workspace_root: Some(PathBuf::from("root")), manifest_json: Some(json!({"batch_id":"new","max_parallel":4,"tasks":[{"id":"a","prompt":"same"}]})), ..Default::default() };
        let mut existing = BatchCheckpoint { batch_id: "old".into(), status: "running".into(), workspace_root: current.workspace_root.clone(), manifest_json: Some(json!({"batch_id":"old","max_parallel":2,"tasks":[{"id":"a","prompt":"same"}]})), ..Default::default() };
        assert!(same_logical_work(&current, &existing));
        existing.status = "completed".into();
        assert!(!same_logical_work(&current, &existing));
        existing.status = "queued".into();
        existing.manifest_json = Some(json!({"batch_id":"old","tasks":[{"id":"a","prompt":"different"}]}));
        assert!(!same_logical_work(&current, &existing));
        assert!(logical_manifest(&json!({"prompt":"[REDACTED...]"})).is_none());
    }
}
