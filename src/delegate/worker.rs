use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::process::{Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::time::Instant;

use crate::gemini_dom::web_model_matches;
use crate::local_http::{LocalHttpError, get_json, post_json};
use crate::runtime_state::{normalize_model, validate_task_id};
use crate::task_bus::TaskStatus;

use super::report::emit_report;
use super::session::{TaskEnvelope, classify_http_error};
use super::watchdog::{PreparedDelegate, execute_prepared, prepare_delegate};
use super::{
    DelegateError, DelegateErrorKind, DelegateOptions, DelegateReport, EXIT_LOCAL_ERROR,
    EXIT_TIMED_OUT, MAX_COMPACT_REPORT_BYTES, OutputFormat, emit_error_json,
};

const MAX_WORKER_PACKET: usize = 2 * 1024 * 1024;
const HEARTBEAT_REQUEST_TIMEOUT: Duration = Duration::from_secs(4);
const HEARTBEAT_RETRY_DELAYS_MS: [u64; 6] = [250, 1000, 2000, 4000, 4000, 4000];

pub(super) async fn run_managed_foreground(
    opts: DelegateOptions,
) -> Result<DelegateReport, DelegateError> {
    let prepared = Box::pin(prepare_delegate(opts)).await?;
    Box::pin(finish(prepared)).await
}

pub(super) async fn run_managed(
    opts: DelegateOptions,
) -> Result<Option<DelegateReport>, DelegateError> {
    if !opts.detach {
        return Box::pin(run_managed_foreground(opts)).await.map(Some);
    }
    let prepared = Box::pin(prepare_delegate(opts)).await?;
    let id = &prepared.submitted.task_id;
    match spawn_worker(&prepared) {
        Ok(pid) => {
            let mut receipt = json!({"task_id": id, "status": "running", "worker_pid": pid, "session_url": prepared.session_url()});
            if receipt.to_string().len() >= prepared.opts.max_stdout_bytes {
                receipt.as_object_mut().unwrap().remove("session_url");
            }
            println!("{receipt}");
            Ok(None)
        }
        Err(error) => {
            let err = DelegateError::new(
                DelegateErrorKind::LocalError,
                format!("cannot start delegate worker: {error}"),
            );
            let _ = Box::pin(finish_remote(prepared.opts.port, &failure_report(id, &err))).await;
            Err(err)
        }
    }
}

fn spawn_worker(prepared: &PreparedDelegate) -> io::Result<u32> {
    let packet = serde_json::to_vec(prepared)?;
    if packet.len() > MAX_WORKER_PACKET {
        return Err(io::Error::other(
            "delegate worker options exceed the local packet limit",
        ));
    }
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["delegate-worker", "--task-id", &prepared.submitted.task_id])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::Foundation::{
            HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation,
        };
        use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, DETACHED_PROCESS};
        for handle in [
            io::stdin().as_raw_handle(),
            io::stdout().as_raw_handle(),
            io::stderr().as_raw_handle(),
        ] {
            if !handle.is_null()
                && handle != INVALID_HANDLE_VALUE
                && unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0) } == 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        command.creation_flags(CREATE_NO_WINDOW | DETACHED_PROCESS);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
    }
    let mut child = command.spawn()?;
    let write = child
        .stdin
        .take()
        .expect("piped worker stdin")
        .write_all(&packet);
    if let Err(error) = write {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    Ok(child.id())
}

pub async fn run_delegate_worker(id: &str) -> i32 {
    if validate_task_id(id).is_err() {
        return EXIT_LOCAL_ERROR;
    }
    let mut bytes = Vec::new();
    let worker_input = io::stdin()
        .lock()
        .take(MAX_WORKER_PACKET as u64 + 1)
        .read_to_end(&mut bytes);
    if worker_input.is_err() || bytes.len() > MAX_WORKER_PACKET {
        return EXIT_LOCAL_ERROR;
    }
    let Ok(prepared) = serde_json::from_slice::<PreparedDelegate>(&bytes) else {
        return EXIT_LOCAL_ERROR;
    };
    if prepared.submitted.task_id != id || prepared.opts.managed.is_none() {
        return EXIT_LOCAL_ERROR;
    }
    match Box::pin(finish(prepared)).await {
        Ok(report) => report.exit_code,
        Err(error) => error.kind.exit_code(),
    }
}

fn transient(error: &LocalHttpError) -> bool {
    matches!(
        error,
        LocalHttpError::Io(_)
            | LocalHttpError::Timeout(_)
            | LocalHttpError::HttpStatus {
                status: 500..=599,
                ..
            }
    )
}

async fn refresh_worker_raw(port: u16, id: &str) -> Result<(), LocalHttpError> {
    let path = format!("/local/tasks/{id}/worker");
    let body = json!({"pid":std::process::id()});
    let mut result = post_json::<Value>(port, &path, &body, HEARTBEAT_REQUEST_TIMEOUT).await;
    for delay in HEARTBEAT_RETRY_DELAYS_MS {
        if !result.as_ref().err().is_some_and(transient) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(delay)).await;
        result = post_json(port, &path, &body, HEARTBEAT_REQUEST_TIMEOUT).await;
    }
    result.map(drop)
}
async fn refresh_worker(port:u16,id:&str)->Result<(),DelegateError>{
    refresh_worker_raw(port,id).await.map_err(|e|classify_http_error(&e,"managed worker heartbeat"))
}
fn active_progress_grace(env:&TaskEnvelope,id:&str,previous_calls:u64,used:bool,now:u64)->bool{
    !used&&env.task.task_id==id&&!env.task.status.is_terminal()&&env.mcp_heartbeat.completed_calls>previous_calls&&
        crate::runtime_state::recent_worker_business_progress(&env.mcp_heartbeat,now)
}
async fn monitor_worker(port: u16, id: &str) -> DelegateError {
    let path=format!("/local/tasks/{id}");
    let mut previous_calls=0;
    let mut grace_used=false;
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        if let Err(error)=refresh_worker_raw(port,id).await{
            if transient(&error)
                && let Ok(env)=get_json::<TaskEnvelope>(port,&path,Duration::from_secs(3)).await
                && active_progress_grace(&env,id,previous_calls,grace_used,crate::runtime_state::unix_now()){
                previous_calls=env.mcp_heartbeat.completed_calls;
                grace_used=true;
                continue;
            }
            return classify_http_error(&error,"managed worker heartbeat");
        }
        grace_used=false;
        if let Ok(env)=get_json::<TaskEnvelope>(port,&path,Duration::from_secs(3)).await
            && env.task.task_id==id{
            previous_calls=env.mcp_heartbeat.completed_calls;
            if matches!(env.task.status,TaskStatus::Cancelled|TaskStatus::TimedOut){
                return DelegateError::new(DelegateErrorKind::LocalError,"managed worker cancelled by gateway");
            }
        }
    }
}

async fn finish(prepared: PreparedDelegate) -> Result<DelegateReport, DelegateError> {
    let port = prepared.opts.port;
    let id = prepared.submitted.task_id.clone();
    let override_path = prepared.opts.report_path.clone();let cdp_port=prepared.opts.cdp_port;
    refresh_worker(port, &id).await?;
    let mut execution = Box::pin(execute_prepared(prepared));
    let outcome = tokio::select! {
        result=&mut execution=>result,
        error=Box::pin(monitor_worker(port,&id))=>Err(error),
    };
    drop(execution);
    let mut report = match outcome {
        Ok(report) => report,
        Err(error) => failure_report(&id, &error),
    };
    report.report_copy_pending_since = override_path
        .as_ref()
        .map(|_| crate::runtime_state::unix_now());
    let mut report = Box::pin(finish_remote(port, &report)).await?;
    if let (Some(target), Some(source)) = (override_path, report.report_path.as_deref()) {
        let error = super::save_report_copy_result(std::path::Path::new(source), &target, None)
            .err()
            .map(|e| format!("could not copy the report to --report-path: {e}"));
        let path = format!("/local/tasks/{id}/report-copy");
        let payload = json!({"error":error});
        let mut result = post_json(port, &path, &payload, Duration::from_secs(5)).await;
        if result.as_ref().err().is_some_and(transient) {
            result = post_json(port, &path, &payload, Duration::from_secs(5)).await;
        }
        match result {
            Ok(saved) => report = saved,
            Err(e) => {
                report.report_copy_error =
                    Some(error.unwrap_or_else(|| {
                        format!("could not confirm report copy with gateway: {e}")
                    }))
            }
        }
    }
    if report.send_phase.as_deref()==Some("sent") && report.report_copy_pending_since.is_none() {
        if let (Some(target),Some(chat),Some(path))=(report.target_id.as_deref(),report.chat_url.as_deref(),report.report_path.as_deref()) {
            if let Err(e)=super::session::persist_fixed_lane_chat(cdp_port,target,&id,chat,path).await {eprintln!("gemlatch: finalized fixed lane receipt failed: {e}");}
        }
    } else if report.send_phase.as_deref()==Some("not_sent") {
        if let Err(e)=super::session::release_fixed_unsent(cdp_port,&id).await {eprintln!("gemlatch: fixed lane unsent settlement failed: {e}");}
    }
    Ok(report)
}

fn failure_report(id: &str, error: &DelegateError) -> DelegateReport {
    let status = match error.kind {
        DelegateErrorKind::RateLimited => TaskStatus::RateLimited,
        DelegateErrorKind::HumanRequired => TaskStatus::NeedsHuman,
        _ => TaskStatus::Failed,
    };
    DelegateReport {
        task_id: id.to_owned(),
        status,
        exit_code: error.kind.exit_code(),
        exit_reason: error.kind.reason().into(),
        summary: error.message.clone(),
        action_required: (error.kind == DelegateErrorKind::HumanRequired).then(|| error.message.clone()),
        retry_after_sec: error.retry_after_sec,
        send_phase: error.send_phase.clone(),
        ..Default::default()
    }
}

fn exact_finish_receipt(expected:&DelegateReport,env:TaskEnvelope)->Option<DelegateReport>{
    let saved=env.delegate_report?;
    if env.task.task_id!=expected.task_id||saved.task_id!=expected.task_id||!saved.status.is_terminal()||
        saved.status!=env.task.status||saved.report_path.is_none()||
        expected.send_phase.as_ref().is_some_and(|phase|saved.send_phase.as_ref()!=Some(phase))||
        expected.target_id.as_ref().is_some_and(|target|saved.target_id.as_ref()!=Some(target))||
        expected.chat_url.as_ref().is_some_and(|chat|saved.chat_url.as_ref()!=Some(chat)){return None;}
    Some(saved)
}

fn finish_needs_reconciliation(err:&LocalHttpError)->bool{
    match err{
        LocalHttpError::HttpStatus{status:409,body}=>serde_json::from_str::<Value>(body).ok().is_some_and(|v|v["error"]=="managed_finalization_in_progress"),
        LocalHttpError::Io(_)|LocalHttpError::Timeout(_)|LocalHttpError::Protocol(_)|LocalHttpError::Json(_)|LocalHttpError::ResourceLimit{..}=>true,
        _=>false,
    }
}

pub(super) async fn finish_remote(
    port: u16,
    report: &DelegateReport,
) -> Result<DelegateReport, DelegateError> {
    let path = format!("/local/tasks/{}/finish", report.task_id);
    let payload = serde_json::to_value(report)
        .map_err(|e| DelegateError::new(DelegateErrorKind::LocalError, e.to_string()))?;
    let error=match post_json::<DelegateReport>(port,&path,&payload,Duration::from_secs(120)).await{
        Ok(saved)=>return Ok(saved),
        Err(error)=>error,
    };
    let reconcile=finish_needs_reconciliation(&error);
    let status_path=format!("/local/tasks/{}",report.task_id);
    let deadline=Instant::now()+Duration::from_secs(1800);
    let mut idle_observations=0;
    loop{
        if let Ok(value)=get_json::<Value>(port,&status_path,Duration::from_secs(5)).await{
            let finalizing=value["finalizing"].as_bool();
            if let Ok(env)=serde_json::from_value::<TaskEnvelope>(value)
                &&let Some(saved)=exact_finish_receipt(report,env){return Ok(saved);}
            if finalizing==Some(false){idle_observations+=1;}else{idle_observations=0;}
        }else{idle_observations=0;}
        if !reconcile||idle_observations>=3||Instant::now()>=deadline{break;}
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    Err(classify_http_error(&error,"finalizing managed delegate; durable completion unconfirmed, no second collection requested"))
}

pub async fn run_wait(port: u16, id: &str, timeout: u64, format: OutputFormat) -> i32 {
    let result = async {
        validate_task_id(id)
            .map_err(|e| DelegateError::new(DelegateErrorKind::LocalError, e.to_string()))?;
        let deadline = Instant::now() + Duration::from_secs(timeout.clamp(1, 86400));
        let mut seq = 0;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(DelegateReport {
                    task_id: id.into(),
                    status: TaskStatus::TimedOut,
                    exit_code: EXIT_TIMED_OUT,
                    exit_reason: "wait_timeout".into(),
                    summary: "wait timed out; the delegated task may still be running".into(),
                    ..Default::default()
                });
            }
            let interval = remaining.min(Duration::from_secs(25));
            let url = format!(
                "/local/tasks/{id}/wait?after_seq={seq}&timeout_ms={}",
                interval.as_millis() as u64
            );
            let result =
                get_json::<TaskEnvelope>(port, &url, interval + Duration::from_secs(2)).await;
            let env = match result {
                Ok(env) => env,
                Err(LocalHttpError::Timeout(_) | LocalHttpError::Io(_))
                    if remaining > Duration::from_millis(500) =>
                {
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    continue;
                }
                Err(err) => return Err(classify_http_error(&err, "waiting for delegated task")),
            };
            seq = env.seq;
            if let Some(mut report) = env.delegate_report {
                if let Some(since) = report.report_copy_pending_since {
                    if crate::runtime_state::unix_now().saturating_sub(since) < 15
                        && remaining > Duration::from_millis(300)
                    {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                    report.report_copy_error =
                        Some("Report copy outcome unconfirmed. Use the runtime report.".into());
                }
                return Ok(report);
            }
            if env.task.status.is_terminal() {
                if env.task.managed {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    continue;
                }
                let mut report = DelegateReport::from_task(&env.task);
                report.mcp_tool_calls = env.mcp_heartbeat.total_calls_for_task;
                report.metrics.mcp_tool_calls = report.mcp_tool_calls;
                report.metrics.mcp_tool_time_ms = env.mcp_heartbeat.total_tool_duration_ms;
                report.metrics.total_ms = report.duration_ms;
                return Ok(report);
            }
        }
    }
    .await;
    match result {
        Ok(report) => {
            emit_report(&report, format, MAX_COMPACT_REPORT_BYTES - 1);
            report.exit_code
        }
        Err(error) => {
            if format == OutputFormat::Json {
                println!("{}", emit_error_json(&error));
            } else {
                eprintln!("gemlatch wait: {}", error.message);
            }
            error.kind.exit_code()
        }
    }
}

pub(super) async fn filter_models(
    opts: &mut DelegateOptions,
    enabled: bool,
) -> Result<(), DelegateError> {
    if !enabled {
        return Ok(());
    }
    let cooldowns = get_json::<BTreeMap<String, u64>>(
        opts.port,
        "/local/models/cooldowns",
        Duration::from_secs(4),
    )
    .await
    .map_err(|e| classify_http_error(&e, "reading model cooldowns"))?;
    if let Some(retry) = cooldowns.get("*") {
        return Err(rate_limit_error(*retry));
    }
    if opts.web_model_candidates.is_empty() {
        return Ok(());
    }
    let mut earliest = None::<u64>;
    opts.web_model_candidates.retain(|candidate| {
        if let Some(retry) = model_retry(&cooldowns, candidate) {
            earliest = Some(earliest.map_or(retry, |prior| prior.min(retry)));
            false
        } else {
            true
        }
    });
    if opts.web_model_candidates.is_empty()
        && let Some(retry) = earliest
    {
        return Err(rate_limit_error(retry));
    }
    Ok(())
}

fn model_retry(cooldowns: &BTreeMap<String, u64>, model: &str) -> Option<u64> {
    let normalized = normalize_model(model);
    cooldowns
        .iter()
        .filter(|(label, _)| {
            **label == "*" || **label == normalized || web_model_matches(Some(label), &normalized)
        })
        .map(|(_, seconds)| *seconds)
        .max()
}

pub(super) async fn ensure_observed_model_ready(
    port: u16,
    model: &str,
) -> Result<(), DelegateError> {
    match get_json::<BTreeMap<String, u64>>(port, "/local/models/cooldowns", Duration::from_secs(4))
        .await
    {
        Ok(cooldowns) => {
            model_retry(&cooldowns, model).map_or(Ok(()), |retry| Err(rate_limit_error(retry)))
        }
        Err(LocalHttpError::HttpStatus { status: 404, .. }) => Ok(()),
        Err(error) => Err(classify_http_error(
            &error,
            "reading the selected model's cooldown",
        )),
    }
}

pub(super) fn rate_limit_error(seconds: u64) -> DelegateError {
    let mut error = DelegateError::new(
        DelegateErrorKind::RateLimited,
        format!("Gemini Web model is cooling down; retry after {seconds}s"),
    );
    error.retry_after_sec = Some(seconds);
    error
}
#[cfg(test)]
mod failure_report_tests {
    #[test]
    fn finish_reconciliation_never_reposts_an_ambiguous_collection() {
        use super::*;
        assert!(finish_needs_reconciliation(&LocalHttpError::Timeout(120_000)));
        assert!(finish_needs_reconciliation(&LocalHttpError::HttpStatus{status:409,body:json!({"error":"managed_finalization_in_progress"}).to_string()}));
        assert!(!finish_needs_reconciliation(&LocalHttpError::HttpStatus{status:409,body:"managed_finalization_in_progress".into()}));
        assert!(!finish_needs_reconciliation(&LocalHttpError::HttpStatus{status:500,body:"collection failed".into()}));
    }
    use super::*;

    #[test]
    fn heartbeat_retry_budget_fits_gateway_grace() {
        let requests = HEARTBEAT_REQUEST_TIMEOUT * (HEARTBEAT_RETRY_DELAYS_MS.len() as u32 + 1);
        let backoff = Duration::from_millis(HEARTBEAT_RETRY_DELAYS_MS.iter().sum());
        assert_eq!(requests + backoff, Duration::from_millis(43250));
        assert!(requests + backoff + Duration::from_secs(8)
            < Duration::from_secs(crate::runtime_state::WORKER_HEARTBEAT_GRACE_SEC));
    }

    #[test]
    fn heartbeat_progress_grace_is_bounded_and_rejects_cancelled_or_unproven_progress() {
        let d=tempfile::tempdir().unwrap();let bus=crate::task_bus::TaskBus::load(d.path()).unwrap();
        let req=serde_json::from_value(json!({"prompt":"heartbeat fixture"})).unwrap();
        let task=bus.submit_task(req).unwrap();let id=&task.task_id;
        bus.claim_pending_task(Some(id)).unwrap();
        assert_eq!(bus.on_tool_start("inspect_pdf").as_ref(),Some(id));
        bus.on_tool_finish("inspect_pdf",true,1);
        let snapshot=bus.get_task(id).unwrap();
        let mut env=TaskEnvelope{task:snapshot.task,mcp_heartbeat:snapshot.mcp_heartbeat,seq:snapshot.seq,delegate_report:None,ledger_summary:None};
        let now=crate::runtime_state::unix_now();
        assert!(active_progress_grace(&env,id,0,false,now));
        assert!(!active_progress_grace(&env,id,env.mcp_heartbeat.completed_calls,false,now));
        assert!(!active_progress_grace(&env,id,0,true,now));
        assert!(!active_progress_grace(&env,"wrong",0,false,now));
        assert!(!active_progress_grace(&env,id,0,false,now+crate::runtime_state::WORKER_RECENT_BUSINESS_PROGRESS_SEC+1));
        env.task.status=TaskStatus::Cancelled;assert!(!active_progress_grace(&env,id,0,false,now));
        env.task.status=TaskStatus::Running;
        env.mcp_heartbeat.recent_tools.iter_mut().for_each(|trace|trace.ok=false);
        assert!(!active_progress_grace(&env,id,0,false,now));
        env.mcp_heartbeat.recent_tools.iter_mut().for_each(|trace|{trace.ok=true;trace.tool="get_pending_task".into();});
        assert!(!active_progress_grace(&env,id,0,false,now));
    }

    #[test]
    fn heartbeat_retries_transport_only_not_task_or_lease_errors() {
        assert!(transient(&LocalHttpError::Io(io::Error::other("fixture"))));
        assert!(transient(&LocalHttpError::Timeout(4000)));
        for status in 500..=599 {
            assert!(transient(&LocalHttpError::HttpStatus { status, body: String::new() }));
        }
        for status in 400..=499 {
            assert!(!transient(&LocalHttpError::HttpStatus { status, body: String::new() }));
        }
        assert!(!transient(&LocalHttpError::Protocol("fixture".into())));
        assert!(!transient(&LocalHttpError::ResourceLimit { resource: "fixture", limit: 1 }));
    }

    #[test]
    fn managed_pool_gate_failure_report_preserves_human_status() {
        let error = DelegateError::new(DelegateErrorKind::HumanRequired, "approval requires human action")
            .with_send_phase("not_sent");
        let report = failure_report("t_fixture", &error);
        assert_eq!(report.status, TaskStatus::NeedsHuman);
        assert_eq!(report.exit_code, super::super::EXIT_NEEDS_HUMAN);
        assert_eq!(report.send_phase.as_deref(), Some("not_sent"));
        assert_eq!(report.action_required.as_deref(), Some("approval requires human action"));
    }

    #[test]
    fn managed_rate_limit_does_not_become_human_approval() {
        let error = DelegateError::new(DelegateErrorKind::RateLimited, "rate limited; wait normally")
            .with_send_phase("not_sent");
        let report = failure_report("t_fixture", &error);
        assert_eq!(report.status, TaskStatus::RateLimited);
        assert_eq!(report.exit_code, super::super::EXIT_RATE_LIMITED);
        assert!(report.action_required.is_none());
    }
}
