use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::clock::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

use crate::cdp::{CdpClient, CdpTarget, close_tab, list_targets, open_tab};
use crate::gemini_dom::{DomError, DomSelectors, PageProbe, probe_page};
use crate::local_http::{LocalHttpError, get_json, post_json};
use crate::runtime_state::validate_task_id;
use crate::task_bus::{McpHeartbeat, TaskRecord, TaskStatus};

use super::cdp_lease::{CdpTargetLease, CdpUiDispatchGuard, ManagedTabOrigin, managed_tab_origin, remember_managed_tab};
use super::{DelegateError, DelegateErrorKind, GEMINI_APP_URL};

const SESSION_REL_PATH: &str = ".mcp-trash/delegate-session.json";
const TASK_SESSIONS_DIR_REL: &str = ".mcp-trash/delegate-sessions";

#[derive(Clone, Debug, Default)]
pub(super) struct WebSessionMeta {
    pub(super) base_head: Option<String>,
    pub(super) model_source: Option<String>,
    pub(super) prompt_truncated_bytes: usize,
    pub(super) ui_mode: Option<String>,
    pub(super) web_model: Option<String>,
    pub(super) target_id: Option<String>,
    pub(super) send_phase: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct DelegateSession {
    pub(super) target_id: String,
    pub(super) chat_url: String,
    pub(super) mentioned_app: Option<String>,
    #[serde(default)]
    pub(super) ui_mode: Option<String>,
    #[serde(default)]
    pub(super) web_model: Option<String>,
    pub(super) updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) batch_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub(super) struct HealthResponse {
    #[serde(default)]
    pub(super) managed_recovery: Option<Value>,
    #[serde(default)]
    pub(super) snapshot_recovery: Option<Value>,
    #[serde(default)]
    pub(super) lease_error: Option<Value>,
    pub(super) status: String,
    #[serde(default)]
    pub(super) version: Option<String>,
    #[serde(default)]
    pub(super) tools: Option<usize>,
    pub(super) delegate: Option<bool>,
    #[serde(default)]
    pub(super) ignore_approval_cards: Option<bool>,
    #[serde(default)]
    pub(super) web_lead: Option<bool>,
    #[serde(default)]
    pub(super) max_global_workers: Option<usize>,
    #[serde(default)]
    pub(super) redaction: Option<bool>,
    pub(super) root: Option<String>,
    #[serde(default)]
    pub(super) fs_mode: Option<String>,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub(super) struct SubmitResponse {
    #[serde(default)]
    pub(super) base_head: Option<String>,
    #[serde(default)]
    pub(super) prompt_truncated_bytes: usize,
    pub(super) task_id: String,
    pub(super) seq: u64,
    #[serde(default)]
    pub(super) report_path: Option<PathBuf>,
    #[serde(default)]
    pub(super) root: Option<PathBuf>,
    #[serde(default)]
    pub(super) isolation_branch: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct TaskEnvelope {
    pub(super) task: TaskRecord,
    pub(super) mcp_heartbeat: McpHeartbeat,
    pub(super) seq: u64,
    #[serde(default)]
    pub(super) delegate_report: Option<super::DelegateReport>,
    pub(super) ledger_summary: Option<String>,
}

pub(super) struct FinalizeRemoteInput<'a> {
    pub(super) status: TaskStatus,
    pub(super) summary: Option<&'a str>,
    pub(super) changed_files: &'a [String],
    pub(super) verification: Option<&'a str>,
    pub(super) blockers: &'a [String],
    pub(super) questions: &'a [String],
    pub(super) risk_points: &'a [String],
    pub(super) abort_inflight: bool,
    pub(super) approval_card: bool,
    pub(super) actual_model: Option<&'a str>,
    pub(super) error_code: Option<&'a str>,
    pub(super) duration_ms: Option<u64>,
    pub(super) approval_tool: Option<&'a str>,
}

impl<'a> FinalizeRemoteInput<'a> {
    pub(super) fn new(status: TaskStatus, summary: &'a str) -> Self {
        Self {
            status,
            summary: Some(summary),
            changed_files: &[],
            verification: None,
            blockers: &[],
            questions: &[],
            risk_points: &[],
            abort_inflight: false,
            approval_card: false,
            actual_model: None,
            error_code: None,
            duration_ms: None,
            approval_tool: None,
        }
    }
}

pub(super) fn classify_http_error(err: &LocalHttpError, context: &str) -> DelegateError {
    match err {
        LocalHttpError::HttpStatus { status: 413, .. } | LocalHttpError::ResourceLimit { .. } => {
            DelegateError::new(DelegateErrorKind::LocalError, format!("{context}: {err}"))
        }
        LocalHttpError::HttpStatus { status: 409, body } => DelegateError::new(
            DelegateErrorKind::WorkspaceConflict,
            format!("{context}: HTTP 409: {body}"),
        ),
        LocalHttpError::HttpStatus { status: 403, body } => DelegateError::new(
            DelegateErrorKind::GatewayUnreachable,
            format!("{context}: HTTP 403: {body}"),
        ),
        LocalHttpError::HttpStatus { status: 400, body } => DelegateError::new(
            DelegateErrorKind::LocalError,
            format!("{context}: HTTP 400: {body}"),
        ),
        _ => DelegateError::new(
            DelegateErrorKind::GatewayUnreachable,
            format!("{context}: {err}"),
        ),
    }
}

pub(super) fn classify_dom_error(err: DomError) -> DelegateError {
    crate::error_log::record_dom_error("gemini_dom", &err);
    let kind = match &err {
        DomError::UiModeMismatch { .. }
        | DomError::ModelMismatch { .. }
        | DomError::ModelCandidatesMismatch { .. }
        | DomError::ModelUnverifiable { .. } => DelegateErrorKind::GateMismatch,
        DomError::Selectors(_) => DelegateErrorKind::LocalError,
        DomError::Cdp(_)
        | DomError::InputNotFound
        | DomError::MentionNotSelected(_)
        | DomError::SendFailed
        | DomError::DispatchBlocked(_)
        | DomError::ApprovalRequired { .. }
        | DomError::AttachmentFailed(_) => DelegateErrorKind::CdpUnavailable,
    };
    DelegateError::new(kind, err.to_string())
}

pub fn is_gemini_host_url(url: &str) -> bool {
    let trimmed = url.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or("");
    if rest.is_empty() {
        return false;
    }
    let authority = match rest.find(['/', '?', '#']) {
        Some(idx) => &rest[..idx],
        None => rest,
    };
    if authority.contains('@') {
        return false;
    }
    let host = authority.split(':').next().unwrap_or("");
    host.eq_ignore_ascii_case("gemini.google.com")
}

fn split_gemini_url_parts(url: &str) -> Option<(&str, &str, &str, Option<&str>)> {
    if !is_gemini_host_url(url) {
        return None;
    }
    let trimmed = url.trim();
    let no_frag = trimmed.split('#').next().unwrap_or(trimmed);
    let (scheme, rest) = if let Some(r) = no_frag.strip_prefix("https://") {
        ("https", r)
    } else {
        ("http", no_frag.strip_prefix("http://")?)
    };
    let (authority, path_and_query) = match rest.find(['/', '?']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let (path_raw, query) = match path_and_query.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (path_and_query, None),
    };
    let norm_path = path_raw.trim_end_matches('/');
    Some((scheme, authority, norm_path, query))
}

fn non_hl_query_params(query: Option<&str>) -> Vec<&str> {
    let Some(q) = query else {
        return Vec::new();
    };
    let mut params: Vec<&str> = q
        .split('&')
        .filter(|p| !p.is_empty())
        .filter(|p| {
            let key = p.split('=').next().unwrap_or("");
            !key.eq_ignore_ascii_case("hl")
        })
        .collect();
    params.sort_unstable();
    params
}

pub fn gemini_tab_urls_match(candidate: &str, requested: &str) -> bool {
    let (Some((c_scheme, c_auth, c_path, c_query)), Some((r_scheme, r_auth, r_path, r_query))) = (
        split_gemini_url_parts(candidate),
        split_gemini_url_parts(requested),
    ) else {
        return false;
    };
    if c_scheme != r_scheme || !c_auth.eq_ignore_ascii_case(r_auth) || c_path != r_path {
        return false;
    }
    if r_query.is_none_or(str::is_empty) {
        return true;
    }
    non_hl_query_params(c_query) == non_hl_query_params(r_query)
}

pub fn is_specific_gemini_chat_url(url: &str) -> bool {
    let trimmed = url.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or("");
    if rest.is_empty() {
        return false;
    }
    let (authority, path_and_query) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host = authority.split(':').next().unwrap_or("");
    if !host.eq_ignore_ascii_case("gemini.google.com") {
        return false;
    }
    let path = path_and_query.split(['?', '#']).next().unwrap_or("");
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    match segments.as_slice() {
        ["app", id] => !id.is_empty(),
        ["u", user_idx, "app", id] => {
            !user_idx.is_empty() && user_idx.bytes().all(|b| b.is_ascii_digit()) && !id.is_empty()
        }
        _ => false,
    }
}

pub fn is_fresh_gemini_app_url(url: &str) -> bool {
    let trimmed = url.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or("");
    if rest.is_empty() {
        return false;
    }
    let (authority, path_and_query) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host = authority.split(':').next().unwrap_or("");
    if !host.eq_ignore_ascii_case("gemini.google.com") {
        return false;
    }
    let path = path_and_query.split(['?', '#']).next().unwrap_or("");
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    match segments.as_slice() {
        ["app"] => true,
        ["u", user_idx, "app"] => {
            !user_idx.is_empty() && user_idx.bytes().all(|b| b.is_ascii_digit())
        }
        _ => false,
    }
}

pub(super) fn maybe_update_session_chat_url(
    persist_session: bool,
    workspace_root: Option<&Path>,
    session: &mut DelegateSession,
    last_saved_url: &mut String,
    candidate_url: &str,
    task_scoped: Option<&str>,
) {
    if !is_specific_gemini_chat_url(candidate_url) || candidate_url == *last_saved_url {
        return;
    }
    session.chat_url = candidate_url.to_owned();
    session.updated_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    if persist_session && let Some(root) = workspace_root {
        let _ = match task_scoped {
            Some(task_id) => save_session_for_task(root, task_id, session),
            None => save_session(root, session),
        };
    }
    *last_saved_url = candidate_url.to_owned();
}

async fn idle_tab_input_is_empty(cdp: &CdpClient, selectors: &DomSelectors) -> bool {
    let sel_json = serde_json::to_string(&selectors.input).unwrap_or_else(|_| "[]".into());
    let script = format!(
        r#"(() => {{
            const isVis = (el) => {{
                if (!el) return false;
                const st = getComputedStyle(el);
                if (st.display === 'none' || st.visibility === 'hidden' || st.opacity === '0') return false;
                const r = el.getBoundingClientRect();
                return r.width > 0 && r.height > 0;
            }};
            for (const q of {sel_json}) {{
                for (const el of document.querySelectorAll(q)) {{
                    if (isVis(el)) return (el.innerText || '').trim().length === 0;
                }}
            }}
            return false;
        }})()"#
    );
    tokio::time::timeout(Duration::from_secs(2), cdp.eval_json(&script))
        .await
        .ok()
        .and_then(Result::ok)
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// Count only actual Gemini conversation/landing tabs, not other websites or the usage page.
const DEFAULT_GEMINI_CHAT_TAB_LIMIT: usize = 4;

fn parse_gemini_chat_tab_limit(value: Option<&str>) -> usize {
    value
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|n| (1..=8).contains(n))
        .unwrap_or(DEFAULT_GEMINI_CHAT_TAB_LIMIT)
}

fn gemini_chat_tab_count(targets: &[CdpTarget]) -> usize {
    targets.iter().filter(|t| {
        t.target_type == "page"
            && (is_fresh_gemini_app_url(&t.url) || is_specific_gemini_chat_url(&t.url))
    }).count()
}

fn check_gemini_tab_budget(live: &[CdpTarget]) -> Result<(), String> {
    let limit = parse_gemini_chat_tab_limit(
        std::env::var("GEMLATCH_MAX_GEMINI_CHAT_TABS").ok().as_deref(),
    );
    let count = gemini_chat_tab_count(live);
    if count >= limit {
        return Err(format!(
            "Gemini chat tab limit reached ({count}/{limit}); keep current tasks and close unused tabs before opening another"
        ));
    }
    Ok(())
}

/// Only an explicitly dedicated browser may adopt idle existing Gemini pages.
pub(super) fn dedicated_browser_pool() -> bool {
    std::env::var("GEMLATCH_DEDICATED_BROWSER_POOL").is_ok_and(|v| v == "1")
}

fn pool_idle(probe: &PageProbe) -> bool {
    probe.logged_in && probe.input_ready && probe.input_empty && !probe.send_enabled
        && !probe.generating && !probe.approval_card_visible && !probe.login_redirect
        && !probe.captcha_required && !probe.rate_limited
        && probe.connecting_to_app.as_deref().is_none_or(str::is_empty)
}

fn pool_fresh(probe: &PageProbe) -> bool {
    is_fresh_gemini_app_url(&probe.url) && pool_idle(probe)
        && probe.user_message_count == 0 && probe.reply_count == 0
        && probe.last_user_task_id.is_none()
}

/// Preserve the account-selector segment when clearing the conversation.
fn pool_landing_url(url: &str) -> Option<String> {
    let rest = url.strip_prefix("https://gemini.google.com/")?;
    let path = rest.split(['?', '#']).next().unwrap_or("").trim_end_matches('/');
    let parts: Vec<_> = path.split('/').collect();
    match parts.as_slice() {
        ["app"] | ["app", _] => Some(GEMINI_APP_URL.to_owned()),
        ["u", n, "app"] | ["u", n, "app", _] if !n.is_empty()
            && n.bytes().all(|b| b.is_ascii_digit()) =>
            Some(format!("https://gemini.google.com/u/{n}/app")),
        _ => None,
    }
}

fn finished_tab_is_safe_to_recycle(
    probe: &PageProbe, expected_url: &str, task_id: &str, allow_unmarked_success: bool,
) -> bool {
    is_specific_gemini_chat_url(expected_url)
        && gemini_tab_urls_match(&probe.url, expected_url)
        && (probe.last_user_task_id.as_deref() == Some(task_id)
            || (allow_unmarked_success && probe.last_user_task_id.is_none()))
        && pool_idle(probe)
}

/// Validate existing managed conversation against the prior exact successful
/// task and persisted report. An unowned conversation in a dedicated browser
/// is eligible only if it has no task marker (or that marker is independently
/// proven completed). Never reclaim a task with an unsettled/unknown state.
fn prior_report_matches(v: &Value, task_id: &str, target_id: &str, url: &str) -> bool {
    let r = &v["delegate_report"];
    v["task"]["task_id"].as_str() == Some(task_id)
        && v["task"]["status"].as_str() == Some("completed")
        && r["task_id"].as_str() == Some(task_id)
        && r["status"].as_str() == Some("completed")
        && r["target_id"].as_str() == Some(target_id)
        && r["exit_code"].as_i64() == Some(0)
        && r["action_required"].is_null()
        && r["chat_url"].as_str().is_some_and(|u| gemini_tab_urls_match(url, u))
}

async fn prior_conversation_is_reusable(
    gateway_port: u16, origin: Option<&ManagedTabOrigin>, candidate: &CdpTarget, probe: &PageProbe,
) -> bool {
    if !pool_idle(probe) || !is_specific_gemini_chat_url(&candidate.url)
        || !gemini_tab_urls_match(&probe.url, &candidate.url) {
        return false;
    }
    let recorded = origin.and_then(|o| o.task_id.as_deref());
    let marker = probe.last_user_task_id.as_deref();
    if recorded.is_some() && marker.is_some() && recorded != marker {
        return false;
    }
    // Unowned after an explicit dedicated-browser opt-in: no task marker means
    // this is an idle existing chat, not an unfinished managed conversation.
    let Some(id) = recorded.or(marker) else { return true; };
    if validate_task_id(id).is_err() { return false; }
    let Ok(v) = get_json::<Value>(gateway_port, &format!("/local/tasks/{id}"), Duration::from_secs(5)).await
        else { return false; };
    prior_report_matches(&v, id, &candidate.id, &candidate.url)
}

fn pool_human_pause(probe: &PageProbe) -> Option<&'static str> {
    if probe.captcha_required { Some("CAPTCHA requires human verification") }
    else if probe.login_redirect { Some("sign-in requires human action") }
    else if probe.approval_card_visible { Some("approval requires human action") }
    else { None }
}


fn cleanup_selectors(selectors: &DomSelectors) -> DomSelectors {
    let mut strict = selectors.clone();
    // Dispatch settings must never hide permissions from a tab navigation.
    strict.ignore_approval_cards = false;
    for selector in DomSelectors::default().approval_button {
        if !strict.approval_button.contains(&selector) {
            strict.approval_button.push(selector);
        }
    }
    strict
}

/// Recycle only the exact terminal owned conversation, retaining the Chrome
/// page and its chat history. Wait for UI to settle after a durable report.
pub(super) async fn recycle_finished_owned_tab(
    cdp_port: u16,
    target_id: &str,
    expected_url: &str,
    task_id: &str,
    selectors: &DomSelectors,
    allow_unmarked_success: bool,
) -> bool {
    let cleanup = async {
        let strict = cleanup_selectors(selectors);
        for _ in 0..20 {
            let Ok(live) = list_targets(cdp_port, Duration::from_secs(5)).await else {
                return false;
            };
            let Some(tab) = live.iter().find(|t| {
                t.id == target_id && t.target_type == "page"
                    && gemini_tab_urls_match(&t.url, expected_url)
            }) else { return false; };
            let Some(ws) = tab.web_socket_debugger_url.as_deref() else { return false; };
            let Ok(cdp) = CdpClient::connect(ws, Duration::from_secs(5)).await else { return false; };
            let Ok(probe) = probe_page(&cdp, &strict).await else { return false; };
            // Never navigate an uncertain, changed or human-blocked conversation.
            if !gemini_tab_urls_match(&probe.url, expected_url)
                || probe.login_redirect || probe.captcha_required || probe.rate_limited
                || probe.approval_card_visible || !probe.input_empty {
                return false;
            }
            if finished_tab_is_safe_to_recycle(&probe, expected_url, task_id, allow_unmarked_success) {
                let Some(landing) = pool_landing_url(expected_url) else { return false; };
                let Ok(navigation) = cdp.navigate(&landing).await else { return false; };
                if navigation.get("errorText").and_then(Value::as_str).is_some_and(|s| !s.is_empty()) {
                    return false;
                }
                for _ in 0..5 {
                    let Ok(live) = list_targets(cdp_port, Duration::from_secs(5)).await else { return false; };
                    if live.iter().any(|t| t.id == target_id && t.target_type == "page"
                        && gemini_tab_urls_match(&t.url, &landing)) {
                        return true;
                    }
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                return false;
            }
            // report_task_done can complete before Gemini finishes its final UI turn.
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        false
    };
    tokio::time::timeout(Duration::from_secs(60), cleanup).await.unwrap_or(false)
}

#[cfg(test)]
mod tab_lifecycle_tests {
    use super::*;

    fn target(url: &str, kind: &str) -> CdpTarget {
        CdpTarget { id: url.into(), target_type: kind.into(), title: String::new(),
            url: url.into(), web_socket_debugger_url: None }
    }

    #[test]
    fn tab_budget_is_bounded_and_ignores_usage_and_other_sites() {
        assert_eq!(parse_gemini_chat_tab_limit(None), 4);
        assert_eq!(parse_gemini_chat_tab_limit(Some("2")), 2);
        assert_eq!(parse_gemini_chat_tab_limit(Some("0")), 4);
        assert_eq!(parse_gemini_chat_tab_limit(Some("99")), 4);
        assert_eq!(gemini_chat_tab_count(&[
            target("https://gemini.google.com/app", "page"),
            target("https://gemini.google.com/app/abc123", "page"),
            target("https://gemini.google.com/usage", "page"),
            target("https://example.com/app", "page"),
            target("https://gemini.google.com/app", "service_worker"),
        ]), 2);
    }

    #[test]
    fn dedicated_pool_preserves_account_and_human_blocks() {
        let url = "https://gemini.google.com/u/2/app/abc123?hl=en";
        assert_eq!(pool_landing_url(url).as_deref(), Some("https://gemini.google.com/u/2/app"));
        assert_eq!(pool_landing_url("https://gemini.google.com/app/abc").as_deref(), Some(GEMINI_APP_URL));
        assert!(pool_landing_url("https://example.com/app/abc").is_none());
        let probe = PageProbe { url: url.into(), logged_in: true, input_ready: true,
            input_empty: true, ..Default::default() };
        assert!(!finished_tab_is_safe_to_recycle(&probe, url, "t_owner", false));
        assert!(finished_tab_is_safe_to_recycle(&probe, url, "t_owner", true));
        let changed = PageProbe { last_user_task_id: Some("t_other".into()), ..probe.clone() };
        assert!(!finished_tab_is_safe_to_recycle(&changed, url, "t_owner", true));
        for blocked in [
            PageProbe { captcha_required: true, ..probe.clone() },
            PageProbe { approval_card_visible: true, ..probe.clone() },
            PageProbe { generating: true, ..probe.clone() },
            PageProbe { input_empty: false, ..probe.clone() },
        ] {
            assert!(!finished_tab_is_safe_to_recycle(&blocked, url, "t_owner", true));
            assert!(!pool_idle(&blocked));
        }
        let record = json!({"task":{"task_id":"t_owner","status":"completed"},
            "delegate_report":{"task_id":"t_owner","status":"completed","target_id":"tab",
            "exit_code":0,"chat_url":url,"action_required":null}});
        assert!(prior_report_matches(&record, "t_owner", "tab", url));
        assert!(!prior_report_matches(&record, "t_owner", "different", url));
        assert!(!prior_report_matches(&record, "t_owner", "tab", "https://gemini.google.com/app/another"));
    }

    #[test]
    fn cleanup_checks_approval_cards_even_if_dispatch_ignores_them() {
        let mut selectors = DomSelectors::default();
        selectors.ignore_approval_cards = true;
        selectors.approval_button.clear();
        let strict = cleanup_selectors(&selectors);
        assert!(selectors.ignore_approval_cards);
        assert!(!strict.ignore_approval_cards);
        assert!(!strict.approval_button.is_empty());
    }

    #[test]
    fn cleanup_requires_exact_task_and_idle_empty_conversation() {
        let url = "https://gemini.google.com/app/abc123";
        let probe = PageProbe { url: url.to_owned(), logged_in: true,
            input_ready: true, input_empty: true, last_user_task_id: Some("task1".into()),
            ..Default::default() };
        assert!(finished_tab_is_safe_to_recycle(&probe, url, "task1", false));
        assert!(!finished_tab_is_safe_to_recycle(&probe, url, "task2", false));
        assert!(!finished_tab_is_safe_to_recycle(&probe, "https://gemini.google.com/app/other", "task1", false));
        for changed in [
            PageProbe { generating: true, ..probe.clone() },
            PageProbe { approval_card_visible: true, ..probe.clone() },
            PageProbe { input_empty: false, ..probe.clone() },
            PageProbe { connecting_to_app: Some("pending".into()), ..probe.clone() },
            PageProbe { login_redirect: true, ..probe.clone() },
            PageProbe { captcha_required: true, ..probe.clone() },
            PageProbe { rate_limited: true, ..probe.clone() },
        ] {
            assert!(!finished_tab_is_safe_to_recycle(&changed, url, "task1", false));
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn select_or_open_leased_tab(
    gateway_port: u16,
    cdp_port: u16,
    targets: &[CdpTarget],
    session: Option<&DelegateSession>,
    continue_chat: bool,
    tab_url: Option<&str>,
    prefer_existing_pool_if_missing: bool,
    selectors: &DomSelectors,
    task_id: &str,
    batch_id: Option<&str>,
    ttl_sec: u64,
    ui_lock_timeout: Duration,
    slot_wait_timeout: Duration,
) -> Result<(CdpTarget, bool, bool, CdpTargetLease), String> {
    let pages: Vec<&CdpTarget> = targets
        .iter()
        .filter(|t| t.target_type == "page" && t.web_socket_debugger_url.is_some())
        .collect();
    let mut existing_only_fallback=false;
    if let Some(requested_url) = tab_url {
        let mut matched_any = false;
        for found in pages
            .iter()
            .filter(|t| gemini_tab_urls_match(&t.url, requested_url))
        {
            matched_any = true;
            match CdpTargetLease::try_acquire(cdp_port, &found.id, task_id, batch_id, ttl_sec) {
                Ok(Some(lease)) => return Ok(((*found).clone(), true, false, lease)),
                Ok(None) => continue,
                Err(err) => return Err(format!("failed to acquire CDP target lease: {err}")),
            }
        }
        if matched_any {
            return Err(
                "target tab matching --tab-url is currently leased by another active worker".into(),
            );
        }
        // An explicit operator continuation is a preference in the dedicated
        // browser pool, not a requirement to resurrect a closed conversation.
        // No change for an arbitrary explicit CLI --tab-url request.
        if prefer_existing_pool_if_missing && dedicated_browser_pool() {
            existing_only_fallback=true;
        } else {
            return Err(format!(
                "no open Gemini tab matched --tab-url '{requested_url}'; open that tab in the debug browser and retry"
            ));
        }
    }
    if continue_chat && !existing_only_fallback {
        let mut matched_any = false;
        if let Some(sess) = session.filter(|sess| is_specific_gemini_chat_url(&sess.chat_url)) {
            let mut matches: Vec<_> = pages
                .iter()
                .copied()
                .filter(|tab| gemini_tab_urls_match(&tab.url, &sess.chat_url))
                .collect();
            // A target id is only a preference among tabs with the correct conversation.
            matches.sort_by_key(|tab| tab.id != sess.target_id);
            for found in matches {
                matched_any = true;
                match CdpTargetLease::try_acquire(cdp_port, &found.id, task_id, batch_id, ttl_sec) {
                    Ok(Some(lease)) => return Ok((found.clone(), true, false, lease)),
                    Ok(None) => continue,
                    Err(err) => return Err(format!("failed to acquire CDP target lease: {err}")),
                }
            }
        }
        if matched_any {
            return Err("target tab for --continue is currently leased by another active worker".into());
        }
        if let Some(sess) = session.filter(|s| is_specific_gemini_chat_url(&s.chat_url)) {
            // A completed task's owned tab may have been reclaimed. Reopening its saved
            // conversation preserves the original chat and the explicit --continue request.
            let _ui_guard = CdpUiDispatchGuard::acquire(cdp_port, ui_lock_timeout).await
                .map_err(|e| format!("failed to acquire CDP UI dispatch lock: {e}"))?;
            // Re-read under the guard: another worker may have reopened this
            // conversation since our original target snapshot.
            let live = list_targets(cdp_port, Duration::from_secs(5)).await
                .map_err(|e| format!("cannot refresh saved Gemini conversation: {e}"))?;
            let mut live_matches: Vec<_> = live.iter().filter(|tab|
                tab.target_type == "page" && tab.web_socket_debugger_url.is_some()
                    && gemini_tab_urls_match(&tab.url, &sess.chat_url)).collect();
            live_matches.sort_by_key(|tab| tab.id != sess.target_id);
            let matched_live = !live_matches.is_empty();
            for found in live_matches {
                match CdpTargetLease::try_acquire(cdp_port, &found.id, task_id, batch_id, ttl_sec) {
                    Ok(Some(lease)) => return Ok((found.clone(), true, false, lease)),
                    Ok(None) => continue,
                    Err(err) => return Err(format!("failed to acquire CDP target lease: {err}")),
                }
            }
            if matched_live {
                return Err("target tab for --continue is currently leased by another active worker".into());
            }
            check_gemini_tab_budget(&live)?;
            let tab = open_tab(cdp_port, &sess.chat_url, Duration::from_secs(5)).await
                .map_err(|e| format!("failed to reopen saved Gemini conversation: {e}"))?;
            match CdpTargetLease::try_acquire(cdp_port, &tab.id, task_id, batch_id, ttl_sec) {
                Ok(Some(lease)) => return Ok((tab, true, true, lease)),
                Ok(None) => return Err("reopened conversation is leased by another worker".into()),
                Err(err) => {
                    if !dedicated_browser_pool() {
                        let _ = close_tab(cdp_port, &tab.id, Duration::from_secs(8)).await;
                    }
                    return Err(format!("failed to lease reopened Gemini tab: {err}"));
                }
            }
        }
        return Err("no saved Gemini session conversation found for --continue; start a fresh chat with --new-chat".into());
    }
    // Dedicated mode allows explicit adoption of verified idle existing
    // Gemini chats. Always prefer a landing page, then a safe old conversation.
    let dedicated = dedicated_browser_pool();
    let deadline = tokio::time::Instant::now() + slot_wait_timeout;
    let hydration_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let guard = CdpUiDispatchGuard::acquire(cdp_port, ui_lock_timeout).await
            .map_err(|e| format!("failed to acquire CDP UI dispatch lock: {e}"))?;
        let live = list_targets(cdp_port, Duration::from_secs(5)).await
            .map_err(|e| format!("cannot refresh Gemini tabs: {e}"))?;
        let strict = cleanup_selectors(selectors);
        if existing_only_fallback {
            // A missing old chat is different from a human gate. Never route
            // this recovery around an authentication, approval or rate-limit
            // block elsewhere in the dedicated pool, and do not open a tab.
            if live.iter().any(|t|t.target_type=="page"
                && managed_tab_origin(cdp_port,&t.id).ok().flatten().is_some()
                && (t.url.contains("accounts.google.com/")||t.url.contains("/sorry/"))) {
                return Err("Gemini pool human action required: managed slot requires sign-in or verification".into());
            }
            for tab in live.iter().filter(|t|t.target_type=="page"&&pool_landing_url(&t.url).is_some()){
                let ws=tab.web_socket_debugger_url.as_deref().ok_or("existing Gemini page has no verified inspection socket")?;
                let cdp=CdpClient::connect(ws,Duration::from_secs(5)).await.map_err(|_|"cannot inspect existing Gemini page before continuation fallback")?;
                let page=tokio::time::timeout(Duration::from_secs(5),probe_page(&cdp,&strict)).await
                    .map_err(|_|"existing Gemini page inspection timed out")?.map_err(|_|"cannot verify existing Gemini page before continuation fallback")?;
                if let Some(block)=pool_human_pause(&page){return Err(format!("Gemini pool human action required: {block}"));}
                if page.rate_limited{return Err("Gemini pool human action required: existing page rate limited; wait normally".into());}
            }
        }
        let mut candidates: Vec<_> = live.iter().filter(|t| t.target_type == "page"
            && (is_fresh_gemini_app_url(&t.url) || (dedicated && is_specific_gemini_chat_url(&t.url)))
            && pool_landing_url(&t.url).is_some()).collect();
        candidates.sort_by_key(|t| !is_fresh_gemini_app_url(&t.url));
        let mut human_block = None;
        let mut hydrating_landing = false;
        for candidate in candidates {
            let Ok(origin) = managed_tab_origin(cdp_port, &candidate.id) else { continue; };
            if origin.is_none() && !dedicated { continue; }
            let Some(ws_url) = candidate.web_socket_debugger_url.as_deref() else { continue; };
            let lease = match CdpTargetLease::try_acquire(cdp_port, &candidate.id, task_id, batch_id, ttl_sec) {
                Ok(Some(lease)) => lease,
                Ok(None) => continue,
                Err(err) => return Err(format!("failed to acquire CDP target lease: {err}")),
            };
            let Ok(cdp) = CdpClient::connect(ws_url, Duration::from_secs(5)).await else { continue; };
            let Ok(Ok(probe)) = tokio::time::timeout(Duration::from_secs(5), probe_page(&cdp, &strict)).await
                else { continue; };
            if let Some(block) = pool_human_pause(&probe) {
                if dedicated { human_block = Some(block); }
                continue;
            }
            if pool_fresh(&probe) && gemini_tab_urls_match(&probe.url, &candidate.url)
                && idle_tab_input_is_empty(&cdp, &strict).await {
                // Explicit dedicated opt-in is the only way to adopt a preexisting
                // unowned page. The lease and strict live proof are held.
                if origin.is_none() {
                    remember_managed_tab(cdp_port, &candidate.id, Some(task_id), batch_id, true)
                        .map_err(|e| format!("could not record dedicated pool adoption: {e}"))?;
                }
                return Ok((candidate.clone(), false, false, lease));
            }
            if dedicated && is_fresh_gemini_app_url(&candidate.url) && !probe.input_ready {
                hydrating_landing = true;
            }
            if !dedicated || !prior_conversation_is_reusable(gateway_port, origin.as_ref(), candidate, &probe).await {
                continue;
            }
            let Some(landing) = pool_landing_url(&candidate.url) else { continue; };
            let Ok(nav) = cdp.navigate(&landing).await else { continue; };
            if nav.get("errorText").and_then(Value::as_str).is_some_and(|v| !v.is_empty()) { continue; }
            // Do not send into a stale/old conversation. Wait for the same target
            // to return to the correct account's landing and an empty composer.
            for _ in 0..10 {
                let Ok(refreshed) = list_targets(cdp_port, Duration::from_secs(5)).await else { break; };
                let Some(tab) = refreshed.into_iter().find(|t| t.id == candidate.id
                    && t.target_type == "page" && gemini_tab_urls_match(&t.url, &landing)) else {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                };
                let Ok(Ok(live_probe)) = tokio::time::timeout(Duration::from_secs(5), probe_page(&cdp, &strict)).await
                    else { break; };
                if let Some(block) = pool_human_pause(&live_probe) { human_block=Some(block); break; }
                if pool_fresh(&live_probe) && gemini_tab_urls_match(&live_probe.url, &landing)
                    && idle_tab_input_is_empty(&cdp, &strict).await {
                    remember_managed_tab(cdp_port, &tab.id, Some(task_id), batch_id, true)
                        .map_err(|e| format!("could not record dedicated pool adoption: {e}"))?;
                    return Ok((tab, false, false, lease));
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
        // Never use a new window to get around a managed page's security challenge.
        if dedicated && (human_block.is_some() || live.iter().any(|t| t.target_type=="page"
            && managed_tab_origin(cdp_port, &t.id).ok().flatten().is_some()
            && (t.url.contains("accounts.google.com/") || t.url.contains("/sorry/")))) {
            return Err(format!("Gemini pool human action required: {}", human_block.unwrap_or("managed slot requires sign-in or verification")));
        }

        if hydrating_landing && tokio::time::Instant::now() < hydration_deadline {
            drop(guard);
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }
        if existing_only_fallback {
            return Err("no verified idle existing Gemini page for continuation fallback; wait for the pool".into());
        }
        let budget = if dedicated {
            let mut counted = live.clone();
            for t in &mut counted {
                if t.target_type=="page" && !is_fresh_gemini_app_url(&t.url)
                    && !is_specific_gemini_chat_url(&t.url)
                    && managed_tab_origin(cdp_port, &t.id).ok().flatten().is_some() {
                    // Budget only: count redirected managed slots, never treat
                    // their real URL as a Gemini page for navigation or dispatch.
                    t.url = GEMINI_APP_URL.to_owned();
                }
            }
            check_gemini_tab_budget(&counted)
        } else { check_gemini_tab_budget(&live) };
        match budget {
            Ok(()) => {
                let tab = open_tab(cdp_port, GEMINI_APP_URL, Duration::from_secs(5)).await
                    .map_err(|e| format!("failed to open Gemini tab via CDP: {e}"))?;
                match CdpTargetLease::try_acquire(cdp_port, &tab.id, task_id, batch_id, ttl_sec) {
                    Ok(Some(lease)) => return Ok((tab, false, true, lease)),
                    Ok(None) => {},
                    // Keep the page on lease errors rather than closing the last Chrome page.
                    Err(err) => return Err(format!("failed to lease newly opened Gemini tab: {err}")),
                }
            }
            Err(capacity) => {
                // An existing managed landing may still be hydrating or another
                // worker may be recycling its leased page. Do not open another.
                let may_become_available = live.iter().any(|t| t.target_type == "page"
                    && (dedicated || super::cdp_lease::managed_tab_origin(cdp_port, &t.id).ok().flatten().is_some())
                    && (is_fresh_gemini_app_url(&t.url)
                        || super::cdp_lease::tab_lease_record_present(cdp_port, &t.id)));
                if !may_become_available || tokio::time::Instant::now() >= deadline {
                    return Err(capacity);
                }
            }
        }
        drop(guard);
        if tokio::time::Instant::now() >= deadline {
            return Err("Gemini chat tab limit reached; timed out waiting for a reusable managed page".into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

pub(super) async fn cancel_remote(
    port: u16,
    task_id: &str,
    abort_inflight: bool,
) -> Result<(), String> {
    post_json::<Value>(
        port,
        &format!("/local/tasks/{task_id}/cancel"),
        &json!({ "abort_inflight": abort_inflight }),
        Duration::from_secs(3),
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

pub(super) async fn finalize_remote(
    port: u16,
    task_id: &str,
    input: FinalizeRemoteInput<'_>,
) -> Result<TaskStatus, String> {
    Box::pin(confirm_remote(port, task_id, input)).await
}

async fn confirm_remote(
    port: u16,
    task_id: &str,
    input: FinalizeRemoteInput<'_>,
) -> Result<TaskStatus, String> {
    let mut payload = json!({
        "status": input.status,
        "summary": input.summary,
        "changed_files": input.changed_files,
        "verification": input.verification,
        "blockers": input.blockers,
        "questions": input.questions,
        "risk_points": input.risk_points,
        "abort_inflight": input.abort_inflight,
    });
    if input.approval_card {
        payload["approval_card"] = Value::Bool(true);
    }
    if let Some(model) = input.actual_model {
        payload["actual_model"] = Value::String(model.to_owned());
    }
    if let Some(code) = input.error_code {
        payload["error_code"] = Value::String(code.to_owned());
    }
    if let Some(ms) = input.duration_ms {
        payload["duration_ms"] = json!(ms);
    }
    if let Some(tool) = input.approval_tool {
        payload["approval_tool"] = Value::String(tool.to_owned());
    }
    #[derive(Deserialize)]
    struct Confirmation {
        task_id: String,
        status: TaskStatus,
        seq: u64,
    }
    let path = format!("/local/tasks/{task_id}");
    let limit = Duration::from_secs(3);
    for attempt in 0..2 {
        let posted =
            post_json::<Confirmation>(port, &format!("{path}/finalize"), &payload, limit).await;
        if let Ok(confirmation) = &posted
            && confirmation.task_id == task_id
            && confirmation.status.is_terminal()
            && confirmation.seq > 0
        {
            return Ok(confirmation.status);
        }
        let snapshot = crate::local_http::get_json::<TaskEnvelope>(port, &path, limit)
            .await
            .map_err(|e| format!("finalization unconfirmed for {task_id}: {e}"))?;
        if snapshot.task.task_id != task_id {
            return Err("finalization returned another task ID".into());
        }
        if snapshot.task.status.is_terminal() {
            return Ok(snapshot.task.status);
        }
        if attempt == 1
            || matches!(
                posted,
                Err(LocalHttpError::HttpStatus {
                    status: 400..=499,
                    ..
                })
            )
        {
            break;
        }
    }
    Err(format!(
        "finalization unconfirmed for {task_id}. Check the task status before retrying."
    ))
}

fn session_path(root: &Path) -> Option<PathBuf> {
    let trash = root.join(".mcp-trash");
    let file = root.join(SESSION_REL_PATH);
    for p in [&trash, &file] {
        if fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink()) {
            return None;
        }
    }
    Some(file)
}

pub(super) fn load_session(root: &Path) -> Option<DelegateSession> {
    let path = session_path(root)?;
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

pub(super) fn save_session(root: &Path, session: &DelegateSession) -> Result<(), String> {
    let path = session_path(root).ok_or_else(|| "unsafe session storage path".to_owned())?;
    let parent = path.parent().ok_or_else(|| "missing parent".to_owned())?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let mut temp = NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
    temp.write_all(&serde_json::to_vec_pretty(session).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    temp.as_file().sync_all().map_err(|e| e.to_string())?;
    temp.persist(&path).map_err(|e| e.error.to_string())?;
    Ok(())
}

fn task_session_path(root: &Path, task_id: &str) -> Result<PathBuf, String> {
    validate_task_id(task_id).map_err(|e| e.to_string())?;
    let trash = root.join(".mcp-trash");
    let sessions_dir = root.join(TASK_SESSIONS_DIR_REL);
    let file = sessions_dir.join(format!("{task_id}.json"));
    for p in [&trash, &sessions_dir, &file] {
        if fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink()) {
            return Err("unsafe task session storage path".to_owned());
        }
    }
    Ok(file)
}

pub(super) fn load_session_for_task(root: &Path, task_id: &str) -> Option<DelegateSession> {
    let path = task_session_path(root, task_id).ok()?;
    let session: DelegateSession = serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    is_gemini_host_url(&session.chat_url).then_some(session)
}

pub(super) fn save_session_for_task(
    root: &Path,
    task_id: &str,
    session: &DelegateSession,
) -> Result<(), String> {
    if !is_gemini_host_url(&session.chat_url) {
        return Err("session chat_url must be on gemini.google.com".to_owned());
    }
    let path = task_session_path(root, task_id)?;
    let parent = path.parent().ok_or_else(|| "missing parent".to_owned())?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    // Re-check after create_dir_all in case a component was replaced.
    let path = task_session_path(root, task_id)?;
    let mut temp = NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
    temp.write_all(&serde_json::to_vec_pretty(session).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    temp.as_file().sync_all().map_err(|e| e.to_string())?;
    temp.persist(&path).map_err(|e| e.error.to_string())?;
    Ok(())
}
