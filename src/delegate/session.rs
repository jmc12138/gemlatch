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

fn gemini_app_segments(url: &str) -> Option<Vec<&str>> {
    let trimmed = url.trim();
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or("");
    if rest.is_empty() {
        return None;
    }
    let (authority, path_and_query) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host = authority.split(':').next().unwrap_or("");
    if !host.eq_ignore_ascii_case("gemini.google.com") {
        return None;
    }
    let path = path_and_query.split(['?', '#']).next().unwrap_or("");
    Some(path.split('/').filter(|s| !s.is_empty()).collect())
}

pub fn is_specific_gemini_chat_url(url: &str) -> bool {
    let Some(segments) = gemini_app_segments(url) else {
        return false;
    };
    match segments.as_slice() {
        ["app", id] => !id.is_empty(),
        ["u", user_idx, "app", id] => {
            !user_idx.is_empty() && user_idx.bytes().all(|b| b.is_ascii_digit()) && !id.is_empty()
        }
        _ => false,
    }
}

pub fn is_fresh_gemini_app_url(url: &str) -> bool {
    let Some(segments) = gemini_app_segments(url) else {
        return false;
    };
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

#[doc = " Count only actual Gemini conversation/landing tabs, not other websites or the usage page."]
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

#[doc = " Only an explicitly dedicated browser may adopt idle existing Gemini pages."]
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

#[doc = " Preserve the account-selector segment when clearing the conversation."]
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

#[doc = " Validate existing managed conversation against the prior exact successful"]
#[doc = " task and persisted report. An unowned conversation in a dedicated browser"]
#[doc = " is eligible only if it has no task marker (or that marker is independently"]
#[doc = " proven completed). Never reclaim a task with an unsettled/unknown state."]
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
    strict.ignore_approval_cards = false;
    for selector in DomSelectors::default().approval_button {
        if !strict.approval_button.contains(&selector) {
            strict.approval_button.push(selector);
        }
    }
    strict
}

#[doc = " Recycle only the exact terminal owned conversation, retaining the Chrome"]
#[doc = " page and its chat history. Wait for UI to settle after a durable report."]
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


#[doc = " Operator-configured five long-lived conversations: one read-only Lead and"]
#[doc = " four execution lanes. The file stores only exact Gemini conversation"]
#[doc = " identity (no query, auth or challenge data) and the last task receipt."]
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedLane {role:String,target_id:String,#[serde(default)]chat:Option<String>,#[serde(default)]last_task_id:Option<String>,#[serde(default)]receipt:Option<FixedReceipt>,#[serde(default)]pending_task_id:Option<String>,#[serde(default)]opening:bool}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedReceipt{path:PathBuf,sha256:String,#[serde(default,skip_serializing_if="Option::is_none")]retired:Option<RetiredProof>}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct TerminalEvidence{
    task_id:String,batch_id:String,revision:u64,checkpoint_token:String,batch_index:usize,status:String,exit_code:i32,exit_reason:String,
    target_id:Option<String>,report_path:PathBuf,report_sha256:String,lease_absent:bool
}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct RetiredProof{
    evidence:TerminalEvidence,chat:String,target_id:String,origin_confirmed:bool,adopted_compound:bool,
    prior_task_id:String,prior_path:PathBuf,prior_sha256:String,
    #[serde(default,skip_serializing_if="Option::is_none")]reopened_from:Option<String>
}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedLanePool {lanes:Vec<FixedLane>,#[serde(default)]open_attempt:Option<FixedOpenIntent>}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct FixedOpenIntent{idx:usize,url:String,prior_targets:Vec<String>}
pub fn fixed_chat_lanes_enabled()->bool {
    std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some()
}
fn fixed_role(batch_id:Option<&str>)->Result<&'static str,String>{
    static FIXED_ROLE_RE:std::sync::LazyLock<regex::Regex>=std::sync::LazyLock::new(||
        regex::Regex::new(r"^j_[0-9a-f]{20}-c[0-9]+-(plan(?:-fmt[0-9]+)?|final|w[0-9]+(?:-v[0-9]+|-repair[0-9]+(?:-correction[0-9]+)?|-correction[0-9]+)?)(?:-r[0-9]+)?$").expect("valid fixed lane stage classifier")
    );
    let id=batch_id.ok_or("fixed conversation lanes require a managed Job batch")?;
    let stage=FIXED_ROLE_RE.captures(id).and_then(|c|c.get(1)).ok_or("fixed lanes refuse unknown or nonmanaged batch identity")?.as_str();
    Ok(if stage.starts_with("plan")||stage=="final"||stage.contains("-v"){"lead"}else{"worker"})
}
pub(super) fn fixed_lane_lead(batch_id:Option<&str>)->Result<bool,String>{
    Ok(fixed_role(batch_id)?=="lead")
}
fn fixed_chat_identity(url:&str)->Option<String>{
    if !url.starts_with("https://gemini.google.com/")||!is_specific_gemini_chat_url(url){return None;}
    Some(url.split(['?','#']).next()?.trim_end_matches('/').to_owned())
}
fn validate_fixed_lanes(p:&FixedLanePool)->Result<(),String>{
    let mut ids=std::collections::BTreeSet::new();let mut chats=std::collections::BTreeSet::new();
    if p.lanes.len()!=5||p.lanes.iter().filter(|l|l.role=="lead").count()!=1||p.lanes.iter().filter(|l|l.role=="worker").count()!=4{return Err("fixed lane config must contain exactly 1 Lead and 4 worker slots".into());}
    for l in &p.lanes{
        if l.target_id.is_empty(){
            if l.chat.is_some()||l.last_task_id.is_some()||l.receipt.is_some()||l.pending_task_id.is_some()||l.opening{return Err("vacant lane cannot own prior or pending work".into());}
        }else if l.target_id.len()!=32||!l.target_id.bytes().all(|b|b.is_ascii_hexdigit())||!ids.insert(l.target_id.to_ascii_lowercase()){return Err("fixed lanes contain invalid or duplicate browser targets".into());}
        if let Some(c)=&l.chat{if fixed_chat_identity(c).as_ref()!=Some(c)||!chats.insert(c.clone()){return Err("fixed lanes contain invalid or duplicate conversation identities".into());}}
        if let Some(t)=&l.last_task_id{validate_task_id(t).map_err(|e|e.to_string())?;}if let Some(t)=&l.pending_task_id{validate_task_id(t).map_err(|e|e.to_string())?;}
        if let Some(r)=&l.receipt{
            if !r.path.is_absolute()||r.sha256.len()!=64||!r.sha256.bytes().all(|b|b.is_ascii_hexdigit())||l.chat.is_none()||l.last_task_id.is_none(){return Err("fixed lane receipt identity invalid".into());}
            if let Some(proof)=&r.retired{
                if proof.target_id!=l.target_id||l.chat.as_deref()!=Some(proof.chat.as_str())||l.last_task_id.as_deref()!=Some(proof.evidence.task_id.as_str())||
                    !proof.prior_path.is_absolute()||proof.prior_sha256.len()!=64||!proof.prior_sha256.bytes().all(|b|b.is_ascii_hexdigit())||
                    validate_task_id(&proof.prior_task_id).is_err()||proof.evidence.report_path!=r.path||proof.evidence.report_sha256!=r.sha256{
                    return Err("fixed lane retired receipt identity invalid".into());
                }
            }
        }
    }
    if let Some(o)=&p.open_attempt{
        if o.idx>=p.lanes.len()||pool_landing_url(&o.url).is_none()||o.prior_targets.len()>256||o.prior_targets.iter().any(|id|id.len()!=32||!id.bytes().all(|b|b.is_ascii_hexdigit())){return Err("invalid fixed pool open intent".into());}
    }
    Ok(())
}
fn vacant_lane(role:&str)->FixedLane{
    FixedLane{role:role.into(),target_id:String::new(),chat:None,last_task_id:None,receipt:None,pending_task_id:None,opening:false}
}
fn empty_fixed_pool()->FixedLanePool{
    FixedLanePool{lanes:std::iter::once(vacant_lane("lead")).chain((0..4).map(|_|vacant_lane("worker"))).collect(),open_attempt:None}
}
fn load_or_initialize_fixed_lanes()->Result<(PathBuf,FixedLanePool),String>{
    let path=PathBuf::from(std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").ok_or("fixed conversation configuration missing")?);
    match fs::symlink_metadata(&path){
        Ok(_)=>read_fixed_lanes(),
        Err(e) if e.kind()==std::io::ErrorKind::NotFound=>{
            let p=empty_fixed_pool();save_fixed_lanes(&path,&p)?;Ok((path,p))
        },
        Err(_)=>Err("fixed lane configuration inaccessible".into())
    }
}
fn read_fixed_lanes()->Result<(PathBuf,FixedLanePool),String>{
    let path=PathBuf::from(std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").ok_or("fixed conversation configuration missing")?);
    let m=fs::symlink_metadata(&path).map_err(|_|"fixed lane configuration inaccessible")?;
    if !m.is_file()||m.file_type().is_symlink()||m.len()>16384{return Err("invalid fixed lane config file".into());}
    let p:FixedLanePool=serde_json::from_slice(&fs::read(&path).map_err(|_|"fixed lane configuration read failed")?).map_err(|_|"invalid fixed lane configuration JSON")?;
    validate_fixed_lanes(&p)?;Ok((path,p))
}
fn save_fixed_lanes(path:&Path,p:&FixedLanePool)->Result<(),String>{
    validate_fixed_lanes(p)?;
    let parent = path.parent().ok_or("fixed lane path has no parent")?;
    persist_json(parent, path, p)
}
fn fixed_lane_unbound(lane:&FixedLane)->bool{lane.chat.is_none()&&lane.last_task_id.is_none()&&lane.receipt.is_none()}
fn fixed_target_index(lane:&FixedLane,live:&[CdpTarget],other_ids:&std::collections::BTreeSet<String>)->Option<usize>{
    if let Some(chat)=&lane.chat{
        if let Some(i)=live.iter().position(|t|t.id==lane.target_id&&t.target_type=="page"&&fixed_chat_identity(&t.url).as_ref()==Some(chat)){return Some(i);}
        if lane.pending_task_id.is_none()&&!lane.opening&&lane.receipt.as_ref().is_none_or(|r|r.retired.is_none()){
            let mut matches=live.iter().enumerate().filter(|(_,t)|t.target_type=="page"&&!other_ids.contains(&t.id)&&fixed_chat_identity(&t.url).as_ref()==Some(chat));
            if let Some((i,_))=matches.next(){if matches.next().is_none(){return Some(i);}}
        }
    }
    live.iter().position(|t|t.target_type=="page"&&t.id==lane.target_id)
}
fn receipt_bytes(path:&Path)->Result<Vec<u8>,String>{
    let m=fs::symlink_metadata(path).map_err(|_|"fixed lane receipt unavailable")?;
    if m.file_type().is_symlink()||!m.is_file(){return Err("fixed lane receipt must be a regular local file".into());}
    crate::budgets::read_file(path,crate::budgets::REPORT_BYTES).map_err(|_|"fixed lane receipt read failed".into())
}
fn bytes_hash(b:&[u8])->String{
    crate::read_output::sha256_hex(b)
}
fn read_receipt(r:&FixedReceipt)->Result<Value,String>{
    let b=receipt_bytes(&r.path)?;
    if bytes_hash(&b)!=r.sha256{return Err("fixed lane receipt hash mismatch".into());}
    serde_json::from_slice(&b).map_err(|_|"fixed lane receipt schema invalid".into())
}
fn receipt_matches(r:&Value,task_id:&str,chat:&str)->bool{
    r["task_id"].as_str()==Some(task_id)&&r["chat_url"].as_str().and_then(fixed_chat_identity).as_deref()==Some(chat)&&r["send_phase"]=="sent"&&r["action_required"].is_null()
}
fn settled_receipt(r:&Value,exact_correction:bool)->bool{
    if !r["report_copy_pending_since"].is_null(){return false;}
    (r["status"]=="completed"&&r["exit_code"].as_i64()==Some(0))||
    (r["status"]=="cancelled"&&r["exit_reason"]=="cancelled")||
    (r["status"]=="failed"&&r["exit_reason"]=="failed")||
    (exact_correction&&r["status"]=="needs_input"&&r["exit_code"].as_i64()==Some(3))
}
fn terminal_evidence_matches(e:&TerminalEvidence,r:&Value,chat:&str,target_id:&str)->bool{
    e.lease_absent && e.checkpoint_token.len()==64&&e.checkpoint_token.bytes().all(|b|b.is_ascii_hexdigit()) && matches!((e.status.as_str(),e.exit_code,e.exit_reason.as_str()),
        ("completed",0,"completed")|("timed_out",5,"timed_out")|("failed",10,"gateway_unreachable")|("failed",12,"cdp_unavailable"))
        && r["task_id"]==e.task_id && r["status"]==e.status && r["exit_code"].as_i64()==Some(i64::from(e.exit_code))
        && r["exit_reason"]==e.exit_reason && r["action_required"].is_null() && r["report_copy_pending_since"].is_null()
        && r["report_copy_error"].is_null() && r["retained_worktree"].is_null()
        && (r["send_phase"]=="sent"||(e.exit_code!=12&&r["send_phase"].is_null()))
        && (r["chat_url"].is_null()||r["chat_url"].as_str().and_then(fixed_chat_identity).as_deref()==Some(chat))
        && (r["target_id"].is_null()||r["target_id"].as_str()==Some(target_id))
        && e.target_id.as_deref().is_none_or(|id|id==target_id)
}
fn retirement_prior_report(record:&FixedReceipt,pid:&str,chat:&str)->Option<Value>{
    if record.retired.is_some(){return None;}
    let r=read_receipt(record).ok()?;
    (receipt_matches(&r,pid,chat)&&settled_receipt(&r,false)&&r["report_copy_error"].is_null()&&r["retained_worktree"].is_null()).then_some(r)
}
fn completed_lane_receipt(record:&FixedReceipt,pid:&str,chat:&str,target_id:&str)->bool{
    retirement_prior_report(record,pid,chat).is_some_and(|r|
        r["status"]=="completed"&&r["exit_code"].as_i64()==Some(0)&&r["exit_reason"]=="completed"&&r["target_id"].as_str()==Some(target_id))
}
fn prior_completed_anchor(record:&FixedReceipt,pid:&str,chat:&str,target_id:&str)->Option<(String,PathBuf,String,String)>{
    if completed_lane_receipt(record,pid,chat,target_id){
        return Some((pid.to_owned(),record.path.clone(),record.sha256.clone(),target_id.to_owned()));
    }
    let proof=record.retired.as_ref()?;
    let r=read_receipt(record).ok()?;
    if !retired_receipt_matches(record,&r,pid,chat,target_id){return None;}
    let anchor_target=proof.reopened_from.as_deref().unwrap_or(proof.target_id.as_str());
    let anchor=FixedReceipt{path:proof.prior_path.clone(),sha256:proof.prior_sha256.clone(),retired:None};
    if completed_lane_receipt(&anchor,&proof.prior_task_id,chat,anchor_target){
        Some((proof.prior_task_id.clone(),proof.prior_path.clone(),proof.prior_sha256.clone(),anchor_target.to_owned()))
    }else{None}
}
fn terminal_origin_binding(origin:Option<&ManagedTabOrigin>,cdp_port:u16,target_id:&str,pid:&str,e:&TerminalEvidence,prior_completed:bool)->Option<(bool,bool)>{
    if e.target_id.as_deref().is_some_and(|id|id!=target_id){return None;}
    if let Some(o)=origin{
        if o.cdp_port!=cdp_port||o.target_id!=target_id||o.task_id.as_deref()!=Some(pid)||o.batch_id.as_deref()!=Some(e.batch_id.as_str()){return None;}
        return Some((true,false));
    }
    if e.target_id.as_deref()==Some(target_id){return Some((false,false));}
    if prior_completed{Some((false,true))}else{None}
}
fn terminal_pending_unique(pool:&FixedLanePool,idx:usize)->bool{
    pool.lanes[idx].pending_task_id.as_ref().is_some_and(|pid|
        pool.lanes.iter().enumerate().all(|(n,l)|l.last_task_id.as_ref()!=Some(pid)&&(n==idx||l.pending_task_id.as_ref()!=Some(pid))))
}
fn pending_browser_matches(lane:&FixedLane,t:&CdpTarget,p:&PageProbe,pid:&str,chat:&str)->bool{
    !lane.opening&&t.target_type=="page"&&lane.pending_task_id.as_deref()==Some(pid)&&lane.last_task_id.as_deref()!=Some(pid)&&lane.target_id==t.id&&
        lane.chat.as_deref()==Some(chat)&&fixed_chat_identity(&t.url).as_deref()==Some(chat)&&pool_idle(p)&&
        gemini_tab_urls_match(&p.url,&t.url)&&p.last_user_task_id.as_deref()==Some(pid)
}
fn retired_receipt_matches(record:&FixedReceipt,r:&Value,pid:&str,chat:&str,target_id:&str)->bool{
    let Some(proof)=record.retired.as_ref()else{return false;};
    let e=&proof.evidence;
    let bound=if proof.adopted_compound{!proof.origin_confirmed&&e.target_id.is_none()}else{proof.origin_confirmed||e.target_id.as_deref()==Some(target_id)};
    if e.task_id!=pid||proof.chat!=chat||proof.target_id!=target_id||e.report_path!=record.path||
        e.report_sha256!=record.sha256||!bound||
        validate_task_id(&proof.prior_task_id).is_err()||proof.prior_task_id==pid||
        fixed_role(Some(&e.batch_id)).is_err()||!terminal_evidence_matches(e,r,chat,target_id){return false;}
    let prior=FixedReceipt{path:proof.prior_path.clone(),sha256:proof.prior_sha256.clone(),retired:None};
    if let Some(old)=proof.reopened_from.as_deref(){
        proof.adopted_compound&&!proof.origin_confirmed&&e.exit_code==12&&e.target_id.is_none()&&
        old!=target_id&&old.len()==32&&old.bytes().all(|b|b.is_ascii_hexdigit())&&
        r["target_id"].is_null()&&completed_lane_receipt(&prior,&proof.prior_task_id,chat,old)
    }else if proof.adopted_compound{completed_lane_receipt(&prior,&proof.prior_task_id,chat,target_id)}
    else{retirement_prior_report(&prior,&proof.prior_task_id,chat).is_some()}
}
fn reopened_terminal_candidate<'a>(lane:&FixedLane,live:&'a [CdpTarget],others:&std::collections::BTreeSet<String>)->Option<&'a CdpTarget>{
    let (Some(chat),Some(pid),Some(prior_id),Some(prior))=(&lane.chat,&lane.pending_task_id,&lane.last_task_id,&lane.receipt)else{return None;};
    if lane.opening||pid==prior_id||live.iter().any(|t|t.id==lane.target_id)||prior_completed_anchor(prior,prior_id,chat,&lane.target_id).is_none(){return None;}
    let mut matching=live.iter().filter(|t|t.target_type=="page"&&fixed_chat_identity(&t.url).as_ref()==Some(chat));
    let t=matching.next()?;
    if matching.next().is_some()||others.contains(&t.id)||t.id.len()!=32||!t.id.bytes().all(|b|b.is_ascii_hexdigit()){return None;}
    Some(t)
}
fn reopened_idle_retired_candidate<'a>(lane:&FixedLane,live:&'a [CdpTarget],others:&std::collections::BTreeSet<String>)->Option<&'a CdpTarget>{
    let (Some(chat),Some(pid),Some(record))=(&lane.chat,&lane.last_task_id,&lane.receipt)else{return None;};
    let proof=record.retired.as_ref()?;
    if lane.opening||lane.pending_task_id.is_some()||proof.target_id!=lane.target_id||proof.chat!=*chat||
        proof.evidence.exit_code!=12||proof.evidence.target_id.is_some()||
        live.iter().any(|t|t.id==lane.target_id)||prior_completed_anchor(record,pid,chat,&lane.target_id).is_none(){return None;}
    let mut matching=live.iter().filter(|t|t.target_type=="page"&&fixed_chat_identity(&t.url).as_ref()==Some(chat));
    let t=matching.next()?;
    if matching.next().is_some()||others.contains(&t.id)||t.id.len()!=32||!t.id.bytes().all(|b|b.is_ascii_hexdigit()){return None;}
    Some(t)
}
#[allow(clippy::too_many_arguments)]
async fn rebind_reopened_idle_retired_lane(cdp_port:u16,selectors:&DomSelectors,lane_path:&Path,lane:&FixedLane,t:&CdpTarget,others:&std::collections::BTreeSet<String>)->Result<Option<FixedLane>,String>{
    let (Some(pid),Some(chat),Some(record))=(lane.last_task_id.as_deref(),lane.chat.as_deref(),lane.receipt.as_ref())else{return Ok(None);};
    let Some(proof)=record.retired.as_ref()else{return Ok(None);};
    let Some((anchor_id,anchor_path,anchor_sha,anchor_target))=prior_completed_anchor(record,pid,chat,&lane.target_id)else{return Ok(None);};
    if super::cdp_lease::tab_lease_record_present(cdp_port,&lane.target_id){return Ok(None);}
    if managed_tab_origin(cdp_port,&t.id).map_err(|_|"reopened retired lane origin unavailable")?.is_some(){return Ok(None);}
    let mut rebound=lane.clone();rebound.target_id=t.id.clone();
    let p=fixed_probe(t,selectors).await?;
    if let Some(block)=fixed_pool_block(&p){return Err(format!("Gemini pool human action required: {block}"));}
    if !retired_idle_page(&rebound,t,&p){return Ok(None);}
    let Some(_lease)=CdpTargetLease::try_acquire(cdp_port,&t.id,pid,Some(&proof.evidence.batch_id),300).map_err(|_|"reopened retired lane lease unavailable")?else{return Ok(None);};
    let live=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"reopened retired lane refresh failed")?;
    let Some(current)=reopened_idle_retired_candidate(lane,&live,others).filter(|v|v.id==t.id)else{return Ok(None);};
    if super::cdp_lease::tab_lease_record_present(cdp_port,&lane.target_id)||
        managed_tab_origin(cdp_port,&t.id).map_err(|_|"reopened retired lane origin unavailable")?.is_some(){return Ok(None);}
    let latest=fixed_probe(current,selectors).await?;
    if let Some(block)=fixed_pool_block(&latest){return Err(format!("Gemini pool human action required: {block}"));}
    if !retired_idle_page(&rebound,current,&latest){return Ok(None);}
    let reopened_from=(anchor_target!=t.id).then_some(anchor_target);
    let updated=FixedReceipt{path:record.path.clone(),sha256:record.sha256.clone(),retired:Some(RetiredProof{
        evidence:proof.evidence.clone(),chat:chat.to_owned(),target_id:t.id.clone(),origin_confirmed:false,adopted_compound:true,
        prior_task_id:anchor_id,prior_path:anchor_path,prior_sha256:anchor_sha,reopened_from
    })};
    if !fixed_receipt_verified(&updated,pid,chat,&t.id,false,true){return Ok(None);}
    let history_key=retired_rebind_history_key(pid,&t.id);
    save_lane_history(lane_path,"rebound-retired-lanes",&history_key,&updated)?;
    rebound.receipt=Some(updated);
    Ok(Some(rebound))
}
#[allow(clippy::too_many_arguments)]
async fn retire_reopened_pending(gateway_port:u16,cdp_port:u16,selectors:&DomSelectors,lane_path:&Path,lane:&FixedLane,unique:bool,t:&CdpTarget,others:&std::collections::BTreeSet<String>)->Result<Option<(FixedLane,CdpTargetLease)>,String>{
    let (Some(pid),Some(prior_id),Some(chat),Some(prior))=(lane.pending_task_id.as_deref(),lane.last_task_id.as_deref(),lane.chat.as_deref(),lane.receipt.as_ref())else{return Ok(None);};
    let Some((anchor_id,anchor_path,anchor_sha,anchor_target))=prior_completed_anchor(prior,prior_id,chat,&lane.target_id)else{return Ok(None);};
    if !unique||super::cdp_lease::tab_lease_record_present(cdp_port,&lane.target_id){return Ok(None);}
    if managed_tab_origin(cdp_port,&t.id).map_err(|_|"reopened lane origin unavailable")?.is_some(){return Ok(None);}
    let old_origin=managed_tab_origin(cdp_port,&lane.target_id).map_err(|_|"prior lane origin unavailable")?;
    if old_origin.as_ref().is_some_and(|o|o.cdp_port!=cdp_port||o.target_id!=lane.target_id||!matches!(o.task_id.as_deref(),Some(id) if id==pid||id==prior_id)){return Ok(None);}
    let route=format!("/local/tasks/{pid}/terminal-lane-evidence");
    let Ok(value)=get_json::<Value>(gateway_port,&route,Duration::from_secs(5)).await else{return Ok(None);};
    let Ok(e)=serde_json::from_value::<TerminalEvidence>(value.clone())else{return Ok(None);};
    if e.task_id!=pid||e.exit_code!=12||e.exit_reason!="cdp_unavailable"||e.target_id.is_some()||fixed_role(Some(&e.batch_id)).ok()!=Some(lane.role.as_str()){return Ok(None);}
    let mut rebound=lane.clone();rebound.target_id=t.id.clone();
    let p=fixed_probe(t,selectors).await?;
    if let Some(block)=fixed_pool_block(&p){return Err(format!("Gemini pool human action required: {block}"));}
    if !pending_browser_matches(&rebound,t,&p,pid,chat){return Ok(None);}
    let Some(lease)=CdpTargetLease::try_acquire(cdp_port,&t.id,pid,Some(&e.batch_id),300).map_err(|_|"reopened terminal lease unavailable")?else{return Ok(None);};
    let live=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"reopened terminal refresh failed")?;
    let Some(current)=reopened_terminal_candidate(lane,&live,others).filter(|v|v.id==t.id)else{return Ok(None);};
    if super::cdp_lease::tab_lease_record_present(cdp_port,&lane.target_id)||
        managed_tab_origin(cdp_port,&t.id).map_err(|_|"reopened lane origin unavailable")?.is_some()||
        managed_tab_origin(cdp_port,&lane.target_id).map_err(|_|"prior lane origin unavailable")?!=old_origin{return Ok(None);}
    let latest=fixed_probe(current,selectors).await?;
    if let Some(block)=fixed_pool_block(&latest){return Err(format!("Gemini pool human action required: {block}"));}
    if !pending_browser_matches(&rebound,current,&latest,pid,chat)||get_json::<Value>(gateway_port,&route,Duration::from_secs(5)).await.ok().as_ref()!=Some(&value){return Ok(None);}
    let reopened_from=(anchor_target!=t.id).then_some(anchor_target);
    let record=FixedReceipt{path:e.report_path.clone(),sha256:e.report_sha256.clone(),retired:Some(RetiredProof{
        evidence:e,chat:chat.to_owned(),target_id:t.id.clone(),origin_confirmed:false,adopted_compound:true,prior_task_id:anchor_id,
        prior_path:anchor_path,prior_sha256:anchor_sha,reopened_from
    })};
    if !fixed_receipt_verified(&record,pid,chat,&t.id,false,true){return Ok(None);}
    save_lane_history(lane_path,"retired-lanes",pid,&record)?;
    rebound.last_task_id=Some(pid.to_owned());rebound.pending_task_id=None;rebound.receipt=Some(record);
    Ok(Some((rebound,lease)))
}
fn retired_origin_current(proof:&RetiredProof,origin:std::io::Result<Option<ManagedTabOrigin>>,cdp_port:u16,target_id:&str)->bool{
    if proof.target_id!=target_id{return false;}
    match origin{
        Ok(Some(o))=>o.cdp_port==cdp_port&&o.target_id==target_id&&o.task_id.as_deref()==Some(proof.evidence.task_id.as_str())&&
            o.batch_id.as_deref()==Some(proof.evidence.batch_id.as_str()),
        Ok(None)=>!proof.origin_confirmed,
        Err(_)=>false,
    }
}
fn retired_receipt_origin_verified(record:&FixedReceipt,cdp_port:u16,target_id:&str)->bool{
    record.retired.as_ref().is_none_or(|proof|retired_origin_current(proof,managed_tab_origin(cdp_port,target_id),cdp_port,target_id))
}
fn fixed_receipt_verified(record:&FixedReceipt,pid:&str,chat:&str,target_id:&str,correction:bool,allow_retired:bool)->bool{
    read_receipt(record).is_ok_and(|r|if record.retired.is_some(){
        allow_retired&&!correction&&retired_receipt_matches(record,&r,pid,chat,target_id)
    }else{receipt_matches(&r,pid,chat)&&settled_receipt(&r,correction)})
}
fn retired_rebind_history_key(pid:&str,target_id:&str)->String{
    let suffix=&bytes_hash(target_id.as_bytes())[..8];
    format!("{pid}_{suffix}")
}
fn save_lane_history(lane_path:&Path,folder:&str,pid:&str,record:&impl Serialize)->Result<(),String>{
    validate_task_id(pid).map_err(|e|e.to_string())?;
    let dir=crate::runtime_state::make_directory(&lane_path.parent().ok_or("fixed lane directory missing")?.join(folder)).map_err(|e|e.to_string())?;
    let path=dir.join(format!("{pid}.json"));
    let b=serde_json::to_vec_pretty(record).map_err(|e|e.to_string())?;
    if path.exists(){
        if receipt_bytes(&path)?==b{return Ok(());}
        return Err("fixed lane retirement history changed".into());
    }
    let mut temp=NamedTempFile::new_in(&dir).map_err(|e|e.to_string())?;
    temp.write_all(&b).map_err(|e|e.to_string())?;
    temp.as_file().sync_all().map_err(|e|e.to_string())?;
    temp.persist_noclobber(path).map_err(|e|e.error.to_string())?;
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn retire_terminal_pending(gateway_port:u16,cdp_port:u16,selectors:&DomSelectors,lane_path:&Path,lane:&mut FixedLane,unique:bool,t:&CdpTarget,p:&PageProbe)->Result<Option<CdpTargetLease>,String>{
    let (Some(pid),Some(prior_id),Some(chat),Some(prior))=(lane.pending_task_id.as_deref(),lane.last_task_id.as_deref(),lane.chat.as_deref(),lane.receipt.as_ref())else{return Ok(None);};
    if !unique||!pending_browser_matches(lane,t,p,pid,chat)||
        retirement_prior_report(prior,prior_id,chat).is_none(){return Ok(None);}
    let origin=managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed terminal origin unavailable")?;
    let Ok(value)=get_json::<Value>(gateway_port,&format!("/local/tasks/{pid}/terminal-lane-evidence"),Duration::from_secs(5)).await else{return Ok(None);};
    let Ok(e)=serde_json::from_value::<TerminalEvidence>(value)else{return Ok(None);};
    let prior_completed=completed_lane_receipt(prior,prior_id,chat,&t.id);
    if e.task_id!=pid||fixed_role(Some(&e.batch_id)).ok()!=Some(lane.role.as_str()){return Ok(None);}
    let Some((origin_confirmed,adopted_compound))=terminal_origin_binding(origin.as_ref(),cdp_port,&t.id,pid,&e,prior_completed)else{return Ok(None);};
    let Some(lease)=CdpTargetLease::try_acquire(cdp_port,&t.id,pid,Some(&e.batch_id),300).map_err(|_|"fixed terminal lease unavailable")?else{return Ok(None);};
    if managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed terminal origin unavailable")?!=origin{return Ok(None);}
    let current=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"fixed terminal refresh failed")?;
    let Some(current)=current.iter().find(|c|c.target_type=="page"&&c.id==t.id&&fixed_chat_identity(&c.url).as_deref()==Some(chat))else{return Ok(None);};
    let latest=fixed_probe(current,selectors).await?;
    if let Some(block)=fixed_pool_block(&latest){return Err(format!("Gemini pool human action required: {block}"));}
    if !pending_browser_matches(lane,current,&latest,pid,chat){return Ok(None);}
    let Ok(value)=get_json::<Value>(gateway_port,&format!("/local/tasks/{pid}/terminal-lane-evidence"),Duration::from_secs(5)).await else{return Ok(None);};
    if value!=serde_json::to_value(&e).map_err(|er|er.to_string())?{return Ok(None);}
    let record=FixedReceipt{path:e.report_path.clone(),sha256:e.report_sha256.clone(),retired:Some(RetiredProof{
        evidence:e,chat:chat.to_owned(),target_id:t.id.clone(),origin_confirmed,adopted_compound,prior_task_id:prior_id.to_owned(),
        prior_path:prior.path.clone(),prior_sha256:prior.sha256.clone(),reopened_from:None
    })};
    if !fixed_receipt_verified(&record,pid,chat,&t.id,false,true){return Ok(None);}
    save_lane_history(lane_path,"retired-lanes",pid,&record)?;
    lane.last_task_id=Some(pid.to_owned());lane.pending_task_id=None;lane.receipt=Some(record);
    Ok(Some(lease))
}
fn unsent_gate_evidence_matches(e:&TerminalEvidence,r:&Value,chat:&str,target_id:&str)->bool{
    e.lease_absent&&e.checkpoint_token.len()==64&&e.checkpoint_token.bytes().all(|b|b.is_ascii_hexdigit())&&
        e.status=="failed"&&e.exit_code==13&&e.exit_reason=="gate_mismatch"&&
        r["task_id"]==e.task_id&&r["status"]=="failed"&&r["exit_code"].as_i64()==Some(13)&&r["exit_reason"]=="gate_mismatch"&&r["send_phase"]=="not_sent"&&
        r["mcp_tool_calls"].as_u64()==Some(0)&&r["changed_files"].as_array().is_some_and(Vec::is_empty)&&
        r["action_required"].is_null()&&r["report_copy_pending_since"].is_null()&&r["report_copy_error"].is_null()&&r["retained_worktree"].is_null()&&
        e.target_id.as_deref().is_none_or(|id|id==target_id)&&
        (r["target_id"].is_null()||r["target_id"].as_str()==Some(target_id))&&
        (r["chat_url"].is_null()||r["chat_url"].as_str().and_then(fixed_chat_identity).as_deref()==Some(chat))
}
fn retired_idle_page(lane:&FixedLane,t:&CdpTarget,p:&PageProbe)->bool{
    !lane.opening&&lane.pending_task_id.is_none()&&lane_live(lane,t)&&
        pool_idle(p)&&gemini_tab_urls_match(&p.url,&t.url)&&lane.last_task_id.as_ref()==p.last_user_task_id.as_ref()&&lane.last_task_id.is_some()
}
fn unsent_conflict_origin(proof:&RetiredProof,origin:&ManagedTabOrigin,cdp_port:u16,target_id:&str)->bool{
    proof.origin_confirmed&&proof.target_id==target_id&&origin.cdp_port==cdp_port&&origin.target_id==target_id&&
        origin.task_id.as_deref().is_some_and(|id|id!=proof.evidence.task_id&&validate_task_id(id).is_ok())&&
        origin.batch_id.is_some()
}
#[allow(clippy::too_many_arguments)]
async fn restore_retired_unsent_origin(gateway_port:u16,cdp_port:u16,selectors:&DomSelectors,lane_path:&Path,pool:&FixedLanePool,idx:usize,t:&CdpTarget,p:&PageProbe)->Result<(),String>{
    let lane=&pool.lanes[idx];
    let (Some(record),Some(pid),Some(chat))=(&lane.receipt,lane.last_task_id.as_deref(),lane.chat.as_deref())else{return Ok(());};
    let Some(proof)=record.retired.as_ref()else{return Ok(());};
    if !proof.origin_confirmed||!retired_idle_page(lane,t,p)||!fixed_receipt_verified(record,pid,chat,&t.id,false,true){return Ok(());}
    let Some(origin)=managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed terminal origin unavailable")?else{return Ok(());};
    if !unsent_conflict_origin(proof,&origin,cdp_port,&t.id){return Ok(());}
    let (Some(attempt),Some(batch))=(origin.task_id.as_deref(),origin.batch_id.as_deref())else{return Ok(());};
    if fixed_role(Some(batch)).ok()!=Some(lane.role.as_str())||
        pool.lanes.iter().any(|l|l.pending_task_id.as_deref()==Some(attempt)||l.last_task_id.as_deref()==Some(attempt)){return Ok(());}
    let route=format!("/local/tasks/{attempt}/unsent-gate-lane-evidence");
    let Ok(value)=get_json::<Value>(gateway_port,&route,Duration::from_secs(5)).await else{return Ok(());};
    let Ok(e)=serde_json::from_value::<TerminalEvidence>(value)else{return Ok(());};
    if e.task_id!=attempt||e.batch_id!=batch{return Ok(());}
    let unsent=FixedReceipt{path:e.report_path.clone(),sha256:e.report_sha256.clone(),retired:None};
    if !read_receipt(&unsent).is_ok_and(|r|unsent_gate_evidence_matches(&e,&r,chat,&t.id)){return Ok(());}
    let Some(_lease)=CdpTargetLease::try_acquire(cdp_port,&t.id,attempt,Some(batch),300).map_err(|_|"fixed terminal lease unavailable")?else{return Ok(());};
    if managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed terminal origin unavailable")?.as_ref()!=Some(&origin){return Ok(());}
    let current=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"fixed terminal refresh failed")?;
    let Some(current)=current.iter().find(|c|c.id==t.id&&c.target_type=="page"&&fixed_chat_identity(&c.url).as_deref()==Some(chat))else{return Ok(());};
    let latest=fixed_probe(current,selectors).await?;
    if let Some(block)=fixed_pool_block(&latest){return Err(format!("Gemini pool human action required: {block}"));}
    if !retired_idle_page(lane,current,&latest){return Ok(());}
    let Ok(value)=get_json::<Value>(gateway_port,&route,Duration::from_secs(5)).await else{return Ok(());};
    if value!=serde_json::to_value(&e).map_err(|er|er.to_string())?||
        !read_receipt(&unsent).is_ok_and(|r|unsent_gate_evidence_matches(&e,&r,chat,&t.id))||
        !fixed_receipt_verified(record,pid,chat,&t.id,false,true){return Ok(());}
    if managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed terminal origin unavailable")?.as_ref()!=Some(&origin){return Ok(());}
    save_lane_history(lane_path,"origin-restores",attempt,&json!({"kind":"verified_unsent_origin_restore_evidence","unsent":e,"origin":origin,"retired":record}))?;
    remember_managed_tab(cdp_port,&t.id,Some(pid),Some(&proof.evidence.batch_id),false).map_err(|e|e.to_string())?;
    if !retired_receipt_origin_verified(record,cdp_port,&t.id){return Err("fixed unsent origin restoration not verified".into());}
    Ok(())
}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveredFinishLaneEvidence{
    task_id:String,batch_id:String,batch_index:usize,checkpoint_token:String,revision:u64,target_id:String,
    report_path:PathBuf,report_sha256:String,archive_sha256:String,raw_sha256:String,chat_url:String
}
fn recovered_finish_matches(e:&RecoveredFinishLaneEvidence,r:&Value,pid:&str,chat:&str,target_id:&str)->bool{
    let valid_hash=|h:&str|h.len()==64&&h.bytes().all(|b|b.is_ascii_hexdigit());
    e.task_id==pid&&e.target_id==target_id&&fixed_chat_identity(&e.chat_url).as_deref()==Some(chat)&&
        [e.checkpoint_token.as_str(),e.report_sha256.as_str(),e.archive_sha256.as_str(),e.raw_sha256.as_str()].iter().all(|h|valid_hash(h))&&
        receipt_matches(r,pid,chat)&&r["target_id"].as_str()==Some(target_id)&&r["status"]=="completed"&&r["exit_code"].as_i64()==Some(0)&&
        r["exit_reason"]=="completed"&&r["partial_output"]!=true&&r["report_copy_pending_since"].is_null()&&r["report_copy_error"].is_null()&&
        r["artifact_status"]=="verified"&&r["retained_worktree"].is_null()&&r["preservation_error"].is_null()&&r["action_required"].is_null()&&
        [r["commit_sha"].as_str(),r["delivery_tree"].as_str()].iter().all(|h|h.is_some_and(|v|v.len()==40&&v.bytes().all(|b|b.is_ascii_hexdigit())))
}
fn normal_pending_checkpoint_matches(task:&Value,cp:&Value,report:&Value,pid:&str,target_id:&str)->bool{
    if task["task_id"].as_str()!=Some(pid)||task["batch_id"].as_str().is_none()||task["batch_id"]!=cp["batch_id"]||
        task["batch_index"].as_u64().is_none()||report["exit_code"].as_i64().is_none()||report["exit_reason"].as_str().is_none(){return false;}
    let Some(items)=cp["items"].as_array()else{return false;};
    let mut hit=items.iter().filter(|i|i["task_id"].as_str()==Some(pid));
    let Some(i)=hit.next()else{return false;};
    hit.next().is_none()&&i["index"]==task["batch_index"]&&i["send_phase"]=="sent"&&i["exit_code"]==report["exit_code"]&&
        i["exit_reason"]==report["exit_reason"]&&(report["status"]!="completed"||i["status"]=="completed")&&(i["target_id"].is_null()||i["target_id"].as_str()==Some(target_id))
}
async fn normal_pending_report_authority(gateway_port:u16,v:&Value,pid:&str,target_id:&str)->bool{
    let Some(batch)=v["task"]["batch_id"].as_str()else{return false;};
    if crate::runtime_state::validate_batch_id(batch).is_err(){return false;}
    get_json::<Value>(gateway_port,&format!("/local/batches/{batch}?progress=true"),Duration::from_secs(5)).await
        .is_ok_and(|cp|normal_pending_checkpoint_matches(&v["task"],&cp,&v["delegate_report"],pid,target_id))
}
#[allow(clippy::too_many_arguments)]
async fn settle_recovered_finish_pending(gateway_port:u16,cdp_port:u16,selectors:&DomSelectors,lane_path:&Path,lane:&mut FixedLane,unique:bool,t:&CdpTarget,p:&PageProbe)->Result<Option<CdpTargetLease>,String>{
    let (Some(pid),Some(prior_id),Some(chat),Some(prior))=(lane.pending_task_id.as_deref(),lane.last_task_id.as_deref(),lane.chat.as_deref(),lane.receipt.as_ref())else{return Ok(None);};
    if !unique||!pending_browser_matches(lane,t,p,pid,chat)||!fixed_receipt_verified(prior,prior_id,chat,&t.id,false,true){return Ok(None);}
    let route=format!("/local/tasks/{pid}/recovered-finish-lane-evidence");
    let Ok(value)=get_json::<Value>(gateway_port,&route,Duration::from_secs(5)).await else{return Ok(None);};
    let Ok(e)=serde_json::from_value::<RecoveredFinishLaneEvidence>(value.clone())else{return Ok(None);};
    if fixed_role(Some(&e.batch_id)).ok()!=Some(lane.role.as_str()){return Ok(None);}
    let record=FixedReceipt{path:e.report_path.clone(),sha256:e.report_sha256.clone(),retired:None};
    if !read_receipt(&record).is_ok_and(|r|recovered_finish_matches(&e,&r,pid,chat,&t.id)){return Ok(None);}
    let origin=managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed recovery origin unavailable")?;
    if origin.as_ref().is_some_and(|o|o.cdp_port!=cdp_port||o.target_id!=t.id||o.task_id.as_deref()!=Some(pid)||o.batch_id.as_deref()!=Some(e.batch_id.as_str())){return Ok(None);}
    let Some(lease)=CdpTargetLease::try_acquire(cdp_port,&t.id,pid,Some(&e.batch_id),300).map_err(|_|"fixed recovery lease unavailable")?else{return Ok(None);};
    if managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed recovery origin unavailable")?!=origin{return Ok(None);}
    let current=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"fixed recovery target refresh failed")?;
    let Some(current)=current.iter().find(|c|c.id==t.id&&c.target_type=="page"&&fixed_chat_identity(&c.url).as_deref()==Some(chat))else{return Ok(None);};
    let latest=fixed_probe(current,selectors).await?;
    if let Some(block)=fixed_pool_block(&latest){return Err(format!("Gemini pool human action required: {block}"));}
    if !pending_browser_matches(lane,current,&latest,pid,chat){return Ok(None);}
    if get_json::<Value>(gateway_port,&route,Duration::from_secs(5)).await.ok().as_ref()!=Some(&value)||
        managed_tab_origin(cdp_port,&t.id).map_err(|_|"fixed recovery origin unavailable")?!=origin||
        !read_receipt(&record).is_ok_and(|r|recovered_finish_matches(&e,&r,pid,chat,&t.id))||
        !fixed_receipt_verified(prior,prior_id,chat,&t.id,false,true){return Ok(None);}
    save_lane_history(lane_path,"recovered-finishes",pid,&e)?;
    settle_recovered_receipt(lane,record,&e)?;
    Ok(Some(lease))
}
fn settle_recovered_receipt(lane:&mut FixedLane,record:FixedReceipt,e:&RecoveredFinishLaneEvidence)->Result<(),String>{
    let (Some(pid),Some(chat),Some(prior),Some(prior_id))=(lane.pending_task_id.as_deref(),lane.chat.as_deref(),lane.receipt.as_ref(),lane.last_task_id.as_deref())else{return Err("fixed recovery binding absent".into());};
    if record.retired.is_some()||!fixed_receipt_verified(prior,prior_id,chat,&lane.target_id,false,true)||
        record.path!=e.report_path||record.sha256!=e.report_sha256||
        !read_receipt(&record).is_ok_and(|r|recovered_finish_matches(e,&r,pid,chat,&lane.target_id)){return Err("fixed recovery receipt changed".into());}
    lane.last_task_id=Some(pid.to_owned());lane.pending_task_id=None;lane.receipt=Some(record);Ok(())
}
fn make_receipt(path:&str,pid:&str,chat:&str)->Result<FixedReceipt,String>{
    let path=fs::canonicalize(path).map_err(|_|"fixed lane report path unavailable")?;
    let b=receipt_bytes(&path)?;
    let r:Value=serde_json::from_slice(&b).map_err(|_|"fixed lane report invalid")?;
    if !receipt_matches(&r,pid,chat){return Err("fixed lane report identity or send phase mismatch".into());}
    Ok(FixedReceipt{path,sha256:bytes_hash(&b),retired:None})
}
fn fixed_prior_session_fields(record:&FixedReceipt,r:&Value,chat:&str,target_id:&str)->(Option<String>,Option<String>){
    let mut ui_mode=r["ui_mode"].as_str().map(str::to_owned);
    let mut web_model=r["web_model"].as_str().map(str::to_owned);
    if let Some(proof)=&record.retired
        && (r["ui_mode"].is_null()||r["web_model"].is_null())
        && proof.chat==chat&&proof.target_id==target_id{
        let prior=FixedReceipt{path:proof.prior_path.clone(),sha256:proof.prior_sha256.clone(),retired:None};
        let verified_prior_target=match proof.reopened_from.as_deref(){
            Some(old) if retired_receipt_matches(record,r,&proof.evidence.task_id,chat,target_id)=>Some(old),
            Some(_)=>None,
            None=>Some(target_id)
        };
        if let Some(expected_target)=verified_prior_target
            && let Some(saved)=retirement_prior_report(&prior,&proof.prior_task_id,chat)
            && saved["status"]=="completed"&&saved["exit_code"].as_i64()==Some(0)&&saved["exit_reason"]=="completed"&&saved["target_id"].as_str()==Some(expected_target){
            if r["ui_mode"].is_null(){ui_mode=saved["ui_mode"].as_str().map(str::to_owned);}
            if r["web_model"].is_null(){web_model=saved["web_model"].as_str().map(str::to_owned);}
        }
    }
    (ui_mode,web_model)
}
pub(super) fn fixed_lane_prior_session(target_id:&str,url:&str)->Result<DelegateSession,String>{
    let (_,p)=read_fixed_lanes()?;
    let l=p.lanes.iter().find(|l|l.target_id==target_id).ok_or("selected target not assigned to a fixed lane")?;
    let prior=l.last_task_id.as_ref().ok_or("fixed lane prior task missing")?;
    let chat=fixed_chat_identity(url).ok_or("fixed lane conversation missing")?;
    let record=l.receipt.as_ref().ok_or("fixed lane durable receipt missing")?;
    let r=read_receipt(record)?;
    if !(if record.retired.is_some(){retired_receipt_matches(record,&r,prior,&chat,target_id)}else{receipt_matches(&r,prior,&chat)}){return Err("fixed lane durable receipt identity mismatch".into());}
    let (ui_mode,web_model)=fixed_prior_session_fields(record,&r,&chat,target_id);
    Ok(DelegateSession{target_id:target_id.into(),chat_url:url.into(),mentioned_app:None,ui_mode,web_model,updated_at:Utc::now().to_rfc3339(),task_id:Some(prior.clone()),batch_id:None})
}
pub(super) fn fixed_lane_prior_task(target_id:&str)->Result<Option<String>,String>{
    let (_,p)=read_fixed_lanes()?;
    let lane=p.lanes.iter().find(|l|l.target_id==target_id).ok_or("selected target not assigned to a fixed lane")?;
    Ok(lane.last_task_id.clone())
}
fn settle_lane_receipt(lane:&mut FixedLane,task_id:&str,chat:&str,report_path:&str)->Result<(),String>{
    if lane.pending_task_id.as_deref()!=Some(task_id){
        if lane.pending_task_id.is_none()&&lane.last_task_id.as_deref()==Some(task_id)&&lane.chat.as_deref()==Some(chat)
            &&lane.receipt.as_ref().and_then(|r|read_receipt(r).ok()).is_some_and(|r|receipt_matches(&r,task_id,chat)){return Ok(());}
        return Err("fixed lane receipt does not own current pending dispatch".into());
    }
    let receipt=make_receipt(report_path,task_id,chat)?;
    lane.receipt=Some(receipt);lane.chat=Some(chat.to_owned());lane.last_task_id=Some(task_id.to_owned());lane.pending_task_id=None;Ok(())
}
pub(super) async fn release_fixed_unsent(cdp_port:u16,task_id:&str)->Result<(),String>{
    if !fixed_chat_lanes_enabled(){return Ok(());}
    let _guard=CdpUiDispatchGuard::acquire(cdp_port,Duration::from_secs(30)).await.map_err(|e|e.to_string())?;
    let (path,mut p)=read_fixed_lanes()?;
    let Some(lane)=p.lanes.iter_mut().find(|l|l.pending_task_id.as_deref()==Some(task_id))else{return Ok(())};
    lane.pending_task_id=None;save_fixed_lanes(&path,&p)
}
pub(super) async fn persist_fixed_lane_chat(cdp_port:u16,target_id:&str,task_id:&str,url:&str,report_path:&str)->Result<(),String>{
    if !fixed_chat_lanes_enabled(){return Ok(());}
    let chat=fixed_chat_identity(url).ok_or("fixed lane task did not report a specific Gemini conversation")?;
    validate_task_id(task_id).map_err(|e|e.to_string())?;
    let _guard=CdpUiDispatchGuard::acquire(cdp_port,Duration::from_secs(30)).await.map_err(|e|e.to_string())?;
    let (path,mut p)=read_fixed_lanes()?;
    let lane=p.lanes.iter_mut().find(|l|l.target_id==target_id).ok_or("fixed lane target no longer exists")?;
    settle_lane_receipt(lane,task_id,&chat,report_path)?;
    save_fixed_lanes(&path,&p)
}
fn pool_rate_limit(p: &PageProbe) -> String {
    format!("rate limited; wait normally; retry_after_sec={}", p.retry_after_sec.unwrap_or(crate::runtime_state::DEFAULT_RETRY_AFTER_SEC))
}
fn fixed_pool_block(p: &PageProbe) -> Option<String> {
    pool_human_pause(p).map(str::to_owned).or_else(|| if p.rate_limited { Some(pool_rate_limit(p)) } else if !p.logged_in { Some("sign-in requires human action".into()) } else { None })
}
fn fixed_app_target(t:&CdpTarget)->bool{t.target_type=="page"&&pool_landing_url(&t.url).is_some()}
fn fixed_gate_url(url:&str)->bool{url.contains("accounts.google.com/")||url.contains("/sorry/")}
const FIXED_PROBE_TIMEOUT:Duration=Duration::from_secs(10);
fn is_transient_fixed_probe_error(err:&str)->bool{
    matches!(err,"fixed lane inspection timed out"|"fixed lane inspection connection unavailable")
}
async fn fixed_probe(t:&CdpTarget,selectors:&DomSelectors)->Result<PageProbe,String>{
    let ws=t.web_socket_debugger_url.as_deref().ok_or("fixed lane cannot be inspected")?;
    let cdp=CdpClient::connect(ws,Duration::from_secs(5)).await.map_err(|_|"fixed lane inspection connection unavailable")?;
    tokio::time::timeout(FIXED_PROBE_TIMEOUT,probe_page(&cdp,selectors)).await.map_err(|_|"fixed lane inspection timed out".to_string())?.map_err(|_|"fixed lane inspection failed".into())
}
async fn bootstrap_prior(gateway_port:u16,cdp_port:u16,t:&CdpTarget,p:&PageProbe)->Option<FixedLane>{
    let chat=fixed_chat_identity(&t.url)?;
    let pid=p.last_user_task_id.as_deref()?;
    let origin=managed_tab_origin(cdp_port,&t.id).ok().flatten()?;
    if origin.task_id.as_deref()!=Some(pid){return None;}
    let batch=origin.batch_id.as_deref()?;
    let role=fixed_role(Some(batch)).ok()?;
    let cp=get_json::<Value>(gateway_port,&format!("/local/batches/{batch}?progress=true"),Duration::from_secs(5)).await.ok()?;
    if cp["batch_id"].as_str()!=Some(batch)||!matches!(cp["status"].as_str(),Some("completed"|"partial"|"failed"|"cancelled"|"aborted")){return None;}
    let item=cp["items"].as_array()?.iter().find(|i|i["task_id"].as_str()==Some(pid)&&i["target_id"].as_str()==Some(t.id.as_str())&&i["send_phase"]=="sent")?;
    if !matches!(item["status"].as_str(),Some("completed"|"cancelled"|"failed")){return None;}
    let receipt=make_receipt(item["report_path"].as_str()?,pid,&chat).ok()?;
    let final_report=read_receipt(&receipt).ok()?;if !final_report["report_copy_pending_since"].is_null()||!settled_receipt(&final_report,false){return None;}
    Some(FixedLane{role:role.into(),target_id:t.id.clone(),chat:Some(chat),last_task_id:Some(pid.into()),receipt:Some(receipt),pending_task_id:None,opening:false})
}
fn surplus_identity_clear(pool:&FixedLanePool,t:&CdpTarget,p:&PageProbe)->bool{
    fixed_app_target(t)&&pool_idle(p)&&gemini_tab_urls_match(&p.url,&t.url)
        &&!pool.lanes.iter().any(|l|l.target_id==t.id||l.pending_task_id.as_ref().is_some_and(|pending|p.last_user_task_id.as_ref()==Some(pending)))
}
#[doc = " A gateway-created blank landing has no task to finalize. It is eligible"]
#[doc = " only when its durable origin explicitly has neither task nor batch, exact"]
#[doc = " target/port match, and the live page proves it has never sent a message."]
fn managed_never_dispatched(origin:&ManagedTabOrigin,cdp_port:u16,t:&CdpTarget,p:&PageProbe)->bool{
    origin.cdp_port==cdp_port&&origin.target_id==t.id&&origin.task_id.is_none()&&origin.batch_id.is_none()&&pool_fresh(p)&&gemini_tab_urls_match(&p.url,&t.url)
}
async fn surplus_owner_settled(gateway_port:u16,cdp_port:u16,t:&CdpTarget,p:&PageProbe)->bool{
    match managed_tab_origin(cdp_port,&t.id){
        Ok(None)=>p.last_user_task_id.is_none(),
        Ok(Some(origin)) if origin.task_id.is_none()=>managed_never_dispatched(&origin,cdp_port,t,p),
        Ok(Some(_))=>bootstrap_prior(gateway_port,cdp_port,t,p).await.is_some(),
        Err(_)=>false,
    }
}
fn adopt_vacant(pool:&mut FixedLanePool,lane:FixedLane)->bool{
    if pool.lanes.iter().any(|l|l.target_id==lane.target_id){return false;}
    let Some(slot)=pool.lanes.iter_mut().find(|l|l.role==lane.role&&l.target_id.is_empty())else{return false;};
    *slot=lane;true
}
fn lane_live(l:&FixedLane,t:&CdpTarget)->bool{
    fixed_app_target(t)&&t.id==l.target_id&&l.chat.as_ref().is_none_or(|chat|fixed_chat_identity(&t.url).as_ref()==Some(chat))
}
fn retired_targets_intact(pool:&FixedLanePool,live:&[CdpTarget])->bool{
    pool.lanes.iter().all(|l|l.receipt.as_ref().and_then(|r|r.retired.as_ref()).is_none_or(|proof|
        l.target_id==proof.target_id&&l.chat.as_deref()==Some(proof.chat.as_str())&&live.iter().any(|t|lane_live(l,t))))
}
#[doc = " Caller holds cross-process UI guard; no prompt is sent. Surplus closing is"]
#[doc = " startup/explicit idle preparation only and never touches non-Gemini tabs,"]
#[doc = " historical records, drafts, generating pages or human/action gates."]
async fn ensure_fixed_pool_step(gateway_port:u16,cdp_port:u16,selectors:&DomSelectors,live:&[CdpTarget],cleanup:bool)->Result<Option<(PathBuf,FixedLanePool)>,String>{
    let (path,mut pool)=load_or_initialize_fixed_lanes()?;
    if !retired_targets_intact(&pool,live){
        for i in 0..pool.lanes.len(){
            let others=pool.lanes.iter().enumerate().filter(|(n,_)|*n!=i).map(|(_,l)|l.target_id.clone()).collect();
            if let Some(t)=reopened_idle_retired_candidate(&pool.lanes[i],live,&others){
                if let Some(rebound)=rebind_reopened_idle_retired_lane(cdp_port,selectors,&path,&pool.lanes[i],t,&others).await?{
                    pool.lanes[i]=rebound;
                    save_fixed_lanes(&path,&pool)?;
                    return Ok(None);
                }
            }else if pool.lanes[i].receipt.as_ref().is_some_and(|r|r.retired.is_some())
                && let Some(t)=reopened_terminal_candidate(&pool.lanes[i],live,&others){
                if let Some((rebound,_lease))=retire_reopened_pending(gateway_port,cdp_port,selectors,&path,&pool.lanes[i],terminal_pending_unique(&pool,i),t,&others).await?{
                    pool.lanes[i]=rebound;
                    save_fixed_lanes(&path,&pool)?;
                    return Ok(None);
                }
                return Err("reopened pending lane not yet proven terminal and idle; no replay or replacement".into());
            }
        }
        if pool.lanes.iter().any(|l|l.receipt.as_ref().is_some_and(|r|r.retired.is_some())&&live.iter().any(|t|t.id==l.target_id&&fixed_gate_url(&t.url))){
            return Err("Gemini pool human action required: retired lane requires sign-in or verification".into());
        }
        return Err("retired fixed lane target or chat changed; no replacement or surplus cleanup performed".into());
    }
    if let Some(intent)=pool.open_attempt.clone(){
        let new:Vec<_>=live.iter().filter(|t|t.target_type=="page"&&!intent.prior_targets.contains(&t.id)).collect();
        if new.len()!=1{return Err("previous pool open is unconfirmed; no additional page opened".into());}
        let target=new[0];
        if !(gemini_tab_urls_match(&target.url,&intent.url)||target.url=="about:blank"||fixed_gate_url(&target.url)){return Err("previous pool open target cannot be identified; no additional page opened".into());}
        pool.lanes[intent.idx].target_id=target.id.clone();pool.lanes[intent.idx].opening=true;pool.open_attempt=None;
        save_fixed_lanes(&path,&pool)?;
    }
    let mut changed=false;
    for i in 0..pool.lanes.len(){
        let others=pool.lanes.iter().enumerate().filter(|(n,_)|*n!=i).map(|(_,l)|l.target_id.clone()).collect();
        if let Some(t)=reopened_terminal_candidate(&pool.lanes[i],live,&others){
            if let Some((rebound,_lease))=retire_reopened_pending(gateway_port,cdp_port,selectors,&path,&pool.lanes[i],terminal_pending_unique(&pool,i),t,&others).await?{
                pool.lanes[i]=rebound;
                save_fixed_lanes(&path,&pool)?;
                return Ok(None);
            }
            return Err("reopened pending lane not yet proven terminal and idle; no replay or replacement".into());
        }
        let lane=&mut pool.lanes[i];
        if let Some(idx)=fixed_target_index(lane,live,&others){
            let t=&live[idx];
            if fixed_gate_url(&t.url){return Err("Gemini pool human action required: sign-in or verification".into());}
            if lane.opening{
                let route_ready=fixed_app_target(t)&&lane.chat.as_ref().is_none_or(|chat|fixed_chat_identity(&t.url).as_ref()==Some(chat));
                if !route_ready{return Ok(None);}
                let p=fixed_probe(t,selectors).await?;
                if let Some(block)=pool_human_pause(&p).map(str::to_owned).or_else(|| p.rate_limited.then(|| pool_rate_limit(&p))){return Err(format!("Gemini pool human action required: {block}"));}
                if !pool_idle(&p){return Ok(None);}
                lane.opening=false;changed=true;
            }
            if t.url=="about:blank"||t.url.is_empty(){return Ok(None);}
            if fixed_app_target(t)&&lane.chat.as_ref().is_some_and(|chat|fixed_chat_identity(&t.url).as_ref()==Some(chat))&&lane.target_id!=t.id{lane.target_id=t.id.clone();changed=true;}
            if lane_live(lane,t){continue;}
        }
        if lane.opening||lane.pending_task_id.is_some(){return Err("missing fixed lane has pending work or an uncertain open; reconcile exact target before replacing it".into());}
        if fixed_lane_unbound(lane)&&!lane.target_id.is_empty(){lane.target_id.clear();changed=true;}
    }
    if changed{save_fixed_lanes(&path,&pool)?;}
    let apps:Vec<_>=live.iter().filter(|t|fixed_app_target(t)).collect();
    let all_present=pool.lanes.iter().all(|l|apps.iter().any(|t|lane_live(l,t)));
    if all_present&&(!cleanup||apps.len()<=5){return Ok(Some((path,pool)));}
    let mut candidates=vec![];
    for t in &apps{
        let p=fixed_probe(t,selectors).await?;
        if let Some(block)=fixed_pool_block(&p){return Err(format!("Gemini pool human action required: {block}"));}
        if !pool.lanes.iter().any(|l|lane_live(l,t))&&pool_idle(&p)&&gemini_tab_urls_match(&p.url,&t.url)
            &&!super::cdp_lease::tab_lease_record_present(cdp_port,&t.id){candidates.push((*t,p));}
    }
    for (t,p) in &candidates{
        if let Some(lane)=bootstrap_prior(gateway_port,cdp_port,t,p).await{changed|=adopt_vacant(&mut pool,lane);}
    }
    for (t,p) in &candidates{
        if !pool_fresh(p)||pool.lanes.iter().any(|l|l.target_id==t.id){continue;}
        if let Some(slot)=pool.lanes.iter_mut().find(|l|l.target_id.is_empty()){
            slot.target_id=t.id.clone();changed=true;
        }
    }
    if changed{save_fixed_lanes(&path,&pool)?;}
    let remaining=pool.lanes.iter().position(|l|!apps.iter().any(|t|lane_live(l,t)));
    if cleanup&&(apps.len()>5||remaining.is_some()&&apps.len()>=5){
        for (t,p) in &candidates{
            if !surplus_identity_clear(&pool,t,p)||!surplus_owner_settled(gateway_port,cdp_port,t,p).await{continue;}
            let Some(_lease)=CdpTargetLease::try_acquire(cdp_port,&t.id,"t_c1ea0000",None,300).map_err(|_|"cannot acquire surplus Gemini lease")?else{continue;};
            let refreshed=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"surplus tab refresh failed")?;
            let Some(current)=refreshed.iter().find(|v|v.id==t.id)else{return Ok(None);};
            let latest=fixed_probe(current,selectors).await?;
            if !surplus_identity_clear(&pool,current,&latest)||!gemini_tab_urls_match(&current.url,&t.url)
                ||!surplus_owner_settled(gateway_port,cdp_port,current,&latest).await{continue;}
            close_tab(cdp_port,&current.id,Duration::from_secs(5)).await.map_err(|_|"surplus Gemini close result uncertain; inspect existing tabs before retrying")?;
            if list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"cannot verify surplus close")?.iter().any(|v|v.id==current.id){return Err("surplus Gemini close not verified; no further page mutation".into());}
            return Ok(None);
        }
        return Err("surplus Gemini pages are not verified idle; no additional page opened or forced closed".into());
    }
    let Some(idx)=remaining else{return Ok(Some((path,pool)));};
    if apps.len()>=5{return Err("five Gemini chat pages already exist but a role lacks verified conversation; no extra page opened".into());}
    let lane=&pool.lanes[idx];
    let url=if let Some(chat)=&lane.chat{
        let prior=lane.last_task_id.as_deref().ok_or("missing bound lane prior task")?;
        let record=lane.receipt.as_ref().ok_or("missing bound lane durable receipt")?;
        if !fixed_receipt_verified(record,prior,chat,&lane.target_id,false,false){return Err("missing lane has no verified settled conversation; no replacement opened".into());}
        chat.clone()
    }else{
        let accounts:std::collections::BTreeSet<_>=apps.iter().filter_map(|t|pool_landing_url(&t.url)).collect();
        if accounts.len()>1{return Err("multiple Gemini account landing paths; no automatic new page opened".into());}
        accounts.into_iter().next().unwrap_or_else(||GEMINI_APP_URL.into())
    };
    pool.open_attempt=Some(FixedOpenIntent{idx,url:url.clone(),prior_targets:live.iter().filter(|t|t.target_type=="page").map(|t|t.id.clone()).collect()});
    save_fixed_lanes(&path,&pool)?;
    let opened=open_tab(cdp_port,&url,Duration::from_secs(10)).await.map_err(|_|"Gemini pool open result uncertain; inspect existing pages before any retry")?;
    pool.open_attempt=None;
    pool.lanes[idx].target_id=opened.id.clone();pool.lanes[idx].opening=true;
    save_fixed_lanes(&path,&pool)?;
    Ok(None)
}
#[derive(Default)]
struct FixedPoolReadiness{lead:usize,workers:usize}
impl FixedPoolReadiness{
    fn count_verified(&mut self,lane:&FixedLane,verified:bool){
        if !verified||lane.pending_task_id.is_some()||lane.opening||lane.target_id.is_empty(){return;}
        match lane.role.as_str(){"lead"=>self.lead+=1,"worker"=>self.workers+=1,_=>{}}
    }
    fn report(&self,required_workers:usize)->Option<Value>{
        if !(1..=4).contains(&required_workers)||self.lead!=1||self.workers<required_workers{return None;}
        let degraded=self.workers<4;
        Some(json!({"status":if degraded{"degraded"}else{"ready"},"lead":self.lead,"workers":self.workers,"ready":self.lead+self.workers,"required_workers":required_workers,"degraded":degraded}))
    }
}
pub async fn prepare_fixed_chat_pool(gateway_port:u16,cdp_port:u16)->Result<Value,String>{
    prepare_fixed_chat_pool_for_job(gateway_port,cdp_port,4).await
}
pub async fn prepare_fixed_chat_pool_for_job(gateway_port:u16,cdp_port:u16,required_workers:usize)->Result<Value,String>{
    if !(1..=4).contains(&required_workers){return Err("fixed pool requires one to four execution workers".into());}
    let strict=cleanup_selectors(&DomSelectors::default());
    let deadline=tokio::time::Instant::now()+Duration::from_secs(60);
    let mut latest=FixedPoolReadiness::default();
    loop{
        let guard=CdpUiDispatchGuard::acquire(cdp_port,Duration::from_secs(10)).await.map_err(|e|e.to_string())?;
        let live=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|_|"cannot refresh fixed lanes")?;
        if let Some((path,mut pool))=ensure_fixed_pool_step(gateway_port,cdp_port,&strict,&live,true).await?{
            let mut readiness=FixedPoolReadiness::default();
            let mut probes=Vec::new();
            let mut transient_probe_err:Option<String>=None;
            for (idx,lane) in pool.lanes.iter().enumerate(){
                let Some(t)=live.iter().find(|t|t.id==lane.target_id)else{continue;};
                if !fixed_app_target(t){continue;}
                let p=match fixed_probe(t,&strict).await{
                    Ok(p)=>p,
                    Err(err) if is_transient_fixed_probe_error(&err)=>{transient_probe_err.get_or_insert(err);continue;}
                    Err(err)=>return Err(err),
                };
                if let Some(block)=fixed_pool_block(&p){return Err(format!("Gemini pool human action required: {block}"));}
                probes.push((idx,t,p));
            }
            if let Some(err)=transient_probe_err{
                drop(guard);
                if tokio::time::Instant::now()>=deadline{return Err(err);}
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
            for (idx,t,p) in probes{
                let unique=terminal_pending_unique(&pool,idx);
                if let Some(_lease)=settle_recovered_finish_pending(gateway_port,cdp_port,&strict,&path,&mut pool.lanes[idx],unique,t,&p).await?{
                    save_fixed_lanes(&path,&pool)?;
                }else if let Some(_lease)=retire_terminal_pending(gateway_port,cdp_port,&strict,&path,&mut pool.lanes[idx],unique,t,&p).await?{
                    save_fixed_lanes(&path,&pool)?;
                }
                restore_retired_unsent_origin(gateway_port,cdp_port,&strict,&path,&pool,idx,t,&p).await?;
                let lane=&pool.lanes[idx];
                let prior_verified=if let (Some(chat),Some(prior),Some(receipt))=(&lane.chat,&lane.last_task_id,&lane.receipt){
                    pool_idle(&p)&&p.last_user_task_id.as_ref()==Some(prior)&&fixed_receipt_verified(receipt,prior,chat,&t.id,false,true)&&
                        retired_receipt_origin_verified(receipt,cdp_port,&t.id)
                }else{fixed_lane_unbound(lane)&&pool_fresh(&p)};
                readiness.count_verified(lane,prior_verified&&lane_live(lane,t)&&gemini_tab_urls_match(&p.url,&t.url));
            }
            if let Some(report)=readiness.report(required_workers){return Ok(report);}
            latest=readiness;
        }
        drop(guard);
        if tokio::time::Instant::now()>=deadline{
            return Err(format!("fixed Gemini lanes not yet verified idle: lead={}, workers={}, required_workers={required_workers}; no unrelated page changed",latest.lead,latest.workers));
        }
        tokio::time::sleep(Duration::from_millis(350)).await;
    }
}
#[allow(clippy::too_many_arguments)]
async fn select_fixed_lane(gateway_port:u16,cdp_port:u16,batch_id:Option<&str>,preferred:Option<&str>,selectors:&DomSelectors,task_id:&str,ttl_sec:u64,lock_timeout:Duration,wait:Duration)->Result<(CdpTarget,bool,bool,CdpTargetLease),String>{
    let role=fixed_role(batch_id)?;
    let allow_retired=preferred.is_none()&&batch_id.is_some_and(|id|!id.contains("-repair")&&!id.contains("-correction"));
    let deadline=tokio::time::Instant::now()+wait;
    let strict=cleanup_selectors(selectors);
    loop{
        let guard=CdpUiDispatchGuard::acquire(cdp_port,lock_timeout).await.map_err(|e|format!("fixed lane UI lock: {e}"))?;
        let live=list_targets(cdp_port,Duration::from_secs(5)).await.map_err(|e|format!("cannot refresh fixed lanes: {e}"))?;
        let Some((path,mut pool))=ensure_fixed_pool_step(gateway_port,cdp_port,&strict,&live,false).await?else{
            drop(guard);
            if tokio::time::Instant::now()>=deadline{return Err("fixed Gemini pool initialization still pending; no prompt sent".into());}
            tokio::time::sleep(Duration::from_millis(350)).await;continue;
        };
        let mut candidates=vec![];let mut used=std::collections::BTreeSet::new();
        let mut transient_probe_err:Option<String>=None;
        for (idx,lane) in pool.lanes.iter().enumerate(){
            let others=pool.lanes.iter().enumerate().filter(|(n,_)|*n!=idx).map(|(_,l)|l.target_id.clone()).collect();
            let Some(i)=fixed_target_index(lane,&live,&others)else{continue;};
            let t=&live[i];
            if !used.insert(t.id.clone()){return Err("fixed lane target collision".into());}
            if fixed_gate_url(&t.url){return Err("Gemini pool human action required: fixed lane requires sign-in or verification".into());}
            if pool_landing_url(&t.url).is_none(){continue;}
            if super::cdp_lease::tab_lease_is_active(cdp_port,&t.id){continue;}
            let probe=match fixed_probe(t,&strict).await{
                Ok(probe)=>probe,
                Err(err) if is_transient_fixed_probe_error(&err)=>{transient_probe_err.get_or_insert(err);continue;}
                Err(err)=>return Err(err),
            };
            if let Some(block)=fixed_pool_block(&probe){return Err(format!("Gemini pool human action required: {block}"));}
            if lane.role==role&&pool_idle(&probe)&&gemini_tab_urls_match(&probe.url,&t.url){
                candidates.push((idx,t.clone(),probe));
            }
        }
        if let Some(err)=transient_probe_err{
            drop(guard);
            if tokio::time::Instant::now()>=deadline{return Err(err);}
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }
        candidates.sort_by_key(|(_,t,_)|(!preferred.is_some_and(|u|fixed_chat_identity(u).is_some()&&fixed_chat_identity(u)==fixed_chat_identity(&t.url)),!is_specific_gemini_chat_url(&t.url)));
        for (idx,t,probe) in candidates{
            if let Some(pid)=pool.lanes[idx].pending_task_id.clone(){
                let unique=terminal_pending_unique(&pool,idx);
                if allow_retired&&let Some(_lease)=settle_recovered_finish_pending(gateway_port,cdp_port,&strict,&path,&mut pool.lanes[idx],unique,&t,&probe).await?{
                    save_fixed_lanes(&path,&pool)?;
                }else if let Ok(v)=get_json::<Value>(gateway_port,&format!("/local/tasks/{pid}"),Duration::from_secs(5)).await
                    && normal_pending_report_authority(gateway_port,&v,&pid,&t.id).await{
                    let report=&v["delegate_report"];
                    if v["task"]["task_id"].as_str()==Some(pid.as_str())&&report["task_id"].as_str()==Some(pid.as_str())&&report["report_copy_pending_since"].is_null(){
                        if let Some(chat)=fixed_chat_identity(&t.url){
                            let lane=&mut pool.lanes[idx];
                            if probe.last_user_task_id.as_deref()==Some(pid.as_str())&&lane.chat.as_ref().is_none_or(|prior|prior==&chat)
                                &&receipt_matches(report,&pid,&chat)&&settled_receipt(report,false)
                                &&let Some(report_path)=report["report_path"].as_str()
                                &&settle_lane_receipt(lane,&pid,&chat,report_path).is_ok(){
                                lane.target_id=t.id.clone();save_fixed_lanes(&path,&pool)?;
                            }
                        }
                    }
                }
                if allow_retired&&pool.lanes[idx].pending_task_id.is_some(){
                    let unique=terminal_pending_unique(&pool,idx);
                    if let Some(_lease)=retire_terminal_pending(gateway_port,cdp_port,&strict,&path,&mut pool.lanes[idx],unique,&t,&probe).await?{
                        save_fixed_lanes(&path,&pool)?;
                    }
                }
                if pool.lanes[idx].pending_task_id.is_some(){continue;}
            }
            if allow_retired{restore_retired_unsent_origin(gateway_port,cdp_port,&strict,&path,&pool,idx,&t,&probe).await?;}
            let lane=&pool.lanes[idx];if lane.opening{continue;}
            let specific=fixed_chat_identity(&t.url);
            let prior=probe.last_user_task_id.clone();
            let mut receipt=lane.receipt.clone();
            let prior_verified=if let Some(chat)=&specific{
                let Some(pid)=prior.as_deref() else{continue;};
                if validate_task_id(pid).is_err(){continue;}
                if receipt.as_ref().is_some_and(|r|r.retired.is_some()){
                    if lane.last_task_id.as_deref()!=Some(pid){continue;}
                }else{
                    let origin=managed_tab_origin(cdp_port,&t.id).ok().flatten();
                    if lane.last_task_id.as_deref()!=Some(pid)&&origin.as_ref().and_then(|v|v.task_id.as_deref())!=Some(pid){continue;}
                }
                if lane.chat.as_ref().is_some_and(|c|c!=chat){continue;}
                if receipt.is_none(){
                    let Ok(v)=get_json::<Value>(gateway_port,&format!("/local/tasks/{pid}"),Duration::from_secs(5)).await else{continue;};
                    let Some(p)=v["delegate_report"]["report_path"].as_str()else{continue;};
                    let Ok(b)=make_receipt(p,pid,chat)else{continue;};receipt=Some(b);
                }
                let Some(record)=receipt.as_ref()else{continue;};
                let correction=preferred.is_some_and(|u|fixed_chat_identity(u).as_ref()==Some(chat));
                fixed_receipt_verified(record,pid,chat,&t.id,correction,allow_retired)&&
                    retired_receipt_origin_verified(record,cdp_port,&t.id)
            }else{fixed_lane_unbound(lane)&&pool_fresh(&probe)};
            if !prior_verified{continue;}
            let lease=match CdpTargetLease::try_acquire(cdp_port,&t.id,task_id,batch_id,ttl_sec){Ok(Some(l))=>l,Ok(None)=>continue,Err(e)=>return Err(format!("fixed conversation lease: {e}"))};
            if receipt.as_ref().is_some_and(|r|!retired_receipt_origin_verified(r,cdp_port,&t.id)){continue;}
            let l=&mut pool.lanes[idx];l.target_id=t.id.clone();l.chat=specific.clone();l.last_task_id=prior;l.receipt=if specific.is_some(){receipt}else{None};l.pending_task_id=Some(task_id.to_owned());
            save_fixed_lanes(&path,&pool)?;
            return Ok((t,specific.is_some(),false,lease));
        }
        drop(guard);
        if tokio::time::Instant::now()>=deadline{return Err(format!("no verified idle {role} conversation in the five fixed lanes; no other chat opened"));}
        tokio::time::sleep(Duration::from_millis(750)).await;
    }
}
#[cfg(test)]
mod fixed_lane_tests{
    #[test]
    fn pool_gate_retains_provider_retry_hint() {
        let probe = super::PageProbe { rate_limited: true, retry_after_sec: Some(37), ..Default::default() };
        assert_eq!(super::fixed_pool_block(&probe).as_deref(), Some("rate limited; wait normally; retry_after_sec=37"));
        let unknown = super::PageProbe { retry_after_sec: None, ..probe };
        let expected = format!("rate limited; wait normally; retry_after_sec={}", crate::runtime_state::DEFAULT_RETRY_AFTER_SEC);
        assert_eq!(super::fixed_pool_block(&unknown).as_deref(), Some(expected.as_str()));
    }

    use super::*;
    #[test]fn retired_proof_is_distinct_from_original_failed_report_and_correction(){
        let d=tempfile::tempdir().unwrap();
        let chat="https://gemini.google.com/app/abc";
        let target="11111111111111111111111111111111";
        let prior_id="t_00000000000000000000000000000001";
        let pid="t_00000000000000000000000000000002";
        let prior_path=d.path().join("prior.json");
        let prior_doc=json!({"task_id":prior_id,"chat_url":chat,"target_id":target,"send_phase":"sent","status":"completed","exit_code":0,"exit_reason":"completed","ui_mode":"task","web_model":"Neon"});
        fs::write(&prior_path,serde_json::to_vec(&prior_doc).unwrap()).unwrap();
        let prior=make_receipt(prior_path.to_str().unwrap(),prior_id,chat).unwrap();
        let report_path=d.path().join("failure.json");
        for (status,code,reason) in [("completed",0,"completed"),("timed_out",5,"timed_out"),("failed",10,"gateway_unreachable"),("failed",12,"cdp_unavailable")] {
            let original=json!({"task_id":pid,"status":status,"exit_code":code,"exit_reason":reason,"send_phase":(code==12).then_some("sent")});
            let bytes=serde_json::to_vec(&original).unwrap();
            fs::write(&report_path,&bytes).unwrap();
            let path=fs::canonicalize(&report_path).unwrap();
            let hash=bytes_hash(&bytes);
            let evidence=TerminalEvidence{task_id:pid.into(),batch_id:"j_0123456789abcdef0123-c0-w0".into(),revision:13,checkpoint_token:"1".repeat(64),batch_index:0,status:status.into(),exit_code:code,exit_reason:reason.into(),target_id:None,report_path:path.clone(),report_sha256:hash.clone(),lease_absent:true};
            let mut record=FixedReceipt{path,sha256:hash,retired:Some(RetiredProof{evidence,chat:chat.into(),target_id:target.into(),origin_confirmed:true,adopted_compound:false,prior_task_id:prior_id.into(),prior_path:prior.path.clone(),prior_sha256:prior.sha256.clone(),reopened_from:None})};
            assert!(fixed_receipt_verified(&record,pid,chat,target,false,true));
            if code==12 {
                let new_id="t_00000000000000000000000000000003";
                let recovered_path=d.path().join("recovered.json");
                let recovered_doc=json!({"task_id":new_id,"chat_url":chat,"target_id":target,"send_phase":"sent","status":"completed","exit_code":0,"exit_reason":"completed","artifact_status":"verified","commit_sha":"a".repeat(40),"delivery_tree":"b".repeat(40)});
                fs::write(&recovered_path,serde_json::to_vec(&recovered_doc).unwrap()).unwrap();
                let recovered_record=make_receipt(recovered_path.to_str().unwrap(),new_id,chat).unwrap();
                let mut e=RecoveredFinishLaneEvidence{task_id:new_id.into(),target_id:target.into(),chat_url:chat.into(),report_path:recovered_record.path.clone(),report_sha256:recovered_record.sha256.clone(),archive_sha256:"a".repeat(64),raw_sha256:"b".repeat(64),checkpoint_token:"c".repeat(64),batch_id:"new-batch".into(),batch_index:0,revision:17};
                let task=json!({"task_id":new_id,"batch_id":"new-batch","batch_index":0});
                let mut cp=json!({"batch_id":"new-batch","items":[{"task_id":new_id,"index":0,"send_phase":"sent","exit_code":10,"exit_reason":"gateway_unreachable","target_id":target,"status":"gateway_unreachable"}]});
                assert!(!normal_pending_checkpoint_matches(&task,&cp,&recovered_doc,new_id,target));
                cp["items"][0]["exit_code"]=json!(0);cp["items"][0]["exit_reason"]=json!("completed");cp["items"][0]["status"]=json!("completed");
                assert!(normal_pending_checkpoint_matches(&task,&cp,&recovered_doc,new_id,target));
                let mut lane=FixedLane{role:"worker".into(),target_id:target.into(),chat:Some(chat.into()),last_task_id:Some(pid.into()),receipt:Some(record.clone()),pending_task_id:Some(new_id.into()),opening:false};
                e.target_id="different".into();assert!(settle_recovered_receipt(&mut lane,recovered_record.clone(),&e).is_err());e.target_id=target.into();
                e.archive_sha256="invalid".into();assert!(settle_recovered_receipt(&mut lane,recovered_record.clone(),&e).is_err());e.archive_sha256="a".repeat(64);
                assert!(settle_recovered_receipt(&mut lane,recovered_record,&e).is_ok());
                assert_eq!(lane.last_task_id.as_deref(),Some(new_id));assert!(lane.pending_task_id.is_none());assert!(lane.receipt.unwrap().retired.is_none());
                for phase in [Value::Null,json!("not_sent"),json!("sending"),json!("send_state_unknown")] {
                    let mut bad=original.clone();bad["send_phase"]=phase;
                    assert!(!terminal_evidence_matches(&record.retired.as_ref().unwrap().evidence,&bad,chat,target));
                }
            }
            assert_eq!(fixed_prior_session_fields(&record,&original,chat,target),(Some("task".into()),Some("Neon".into())));
            let present=json!({"ui_mode":"chat","web_model":"Carbon"});
            assert_eq!(fixed_prior_session_fields(&record,&present,chat,target),(Some("chat".into()),Some("Carbon".into())));
            assert_eq!(fixed_prior_session_fields(&record,&json!({"ui_mode":"chat","web_model":null}),chat,target),(Some("chat".into()),Some("Neon".into())));
            assert_eq!(fixed_prior_session_fields(&record,&original,chat,"wrong"),(None,None));
            assert_eq!(fixed_prior_session_fields(&record,&original,"wrong",target),(None,None));
            assert_eq!(fixed_prior_session_fields(&prior,&original,chat,target),(None,None));
            let exact=ManagedTabOrigin{cdp_port:9222,target_id:target.into(),task_id:Some(pid.into()),batch_id:Some("j_0123456789abcdef0123-c0-w0".into())};
            let mut conflict=exact.clone();conflict.task_id=Some(prior_id.into());
            let proof=record.retired.as_ref().unwrap();
            assert!(retired_origin_current(proof,Ok(Some(exact.clone())),9222,target));
            assert!(!retired_origin_current(proof,Ok(Some(conflict.clone())),9222,target));
            assert!(!retired_origin_current(proof,Ok(None),9222,target));
            assert!(!retired_origin_current(proof,Err(std::io::Error::other("origin corrupt")),9222,target));
            let mut wrong_batch=exact.clone();wrong_batch.batch_id=Some("wrong-batch".into());
            assert!(!retired_origin_current(proof,Ok(Some(wrong_batch)),9222,target));
            let mut wrong_target=exact.clone();wrong_target.target_id="wrong".into();
            assert!(!retired_origin_current(proof,Ok(Some(wrong_target)),9222,target));
            let mut wrong_port=exact.clone();wrong_port.cdp_port=9223;
            assert!(!retired_origin_current(proof,Ok(Some(wrong_port)),9222,target));
            let mut pool=empty_fixed_pool();pool.lanes[1].target_id=target.into();pool.lanes[1].chat=Some(chat.into());
            pool.lanes[1].last_task_id=Some(pid.into());pool.lanes[1].receipt=Some(record.clone());
            let mut page=CdpTarget{id:target.into(),target_type:"page".into(),title:String::new(),url:chat.into(),web_socket_debugger_url:None};
            assert!(retired_targets_intact(&pool,&[page.clone()]));
            page.id="wrong".into();assert!(!retired_targets_intact(&pool,&[page.clone()]));
            page.id=target.into();page.url="https://gemini.google.com/app/wrong".into();assert!(!retired_targets_intact(&pool,&[page]));
            assert!(!retired_targets_intact(&pool,&[]));
            assert!(retirement_prior_report(&record,pid,chat).is_none());
            for field in ["report_copy_error","retained_worktree"]{
                let mut bad=prior_doc.clone();bad[field]=json!("not settled");
                let bytes=serde_json::to_vec(&bad).unwrap();fs::write(&prior_path,&bytes).unwrap();
                record.retired.as_mut().unwrap().prior_sha256=bytes_hash(&bytes);
                assert!(!fixed_receipt_verified(&record,pid,chat,target,false,true));
                assert_eq!(fixed_prior_session_fields(&record,&original,chat,target),(None,None));
            }
            fs::write(&prior_path,serde_json::to_vec(&prior_doc).unwrap()).unwrap();record.retired.as_mut().unwrap().prior_sha256=prior.sha256.clone();
            assert!(!fixed_receipt_verified(&record,pid,chat,target,true,true));
            assert!(!fixed_receipt_verified(&record,pid,chat,target,false,false));
            assert!(!fixed_receipt_verified(&record,pid,chat,"22222222222222222222222222222222",false,true));
            assert!(!fixed_receipt_verified(&record,pid,"https://gemini.google.com/app/other",target,false,true));
            assert!(!receipt_matches(&original,pid,chat));
            for (field,value) in [("action_required",json!("human")),("report_copy_pending_since",json!(12)),("send_phase",json!("send_state_unknown")),("target_id",json!("wrong"))] {
                let mut bad=original.clone();bad[field]=value;
                assert!(!terminal_evidence_matches(&record.retired.as_ref().unwrap().evidence,&bad,chat,target));
            }
            record.retired.as_mut().unwrap().origin_confirmed=false;
            assert!(!fixed_receipt_verified(&record,pid,chat,target,false,true));
            record.retired.as_mut().unwrap().adopted_compound=true;
            assert!(fixed_receipt_verified(&record,pid,chat,target,false,true));
            let proof=record.retired.as_ref().unwrap();
            assert!(retired_origin_current(proof,Ok(None),9222,target));
            assert!(retired_origin_current(proof,Ok(Some(exact.clone())),9222,target));
            assert!(!retired_origin_current(proof,Ok(Some(conflict.clone())),9222,target));
            assert!(!retired_origin_current(proof,Err(std::io::Error::other("origin corrupt")),9222,target));
            let mut wrong_prior=prior_doc.clone();
            wrong_prior["status"]=json!("failed");wrong_prior["exit_code"]=json!(2);wrong_prior["exit_reason"]=json!("failed");
            let wrong_bytes=serde_json::to_vec(&wrong_prior).unwrap();
            fs::write(&prior_path,&wrong_bytes).unwrap();
            record.retired.as_mut().unwrap().prior_sha256=bytes_hash(&wrong_bytes);
            assert!(!fixed_receipt_verified(&record,pid,chat,target,false,true));
            let mut wrong_target_prior=prior_doc.clone();wrong_target_prior["target_id"]=json!("wrong");
            let wrong_bytes=serde_json::to_vec(&wrong_target_prior).unwrap();
            fs::write(&prior_path,&wrong_bytes).unwrap();
            record.retired.as_mut().unwrap().prior_sha256=bytes_hash(&wrong_bytes);
            assert!(!fixed_receipt_verified(&record,pid,chat,target,false,true));
            fs::write(&prior_path,serde_json::to_vec(&prior_doc).unwrap()).unwrap();
            record.retired.as_mut().unwrap().prior_sha256=prior.sha256.clone();
            assert!(fixed_receipt_verified(&record,pid,chat,target,false,true));
            record.retired.as_mut().unwrap().evidence.target_id=Some(target.into());
            assert!(!fixed_receipt_verified(&record,pid,chat,target,false,true));
            record.retired.as_mut().unwrap().adopted_compound=false;
            assert!(fixed_receipt_verified(&record,pid,chat,target,false,true));
            let proof=record.retired.as_ref().unwrap();
            assert!(retired_origin_current(proof,Ok(None),9222,target));
            assert!(retired_origin_current(proof,Ok(Some(exact.clone())),9222,target));
            assert!(!retired_origin_current(proof,Ok(Some(conflict)),9222,target));
            fs::write(&report_path,b"{}").unwrap();
            assert!(!fixed_receipt_verified(&record,pid,chat,target,false,true));
        }
        assert_eq!(prior.sha256,bytes_hash(&fs::read(&prior.path).unwrap()));
    }
    #[test]fn unsent_gate_origin_restore_requires_exact_terminal_proof_and_old_marker(){
        let pid="t_00000000000000000000000000000001";let attempt="t_00000000000000000000000000000002";
        let chat="https://gemini.google.com/app/abc";let target="11111111111111111111111111111111";
        let batch="j_0123456789abcdef0123-c0-w0";
        let old=TerminalEvidence{task_id:pid.into(),batch_id:batch.into(),revision:13,checkpoint_token:"1".repeat(64),batch_index:0,status:"completed".into(),exit_code:0,exit_reason:"completed".into(),target_id:None,report_path:PathBuf::from("fixture"),report_sha256:"0".repeat(64),lease_absent:true};
        let mut proof=RetiredProof{evidence:old,chat:chat.into(),target_id:target.into(),origin_confirmed:true,adopted_compound:false,prior_task_id:"task_prior".into(),prior_path:PathBuf::from("prior"),prior_sha256:"2".repeat(64),reopened_from:None};
        let mut origin=ManagedTabOrigin{cdp_port:9222,target_id:target.into(),task_id:Some(attempt.into()),batch_id:Some(batch.into())};
        assert!(unsent_conflict_origin(&proof,&origin,9222,target));
        origin.task_id=Some(pid.into());assert!(!unsent_conflict_origin(&proof,&origin,9222,target));
        origin.task_id=Some(attempt.into());proof.origin_confirmed=false;assert!(!unsent_conflict_origin(&proof,&origin,9222,target));
        proof.origin_confirmed=true;origin.target_id="wrong".into();assert!(!unsent_conflict_origin(&proof,&origin,9222,target));
        let mut e=proof.evidence.clone();e.task_id=attempt.into();e.status="failed".into();e.exit_code=13;e.exit_reason="gate_mismatch".into();
        let r=json!({"task_id":attempt,"status":"failed","exit_code":13,"exit_reason":"gate_mismatch","send_phase":"not_sent","mcp_tool_calls":0,"changed_files":[]});
        assert!(unsent_gate_evidence_matches(&e,&r,chat,target));
        for (field,value) in [("task_id",json!(pid)),("status",json!("completed")),("send_phase",json!("sent")),("send_phase",Value::Null),("exit_reason",json!("gateway_unreachable")),("mcp_tool_calls",json!(1)),("changed_files",json!(["file"])),("action_required",json!("human")),("report_copy_error",json!("error")),("report_copy_pending_since",json!(1)),("retained_worktree",json!("retained")),("chat_url",json!("https://gemini.google.com/app/wrong")),("target_id",json!("wrong"))]{
            let mut bad=r.clone();bad[field]=value;assert!(!unsent_gate_evidence_matches(&e,&bad,chat,target));
        }
        e.target_id=Some("wrong".into());assert!(!unsent_gate_evidence_matches(&e,&r,chat,target));
        e.target_id=None;e.lease_absent=false;assert!(!unsent_gate_evidence_matches(&e,&r,chat,target));
        let mut lane=vacant_lane("worker");lane.target_id=target.into();lane.chat=Some(chat.into());lane.last_task_id=Some(pid.into());
        let page=CdpTarget{id:target.into(),target_type:"page".into(),title:String::new(),url:chat.into(),web_socket_debugger_url:None};
        let mut probe=PageProbe{url:chat.into(),logged_in:true,input_ready:true,input_empty:true,last_user_task_id:Some(pid.into()),..Default::default()};
        assert!(retired_idle_page(&lane,&page,&probe));
        probe.last_user_task_id=Some(attempt.into());assert!(!retired_idle_page(&lane,&page,&probe));
        probe.last_user_task_id=Some(pid.into());probe.approval_card_visible=true;assert!(!retired_idle_page(&lane,&page,&probe));
        probe.approval_card_visible=false;lane.pending_task_id=Some(attempt.into());assert!(!retired_idle_page(&lane,&page,&probe));
    }
    #[test]fn adopted_terminal_binding_requires_prior_completion_exact_marker_and_unique_pending(){
        let pid="t_00000000000000000000000000000002";let prior="t_00000000000000000000000000000001";
        let chat="https://gemini.google.com/app/abc";let target="11111111111111111111111111111111";
        let batch="j_0123456789abcdef0123-c0-w0";
        let mut e=TerminalEvidence{task_id:pid.into(),batch_id:batch.into(),revision:13,checkpoint_token:"1".repeat(64),batch_index:0,status:"completed".into(),exit_code:0,exit_reason:"completed".into(),target_id:None,report_path:PathBuf::from("fixture"),report_sha256:"0".repeat(64),lease_absent:true};
        assert_eq!(terminal_origin_binding(None,9222,target,pid,&e,true),Some((false,true)));
        assert_eq!(terminal_origin_binding(None,9222,target,pid,&e,false),None);
        let mut origin=ManagedTabOrigin{cdp_port:9222,target_id:target.into(),task_id:Some(pid.into()),batch_id:Some(batch.into())};
        assert_eq!(terminal_origin_binding(Some(&origin),9222,target,pid,&e,true),Some((true,false)));
        origin.task_id=Some(prior.into());
        assert_eq!(terminal_origin_binding(Some(&origin),9222,target,pid,&e,true),None);
        e.target_id=Some("22222222222222222222222222222222".into());
        assert_eq!(terminal_origin_binding(None,9222,target,pid,&e,true),None);
        e.target_id=Some(target.into());
        assert_eq!(terminal_origin_binding(None,9222,target,pid,&e,false),Some((false,false)));
        assert_eq!(terminal_origin_binding(Some(&origin),9222,target,pid,&e,true),None);
        let mut pool=empty_fixed_pool();
        let lane=&mut pool.lanes[1];lane.target_id=target.into();lane.chat=Some(chat.into());lane.last_task_id=Some(prior.into());lane.pending_task_id=Some(pid.into());
        let mut t=CdpTarget{id:target.into(),target_type:"page".into(),title:String::new(),url:chat.into(),web_socket_debugger_url:None};
        let mut p=PageProbe{url:chat.into(),logged_in:true,input_ready:true,input_empty:true,last_user_task_id:Some(pid.into()),..Default::default()};
        assert!(pending_browser_matches(&pool.lanes[1],&t,&p,pid,chat));assert!(terminal_pending_unique(&pool,1));
        p.last_user_task_id=Some(prior.into());assert!(!pending_browser_matches(&pool.lanes[1],&t,&p,pid,chat));
        p.last_user_task_id=Some(pid.into());p.captcha_required=true;assert!(!pending_browser_matches(&pool.lanes[1],&t,&p,pid,chat));
        p.captcha_required=false;t.id="22222222222222222222222222222222".into();assert!(!pending_browser_matches(&pool.lanes[1],&t,&p,pid,chat));
        t.id=target.into();t.url="https://gemini.google.com/app/other".into();p.url=t.url.clone();assert!(!pending_browser_matches(&pool.lanes[1],&t,&p,pid,chat));
        pool.lanes[2].pending_task_id=Some(pid.into());assert!(!terminal_pending_unique(&pool,1));
        pool.lanes[2].pending_task_id=None;pool.lanes[2].last_task_id=Some(pid.into());assert!(!terminal_pending_unique(&pool,1));
    }
    #[test]fn reopened_terminal_needs_unique_chat_and_old_receipt(){
        let d=tempfile::tempdir().unwrap();let chat="https://gemini.google.com/app/abc";
        let old="11111111111111111111111111111111";let new="22222222222222222222222222222222";
        let prior_id="t_00000000000000000000000000000001";let pid="t_00000000000000000000000000000002";
        let prior_path=d.path().join("prior.json");
        fs::write(&prior_path,serde_json::to_vec(&json!({"task_id":prior_id,"chat_url":chat,"target_id":old,"send_phase":"sent","status":"completed","exit_code":0,"exit_reason":"completed","ui_mode":"task","web_model":"Neon"})).unwrap()).unwrap();
        let prior=make_receipt(prior_path.to_str().unwrap(),prior_id,chat).unwrap();
        let lane=FixedLane{role:"worker".into(),target_id:old.into(),chat:Some(chat.into()),last_task_id:Some(prior_id.into()),receipt:Some(prior.clone()),pending_task_id:Some(pid.into()),opening:false};
        let t=CdpTarget{id:new.into(),target_type:"page".into(),title:String::new(),url:chat.into(),web_socket_debugger_url:None};
        let others=std::collections::BTreeSet::new();let live=vec![t.clone()];
        assert_eq!(reopened_terminal_candidate(&lane,&live,&others).map(|t|t.id.as_str()),Some(new));
        let mut orig=t.clone();orig.id=old.into();assert!(reopened_terminal_candidate(&lane,&[t.clone(),orig],&others).is_none());
        let mut dup=t.clone();dup.id="33333333333333333333333333333333".into();assert!(reopened_terminal_candidate(&lane,&[t.clone(),dup],&others).is_none());
        assert!(reopened_terminal_candidate(&lane,&live,&std::collections::BTreeSet::from([new.into()])).is_none());
        let mut wrong=t.clone();wrong.url="https://gemini.google.com/app/other".into();assert!(reopened_terminal_candidate(&lane,&[wrong],&others).is_none());
        let report=d.path().join("failure.json");let raw=json!({"task_id":pid,"status":"failed","exit_code":12,"exit_reason":"cdp_unavailable","send_phase":"sent"});
        let bytes=serde_json::to_vec(&raw).unwrap();fs::write(&report,&bytes).unwrap();let path=fs::canonicalize(&report).unwrap();let hash=bytes_hash(&bytes);
        let e=TerminalEvidence{task_id:pid.into(),batch_id:"j_0123456789abcdef0123-c0-w0".into(),revision:13,checkpoint_token:"1".repeat(64),batch_index:0,status:"failed".into(),exit_code:12,exit_reason:"cdp_unavailable".into(),target_id:None,report_path:path.clone(),report_sha256:hash.clone(),lease_absent:true};
        let mut record=FixedReceipt{path,sha256:hash,retired:Some(RetiredProof{evidence:e,chat:chat.into(),target_id:new.into(),origin_confirmed:false,adopted_compound:true,prior_task_id:prior_id.into(),prior_path:prior.path.clone(),prior_sha256:prior.sha256.clone(),reopened_from:Some(old.into())})};
        assert!(fixed_receipt_verified(&record,pid,chat,new,false,true));assert!(!fixed_receipt_verified(&record,pid,chat,new,true,true));
        assert_eq!(fixed_prior_session_fields(&record,&raw,chat,new),(Some("task".into()),Some("Neon".into())));
        assert_eq!(fixed_prior_session_fields(&record,&raw,chat,old),(None,None));
        assert_eq!(fixed_prior_session_fields(&record,&raw,"https://gemini.google.com/app/other",new),(None,None));
        record.retired.as_mut().unwrap().reopened_from=Some("33333333333333333333333333333333".into());assert!(!fixed_receipt_verified(&record,pid,chat,new,false,true));
        assert_eq!(fixed_prior_session_fields(&record,&raw,chat,new),(None,None));
        record.retired.as_mut().unwrap().reopened_from=Some(old.into());record.retired.as_mut().unwrap().evidence.target_id=Some(old.into());assert!(!fixed_receipt_verified(&record,pid,chat,new,false,true));

        // Secondary Chrome restart while holding a retired receipt (both idle and pending)
        record.retired.as_mut().unwrap().evidence.target_id=None;
        let third="44444444444444444444444444444444";
        let pid3="t_00000000000000000000000000000003";
        let t3=CdpTarget{id:third.into(),target_type:"page".into(),title:String::new(),url:chat.into(),web_socket_debugger_url:None};
        let idle_retired=FixedLane{role:"worker".into(),target_id:new.into(),chat:Some(chat.into()),last_task_id:Some(pid.into()),receipt:Some(record.clone()),pending_task_id:None,opening:false};
        assert_eq!(reopened_idle_retired_candidate(&idle_retired,&[t3.clone()],&others).map(|v|v.id.as_str()),Some(third));
        assert!(reopened_idle_retired_candidate(&idle_retired,&[t3.clone(),t.clone()],&others).is_none());
        let anchor=prior_completed_anchor(&record,pid,chat,new).unwrap();
        assert_eq!(anchor.0,prior_id);assert_eq!(anchor.3,old);
        let pending_retired=FixedLane{pending_task_id:Some(pid3.into()),..idle_retired.clone()};
        assert_eq!(reopened_terminal_candidate(&pending_retired,&[t3.clone()],&others).map(|v|v.id.as_str()),Some(third));
        assert!(reopened_idle_retired_candidate(&pending_retired,&[t3.clone()],&others).is_none());
        // Tampered retired receipt must fail closed on both idle and secondary pending reopen
        let mut tampered=record.clone();tampered.retired.as_mut().unwrap().reopened_from=Some("55555555555555555555555555555555".into());
        let bad_lane=FixedLane{receipt:Some(tampered),..idle_retired};
        assert!(reopened_idle_retired_candidate(&bad_lane,&[t3.clone()],&others).is_none());
        let bad_pending=FixedLane{pending_task_id:Some(pid3.into()),..bad_lane};
        assert!(reopened_terminal_candidate(&bad_pending,&[t3],&others).is_none());
    }
    #[test]fn retired_rebind_history_key_is_valid_and_collision_free(){
        let dir=tempfile::tempdir().unwrap();
        let lane_path=dir.path().join("fixed-lanes.json");
        let pid="t_0123456789abcdef0123456789abcdef";
        let k1=super::retired_rebind_history_key(pid,"short");
        let k2=super::retired_rebind_history_key(pid,"target-with-nonhex-Z!");
        let k3=super::retired_rebind_history_key(pid,"target-\u{4e2d}\u{6587}");
        assert_ne!(k1,k2);assert_ne!(k2,k3);assert_ne!(k1,k3);
        for (k,val) in [(&k1,"first"),(&k2,"second"),(&k3,"third")]{
            crate::runtime_state::validate_task_id(k).unwrap();
            super::save_lane_history(&lane_path,"rebound-retired-lanes",k,&serde_json::json!({"v":val})).unwrap();
        }
    }
    #[test]fn transient_fixed_probe_error_never_swallows_human_or_protocol_errors(){
        assert!(super::is_transient_fixed_probe_error("fixed lane inspection timed out"));
        assert!(super::is_transient_fixed_probe_error("fixed lane inspection connection unavailable"));
        assert!(!super::is_transient_fixed_probe_error("fixed lane inspection failed"));
        assert!(!super::is_transient_fixed_probe_error("fixed lane cannot be inspected"));
        assert!(!super::is_transient_fixed_probe_error("Gemini pool human action required: sign-in requires human action"));
        assert!(!super::is_transient_fixed_probe_error("Gemini pool human action required: rate limited; wait normally; retry_after_sec=60"));
    }
    #[test]fn scoped_readiness_counts_only_verified_idle_roles(){
        let mut pool=empty_fixed_pool();
        for (i,lane) in pool.lanes.iter_mut().enumerate(){lane.target_id=format!("{i:032x}");}
        for lane in &mut pool.lanes[2..]{lane.pending_task_id=Some("task_pending".into());}
        let mut ready=FixedPoolReadiness::default();
        for lane in &pool.lanes{ready.count_verified(lane,true);}
        assert_eq!((ready.lead,ready.workers),(1,1));
        let partial=ready.report(1).unwrap();
        assert_eq!(partial["status"],"degraded");assert_eq!(partial["ready"],2);
        assert_eq!(partial["lead"],1);assert_eq!(partial["workers"],1);
        assert_eq!(partial["required_workers"],1);assert_eq!(partial["degraded"],true);
        assert!(ready.report(2).is_none());assert!(ready.report(4).is_none());
        assert!(ready.report(0).is_none());assert!(ready.report(5).is_none());
        assert!(pool.lanes[2..].iter().all(|lane|lane.pending_task_id.is_some()));
        let mut blocked=FixedPoolReadiness::default();
        pool.lanes[0].opening=true;
        for lane in &pool.lanes{blocked.count_verified(lane,true);}
        assert_eq!((blocked.lead,blocked.workers),(0,1));assert!(blocked.report(1).is_none());
        pool.lanes[0].opening=false;
        for lane in &mut pool.lanes[2..]{lane.pending_task_id=None;}
        let mut full=FixedPoolReadiness::default();
        for lane in &pool.lanes{full.count_verified(lane,true);}
        assert_eq!(full.report(4).unwrap()["ready"],5);assert_eq!(full.report(1).unwrap()["degraded"],false);
        let mut unverified=FixedPoolReadiness::default();
        unverified.count_verified(&pool.lanes[0],true);
        unverified.count_verified(&pool.lanes[1],false);
        assert!(unverified.report(1).is_none());
    }
    #[test]fn exact_managed_roles(){
        let j="j_0123456789abcdef0123";
        for x in ["c2-plan","c2-plan-fmt1-r2","c2-w3-v0","c2-w3-v1-r1","c2-final"]{assert_eq!(fixed_role(Some(&format!("{j}-{x}"))).unwrap(),"lead");}
        for x in ["c2-w3","c2-w3-repair1","c2-w3-repair1-correction1-r1"]{assert_eq!(fixed_role(Some(&format!("{j}-{x}"))).unwrap(),"worker");}
        assert!(fixed_role(Some("other")).is_err());
    }
    #[test]fn finalized_managed_receipt_survives_rewrite_and_restart(){
        let dir=tempfile::tempdir().unwrap();
        let config=dir.path().join("lanes.json");
        let mut pool=FixedLanePool{lanes:(0..5).map(|i|FixedLane{role:if i==0{"lead"}else{"worker"}.into(),target_id:format!("{i:032x}"),chat:None,last_task_id:None,receipt:None,pending_task_id:None,opening:false}).collect(),open_attempt:None};
        for wave in 0..2{
            for slot in 1..5{
                let task=format!("t_{wave:016x}{slot:016x}");
                let chat=format!("https://gemini.google.com/app/lane{slot}");
                let path=dir.path().join(format!("{task}.json"));
                let mut report=serde_json::json!({"task_id":task,"chat_url":chat,"send_phase":"sent","status":"completed","exit_code":0,"ui_mode":"task"});
                let lane=&mut pool.lanes[slot];lane.pending_task_id=Some(task.clone());
                assert!(settle_lane_receipt(lane,"task_wrong",&chat,path.to_str().unwrap()).is_err());
                fs::write(&path,serde_json::to_vec(&report).unwrap()).unwrap();
                assert_eq!(lane.last_task_id.is_none(),wave==0);
                report["artifact_status"]=serde_json::json!("verified");report["commit_sha"]=serde_json::json!("finalized");
                fs::write(&path,serde_json::to_vec(&report).unwrap()).unwrap();
                settle_lane_receipt(lane,&task,&chat,path.to_str().unwrap()).unwrap();
                assert!(lane.pending_task_id.is_none());assert!(receipt_matches(&read_receipt(lane.receipt.as_ref().unwrap()).unwrap(),&task,&chat));
                assert!(!fixed_lane_unbound(lane));
            }
            save_fixed_lanes(&config,&pool).unwrap();
            pool=serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
            for lane in &pool.lanes[1..]{assert!(settled_receipt(&read_receipt(lane.receipt.as_ref().unwrap()).unwrap(),false));}
        }
    }
    #[test]fn durable_receipt_without_live_task_history(){
        let d=tempfile::tempdir().unwrap();let p=d.path().join("report.json");
        let r=json!({"task_id":"task_example","chat_url":"https://gemini.google.com/app/abc?hl=en","send_phase":"sent","status":"completed","exit_code":0,"action_required":null,"ui_mode":"task"});
        fs::write(&p,serde_json::to_vec(&r).unwrap()).unwrap();
        let receipt=make_receipt(p.to_str().unwrap(),"task_example","https://gemini.google.com/app/abc").unwrap();
        let actual=read_receipt(&receipt).unwrap();assert!(settled_receipt(&actual,false));
        assert!(!receipt_matches(&actual,"task_other","https://gemini.google.com/app/abc"));
        fs::write(&p,b"{}").unwrap();assert!(read_receipt(&receipt).is_err());
    }
    #[test]fn surplus_filter_protects_assigned_and_pending_tasks(){
        let mut pool=empty_fixed_pool();
        let mut t=CdpTarget{id:"11111111111111111111111111111111".into(),target_type:"page".into(),title:String::new(),url:"https://gemini.google.com/app/abc".into(),web_socket_debugger_url:None};
        let mut p=PageProbe{url:t.url.clone(),logged_in:true,input_ready:true,input_empty:true,..Default::default()};
        assert!(surplus_identity_clear(&pool,&t,&p));
        pool.lanes[0].target_id=t.id.clone();assert!(!surplus_identity_clear(&pool,&t,&p));
        pool.lanes[0].target_id="22222222222222222222222222222222".into();pool.lanes[0].pending_task_id=Some("t_abc".into());p.last_user_task_id=Some("t_abc".into());
        assert!(!surplus_identity_clear(&pool,&t,&p));p.last_user_task_id=None;p.input_empty=false;assert!(!surplus_identity_clear(&pool,&t,&p));
        p.input_empty=true;t.url="https://example.org/app".into();p.url=t.url.clone();assert!(!surplus_identity_clear(&pool,&t,&p));
    }
    #[test]fn unused_managed_landing_requires_explicit_no_task_no_batch(){
        let t=CdpTarget{id:"11111111111111111111111111111111".into(),target_type:"page".into(),title:String::new(),url:GEMINI_APP_URL.into(),web_socket_debugger_url:None};
        let mut p=PageProbe{url:t.url.clone(),logged_in:true,input_ready:true,input_empty:true,..Default::default()};
        let mut origin=ManagedTabOrigin{cdp_port:9222,target_id:t.id.clone(),task_id:None,batch_id:None};
        assert!(managed_never_dispatched(&origin,9222,&t,&p));
        origin.batch_id=Some("unresolved_batch".into());assert!(!managed_never_dispatched(&origin,9222,&t,&p));
        origin.batch_id=None;origin.task_id=Some("t_abc".into());assert!(!managed_never_dispatched(&origin,9222,&t,&p));
        origin.task_id=None;p.user_message_count=1;assert!(!managed_never_dispatched(&origin,9222,&t,&p));
        p.user_message_count=0;assert!(!managed_never_dispatched(&origin,9223,&t,&p));
    }
    #[test]fn copy_pending_report_is_never_settled(){
        let mut r=json!({"status":"completed","exit_code":0,"report_copy_pending_since":123});
        assert!(!settled_receipt(&r,false));r["report_copy_pending_since"]=Value::Null;assert!(settled_receipt(&r,false));
    }
    #[test]fn startup_surplus_policy_never_accepts_non_app_or_draft(){
        let mut p=PageProbe{url:"https://gemini.google.com/app/abc".into(),logged_in:true,input_ready:true,input_empty:true,..Default::default()};
        assert!(pool_idle(&p));p.input_empty=false;assert!(!pool_idle(&p));p.input_empty=true;p.generating=true;assert!(!pool_idle(&p));p.generating=false;p.captcha_required=true;assert!(!pool_idle(&p));
        assert!(pool_landing_url("https://example.org/app").is_none());assert!(pool_landing_url("https://gemini.google.com/usage").is_none());
    }
    #[test]fn auto_pool_has_unique_role_capacity_and_vacant_slots(){
        let mut p=empty_fixed_pool();assert!(validate_fixed_lanes(&p).is_ok());
        let mut lead=vacant_lane("lead");lead.target_id="11111111111111111111111111111111".into();
        assert!(adopt_vacant(&mut p,lead.clone()));assert!(!adopt_vacant(&mut p,lead));
        for i in 2..6{let mut slot=vacant_lane("worker");slot.target_id=format!("{i:032x}");assert!(adopt_vacant(&mut p,slot));}
        let mut extra=vacant_lane("worker");extra.target_id="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into();assert!(!adopt_vacant(&mut p,extra));assert!(validate_fixed_lanes(&p).is_ok());
        assert_eq!(p.lanes.iter().filter(|l|l.target_id.is_empty()).count(),0);
    }
    #[test]fn lane_config_and_query_free_identity(){
        let mut p=FixedLanePool{lanes:(0..5).map(|i|FixedLane{role:if i==0{"lead"}else{"worker"}.into(),target_id:format!("{i:032x}"),chat:None,last_task_id:None,receipt:None,pending_task_id:None,opening:false}).collect(),open_attempt:None};
        assert!(validate_fixed_lanes(&p).is_ok());
        p.lanes[0].chat=fixed_chat_identity("https://gemini.google.com/app/abc?hl=en");
        assert_eq!(p.lanes[0].chat.as_deref(),Some("https://gemini.google.com/app/abc"));
        p.lanes[1].chat=p.lanes[0].chat.clone();assert!(validate_fixed_lanes(&p).is_err());
        assert!(fixed_chat_identity("https://gemini.google.com/app").is_none());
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
    if fixed_chat_lanes_enabled(){return select_fixed_lane(gateway_port,cdp_port,batch_id,tab_url,selectors,task_id,ttl_sec,ui_lock_timeout,slot_wait_timeout).await;}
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
            let _ui_guard = CdpUiDispatchGuard::acquire(cdp_port, ui_lock_timeout).await
                .map_err(|e| format!("failed to acquire CDP UI dispatch lock: {e}"))?;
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
                if page.rate_limited{return Err(format!("Gemini pool human action required: {}", pool_rate_limit(&page)));}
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
                    Err(err) => return Err(format!("failed to lease newly opened Gemini tab: {err}")),
                }
            }
            Err(capacity) => {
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

fn persist_json(parent: &Path, path: &Path, value: &impl serde::Serialize) -> Result<(), String> {
    let mut temp = NamedTempFile::new_in(parent).map_err(|e| e.to_string())?;
    temp.write_all(&serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    temp.as_file().sync_all().map_err(|e| e.to_string())?;
    temp.persist(path).map_err(|e| e.error.to_string())?;
    Ok(())
}

pub(super) fn save_session(root: &Path, session: &DelegateSession) -> Result<(), String> {
    let path = session_path(root).ok_or_else(|| "unsafe session storage path".to_owned())?;
    let parent = path.parent().ok_or_else(|| "missing parent".to_owned())?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    persist_json(parent, &path, session)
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
    let path = task_session_path(root, task_id)?;
    persist_json(parent, &path, session)
}
