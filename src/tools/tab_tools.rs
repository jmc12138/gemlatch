//! Host-only Gemini tab management. CDP port is the same fixed local bridge
//! used by the default delegate runner; no arbitrary URLs or browser actions.
use std::time::Duration;

use rmcp::model::CallToolRequestParams;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::ToolOutput;
use crate::cdp::{CdpClient, CdpTarget, close_tab, list_targets, open_tab};
use crate::delegate::{GEMINI_APP_URL, gemini_tab_urls_match, is_specific_gemini_chat_url};
use crate::delegate::cdp_lease::{
    CdpTargetLease, CdpUiDispatchGuard, ManagedTabOrigin, managed_tab_origin,
    remember_managed_tab, tab_lease_record_present,
};
use crate::gemini_dom::{DomSelectors, PageProbe, probe_page};
use crate::local_http::get_json;
use crate::runtime_state::BatchCheckpoint;

const CDP_PORT: u16 = 9222;
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const CLEANUP_TASK: &str = "t_c1ea0000";

#[derive(Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct TabListArgs {
    /// Inspect live readiness (generation, draft, security/permission prompts) for Gemini tabs; default false.
    inspect_pages: Option<bool>,
}

#[derive(Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct TabOpenArgs {
    /// Optional exact completed GemLatch conversation to navigate back to the landing page. Never closes the tab or deletes its chat history.
    recycle: Option<RecycleArgs>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RecycleArgs {
    /// Exact CDP target currently showing the completed conversation.
    target_id: String,
    /// Exact terminal task verified against report and live page.
    task_id: String,
    /// Exact terminal batch that owns this finished task.
    batch_id: String,
    /// Preview by default. Set false only after checking the preview.
    #[serde(default = "default_dry_run")]
    dry_run: bool,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct TabCloseArgs {
    /// Exact target_id returned by tab_list.
    target_id: String,
    /// Preview only by default. Set false after reviewing the target.
    #[serde(default = "default_dry_run")]
    dry_run: bool,
}

fn default_dry_run() -> bool { true }

fn failure(message: impl AsRef<str>) -> ToolOutput {
    ToolOutput::json(json!({"error": message.as_ref()}).to_string())
}

pub(super) async fn call(
    port: Option<u16>,
    request: CallToolRequestParams,
    cancel: CancellationToken,
) -> ToolOutput {
    let Some(port) = port else { return failure("local gateway unavailable"); };
    if cancel.is_cancelled() { return failure("cancelled"); }
    let result = match request.name.as_ref() {
        "tab_list" => match super::arguments::<TabListArgs>(request.arguments) {
            Ok(args) => list(port, args.inspect_pages.unwrap_or(false), &cancel).await,
            Err(_) => Err("invalid tab_list arguments".into()),
        },
        "tab_open" => match super::arguments::<TabOpenArgs>(request.arguments) {
            Ok(args) => match args.recycle {
                Some(recycle_args) => recycle(port, recycle_args, &cancel).await,
                None => open(port, &cancel).await,
            },
            Err(_) => Err("invalid tab_open arguments".into()),
        },
        "tab_close" => match super::arguments::<TabCloseArgs>(request.arguments) {
            Ok(args) => close(port, args, &cancel).await,
            Err(_) => Err("invalid tab_close arguments".into()),
        },
        _ => Err("unknown tab tool".into()),
    };
    match result {
        Ok(value) => ToolOutput::json(value.to_string()),
        Err(e) => failure(e),
    }
}

fn fresh_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://gemini.google.com/") else { return false; };
    let path = rest.split(['?', '#']).next().unwrap_or("").trim_end_matches('/');
    let parts: Vec<_> = path.split('/').collect();
    matches!(parts.as_slice(), ["app"])
        || matches!(parts.as_slice(), ["u", index, "app"] if !index.is_empty() && index.bytes().all(|b| b.is_ascii_digit()))
}

fn conversation_url(url: &str) -> bool {
    url.starts_with("https://gemini.google.com/") && is_specific_gemini_chat_url(url)
}

fn is_gemini_tab(tab: &CdpTarget) -> bool {
    tab.target_type == "page" && (fresh_url(&tab.url) || conversation_url(&tab.url))
}

fn max_tabs() -> usize {
    std::env::var("GEMLATCH_MAX_GEMINI_CHAT_TABS").ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|n| (1..=8).contains(n))
        .unwrap_or(4)
}

fn page_is_idle(probe: &PageProbe) -> bool {
    probe.logged_in && !probe.login_redirect && !probe.captcha_required
        && !probe.rate_limited && !probe.approval_card_visible && !probe.generating
        && probe.connecting_to_app.as_deref().is_none_or(str::is_empty)
        && probe.input_ready && probe.input_empty && !probe.send_enabled
}

fn unused_page(probe: &PageProbe) -> bool {
    page_is_idle(probe) && fresh_url(&probe.url)
        && probe.user_message_count == 0 && probe.reply_count == 0
        && probe.last_user_task_id.is_none()
}

fn completed_page(probe: &PageProbe, url: &str, task_id: &str) -> bool {
    page_is_idle(probe) && conversation_url(url)
        && conversation_url(&probe.url) && gemini_tab_urls_match(&probe.url, url)
        && probe.last_user_task_id.as_deref() == Some(task_id)
}

async fn live_tabs() -> Result<Vec<CdpTarget>, String> {
    list_targets(CDP_PORT, HTTP_TIMEOUT).await.map_err(|_| "cannot obtain live CDP targets".into())
}

async fn probe(tab: &CdpTarget) -> Result<PageProbe, String> {
    let ws = tab.web_socket_debugger_url.as_deref().ok_or("tab lacks CDP socket")?;
    let cdp = CdpClient::connect(ws, HTTP_TIMEOUT).await.map_err(|_| "cannot connect to Gemini tab")?;
    let mut selectors = DomSelectors::default();
    selectors.ignore_approval_cards = false;
    probe_page(&cdp, &selectors).await.map_err(|_| "cannot verify idle Gemini page".into())
}

async fn list(port: u16, inspect_pages: bool, cancel: &CancellationToken) -> Result<Value, String> {
    let tabs = live_tabs().await?;
    let mut items = Vec::new();
    for tab in tabs.iter().filter(|t| is_gemini_tab(t)) {
        if cancel.is_cancelled() { return Err("cancelled".into()); }
        let origin = managed_tab_origin(CDP_PORT, &tab.id);
        let lease = tab_lease_record_present(CDP_PORT, &tab.id);
        let (managed, task_id, batch_id, origin_status) = match origin {
            Ok(Some(o)) => (true, o.task_id, o.batch_id, "managed"),
            Ok(None) => (false, None, None, "unverified"),
            Err(_) => (false, None, None, "record_invalid"),
        };
        let task_status = if let Some(owner) = task_id.as_deref() {
            get_json::<Value>(port, &format!("/local/tasks/{owner}"), HTTP_TIMEOUT).await.ok()
                .and_then(|v| v["task"]["status"].as_str().map(str::to_owned))
        } else { None };
        let page_state = if inspect_pages {
            match probe(tab).await {
                Ok(p) => json!({"generating":p.generating,"draft":!p.input_empty,"logged_in":p.logged_in,
                    "approval_visible":p.approval_card_visible,"captcha_required":p.captcha_required,"rate_limited":p.rate_limited,"idle_verified":page_is_idle(&p),"last_user_task_id":p.last_user_task_id,"user_message_count":p.user_message_count}),
                Err(_) => json!({"state":"unavailable"}),
            }
        } else { Value::Null };
        items.push(json!({
            "target_id": tab.id,
            "task_status": task_status,
            "page_state": page_state,
            "kind": if fresh_url(&tab.url) { "landing" } else { "conversation" },
            "managed": managed,
            "origin_status": origin_status,
            "task_id": task_id,
            "batch_id": batch_id,
            "lease_record_present": lease,
            "close_allowed": if managed && !lease { "requires tab_close dry-run verification" } else { "no" },
        }));
    }
    Ok(json!({"tabs": items, "gemini_tab_count": items.len(), "max_tabs": max_tabs(),
        "other_tabs_hidden": true, "dedicated_browser_pool": std::env::var("GEMLATCH_DEDICATED_BROWSER_POOL").is_ok_and(|v| v=="1"), "note": "Only GemLatch-created pages may be closed; tab_close rechecks live state."}))
}

async fn idle_gateway(port: u16) -> Result<(), String> {
    let tasks: Value = get_json(port, "/local/tasks", HTTP_TIMEOUT).await
        .map_err(|_| "cannot confirm gateway task state")?;
    if !tasks["active_task_ids"].as_array().is_some_and(Vec::is_empty) {
        return Err("active or unverifiable task state; tab mutation deferred".into());
    }
    let batches: Vec<Value> = get_json(port, "/local/batches?summary=true", HTTP_TIMEOUT).await
        .map_err(|_| "cannot confirm batch state")?;
    if batches.iter().any(|b| !matches!(b["status"].as_str(),
        Some("completed" | "failed" | "cancelled" | "timed_out" | "completed_unreported" | "partial" | "aborted" | "paused"))) {
        return Err("queued, active, or unverifiable batch; tab mutation deferred".into());
    }
    Ok(())
}

/// Require independently persisted terminal task and report, not merely a
/// page that looks idle. For batched tasks require checkpoint association too.
async fn completed_url(port: u16, origin: &ManagedTabOrigin) -> Result<String, String> {
    let task_id = origin.task_id.as_deref().ok_or("tab has no owner task")?;
    let task: Value = get_json(port, &format!("/local/tasks/{task_id}"), HTTP_TIMEOUT).await
        .map_err(|_| "owner task is unavailable; tab preserved")?;
    let report = &task["delegate_report"];
    if task["task"]["task_id"].as_str() != Some(task_id)
        || task["task"]["status"].as_str() != Some("completed")
        || report["task_id"].as_str() != Some(task_id)
        || report["status"].as_str() != Some("completed")
        || report["target_id"].as_str() != Some(origin.target_id.as_str())
        || report["exit_code"].as_i64() != Some(0) {
        return Err("owner task or durable report does not prove successful completion".into());
    }
    if let Some(batch_id) = origin.batch_id.as_deref() {
        let batch: BatchCheckpoint = get_json(port, &format!("/local/batches/{batch_id}?progress=true"), HTTP_TIMEOUT).await
            .map_err(|_| "cannot confirm owner batch checkpoint")?;
        if batch.batch_id != batch_id || !matches!(batch.status.as_str(), "completed" | "partial" | "failed" | "cancelled" | "aborted") || !batch.items.iter().any(|item|
            item.task_id.as_deref() == Some(task_id)
                && item.target_id.as_deref() == Some(origin.target_id.as_str())
                && item.status == "completed" && item.exit_code == Some(0)) {
            return Err("owner checkpoint does not prove successful completion".into());
        }
    }
    report["chat_url"].as_str().filter(|u| conversation_url(u)).map(str::to_owned)
        .ok_or_else(|| "owner report does not identify a conversation".into())
}

async fn verify_close(port: u16, tab: &CdpTarget, origin: &ManagedTabOrigin) -> Result<(), String> {
    if !is_gemini_tab(tab) || origin.target_id != tab.id {
        return Err("tab is no longer the managed Gemini target".into());
    }
    let expected_url = if origin.task_id.is_some() { Some(completed_url(port, origin).await?) } else { None };
    let page = probe(tab).await?;
    let safe = match (expected_url, origin.task_id.as_deref()) {
        (Some(url), Some(task)) => gemini_tab_urls_match(&tab.url, &url) && completed_page(&page, &url, task),
        (None, None) => fresh_url(&tab.url) && unused_page(&page),
        _ => false,
    };
    if !safe { return Err("tab changed, has a draft, generation, human/security prompt, or lacks idle proof".into()); }
    Ok(())
}

async fn close(port: u16, args: TabCloseArgs, cancel: &CancellationToken) -> Result<Value, String> {
    if args.target_id.is_empty() || args.target_id.len() > 256 { return Err("invalid target id".into()); }
    let _ui = CdpUiDispatchGuard::acquire(CDP_PORT, HTTP_TIMEOUT).await
        .map_err(|_| "dispatch is busy; tab preserved")?;
    idle_gateway(port).await?;
    let origin = managed_tab_origin(CDP_PORT, &args.target_id).map_err(|_| "invalid ownership record")?
        .ok_or("unverified ownership; user and legacy tabs are protected")?;
    let _lease = CdpTargetLease::try_acquire(CDP_PORT, &args.target_id, CLEANUP_TASK, None, 300)
        .map_err(|_| "cannot acquire tab lease")?.ok_or("tab is leased; preserved")?;
    if managed_tab_origin(CDP_PORT, &args.target_id).ok().flatten().as_ref() != Some(&origin) {
        return Err("ownership changed while acquiring lease".into());
    }
    let tabs = live_tabs().await?;
    let tab = tabs.iter().find(|t| t.id == args.target_id).ok_or("tab no longer exists")?;
    verify_close(port, tab, &origin).await?;
    if args.dry_run {
        return Ok(json!({"target_id": args.target_id, "dry_run": true, "would_close": true}));
    }
    // Refresh again while holding both guards; never close based on the preview.
    idle_gateway(port).await?;
    let tabs = live_tabs().await?;
    let current = tabs.iter().find(|t| t.id == args.target_id).ok_or("tab no longer exists")?;
    verify_close(port, current, &origin).await?;
    if cancel.is_cancelled() { return Err("cancelled before tab close".into()); }
    close_tab(CDP_PORT, &args.target_id, HTTP_TIMEOUT).await
        .map_err(|_| "close result uncertain; run tab_list before retrying")?;
    if live_tabs().await?.iter().any(|tab| tab.id == args.target_id) {
        return Err("close could not be verified; inspect tab_list before retrying".into());
    }
    Ok(json!({"target_id": args.target_id, "dry_run": false, "closed": true}))
}

/// Recycle an exact completed task's conversation into an idle landing without
/// closing any user tab or modifying chat history. A task's verified report and
/// batch association, exact visible URL and last task marker are required even
/// for adopted (unowned) pages. This never promotes an adopted page to managed.
fn validate_recycle(args: &RecycleArgs) -> Result<(), String> {
    if args.target_id.is_empty() || args.target_id.len() > 256 {
        return Err("invalid target id".into());
    }
    crate::runtime_state::validate_task_id(&args.task_id)
        .map_err(|_| "invalid task id".to_owned())?;
    crate::runtime_state::validate_batch_id(&args.batch_id)
        .map_err(|_| "invalid batch id".to_owned())?;
    Ok(())
}

async fn recycle(port: u16, args: RecycleArgs, cancel: &CancellationToken) -> Result<Value, String> {
    validate_recycle(&args)?;
    let _ui = CdpUiDispatchGuard::acquire(CDP_PORT, HTTP_TIMEOUT).await
        .map_err(|_| "dispatch is busy; tab preserved")?;
    idle_gateway(port).await?;
    let _lease = CdpTargetLease::try_acquire(CDP_PORT, &args.target_id, CLEANUP_TASK, None, 300)
        .map_err(|_| "cannot acquire tab lease")?.ok_or("tab is leased; preserved")?;
    let proof = ManagedTabOrigin { cdp_port: CDP_PORT, target_id: args.target_id.clone(),
        task_id: Some(args.task_id.clone()), batch_id: Some(args.batch_id.clone()) };
    if let Some(owned) = managed_tab_origin(CDP_PORT, &args.target_id).map_err(|_| "invalid ownership record")? {
        if owned != proof { return Err("tab owner differs from completed task proof".into()); }
    }
    let tabs = live_tabs().await?;
    let tab = tabs.iter().find(|t| t.id == args.target_id).ok_or("tab no longer exists")?;
    // The exact persisted report plus live last-user task marker is stronger
    // than an idle-page heuristic. It must be the completed work conversation.
    verify_close(port, tab, &proof).await?;
    if args.dry_run {
        return Ok(json!({"target_id": args.target_id, "dry_run": true, "would_recycle": true,
            "note": "Navigate only to Gemini landing; the completed chat remains in history."}));
    }
    idle_gateway(port).await?;
    let tabs = live_tabs().await?;
    let current = tabs.iter().find(|t| t.id == args.target_id).ok_or("tab no longer exists")?;
    verify_close(port, current, &proof).await?;
    if cancel.is_cancelled() { return Err("cancelled before recycle".into()); }
    let ws = current.web_socket_debugger_url.as_deref().ok_or("tab lacks CDP socket")?;
    let cdp = CdpClient::connect(ws, HTTP_TIMEOUT).await.map_err(|_| "cannot connect to Gemini tab")?;
    let navigation = cdp.navigate(GEMINI_APP_URL).await.map_err(|_| "recycle result uncertain; run tab_list before retrying")?;
    if navigation.get("errorText").and_then(Value::as_str).is_some_and(|s| !s.is_empty()) {
        return Err("navigation failed; inspect tab_list".into());
    }
    // Keep the original owner metadata if any. A reused, unowned landing
    // continues to be protected against tab_close.
    for _ in 0..5 {
        if live_tabs().await?.iter().any(|t| t.id == args.target_id && fresh_url(&t.url)) {
            return Ok(json!({"target_id":args.target_id,"recycled":true,"dry_run":false,
                "note":"Landing page navigation verified; the old chat was not deleted or closed."}));
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    Err("recycle navigation not yet verified; inspect tab_list before retrying".into())
}
async fn open(port: u16, cancel: &CancellationToken) -> Result<Value, String> {
    let _ui = CdpUiDispatchGuard::acquire(CDP_PORT, HTTP_TIMEOUT).await
        .map_err(|_| "dispatch is busy; no tab opened")?;
    idle_gateway(port).await?;
    let tabs = live_tabs().await?;
    // Never create extra landing tabs merely because an existing one is
    // user-owned, still loading or protected. Leave it untouched.
    if let Some(tab) = tabs.iter().find(|t| t.target_type == "page" && fresh_url(&t.url)) {
        return Ok(json!({"target_id": tab.id, "opened": false,
            "note": "Gemini landing tab already exists; unchanged. Delegate will verify suitability."}));
    }
    let count = tabs.iter().filter(|t| is_gemini_tab(t)).count();
    if count >= max_tabs() { return Err("Gemini tab limit reached; no tab opened".into()); }
    if cancel.is_cancelled() { return Err("cancelled before tab open".into()); }
    let tab = open_tab(CDP_PORT, GEMINI_APP_URL, HTTP_TIMEOUT).await
        .map_err(|_| "tab open result uncertain; run tab_list before retrying")?;
    // If recording fails, preserve the new page as unverified rather than
    // claim that it is safe to close.
    let managed = match CdpTargetLease::try_acquire(CDP_PORT, &tab.id, CLEANUP_TASK, None, 300) {
        Ok(Some(_lease)) => remember_managed_tab(CDP_PORT, &tab.id, None, None, true).is_ok(),
        _ => false,
    };
    Ok(json!({"target_id": tab.id, "opened": true, "managed": managed,
        "note": "Only the Gemini landing page was opened; no prompt, login, mode/model change or approval action."}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idle(url: &str) -> PageProbe {
        PageProbe { url: url.into(), logged_in: true, input_ready: true, input_empty: true,
            ..PageProbe::default() }
    }

    #[test]
    fn default_close_is_dry_run() {
        let args: TabCloseArgs = serde_json::from_value(json!({"target_id":"tab"})).unwrap();
        assert!(args.dry_run);
        assert!(serde_json::from_value::<TabOpenArgs>(json!({"url":"https://example.com"})).is_err());
        let open: TabOpenArgs = serde_json::from_value(json!({})).unwrap();
        assert!(open.recycle.is_none());
        let open: TabOpenArgs = serde_json::from_value(json!({"recycle":{"target_id":"tab","task_id":"t_abcd","batch_id":"batch-a"}})).unwrap();
        let recycle = open.recycle.unwrap();
        assert!(recycle.dry_run);
        assert!(validate_recycle(&recycle).is_ok());
    }

    #[test]
    fn protects_user_drafts_and_human_prompts() {
        assert!(crate::runtime_state::validate_task_id(CLEANUP_TASK).is_ok());
        let mut page = idle(GEMINI_APP_URL);
        assert!(unused_page(&page));
        page.input_empty = false;
        assert!(!unused_page(&page));
        page.input_empty = true;
        page.approval_card_visible = true;
        assert!(!unused_page(&page));
        page.approval_card_visible = false;
        page.captcha_required = true;
        assert!(!unused_page(&page));
        page.captcha_required = false;
        page.generating = true;
        assert!(!unused_page(&page));
        page.generating = false;
        page.user_message_count = 1;
        assert!(!unused_page(&page));
    }

    #[test]
    fn finished_tab_requires_exact_owner_and_conversation() {
        let url = "https://gemini.google.com/app/0123456789abcdef";
        let mut page = idle(url);
        page.last_user_task_id = Some("t_owner".into());
        assert!(completed_page(&page, url, "t_owner"));
        assert!(!completed_page(&page, url, "t_other"));
        assert!(!completed_page(&page, "https://gemini.google.com/app/abcdef012345", "t_owner"));
        assert!(!fresh_url("https://gemini.google.com.evil/app"));
        assert!(!fresh_url("http://gemini.google.com/app"));
        assert!(!fresh_url("https://gemini.google.com/app/123"));
        page.connecting_to_app = Some("connecting".into());
        assert!(!completed_page(&page, url, "t_owner"));
    }
}
