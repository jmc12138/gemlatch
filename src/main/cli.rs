use std::io;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use gemlatch::delegate::MAX_COMPACT_REPORT_BYTES;
use gemlatch::delegate::TaskReasoning;
use gemlatch::install_rule::{RuleAgent, RuleLanguage, RuleMode, RuleScope};
use gemlatch::task_bus::{
    DEFAULT_ACCEPTANCE_TIMEOUT_SEC, DEFAULT_MAX_ACCEPTANCE_RETRIES, TaskTemplate,
};

use super::AppResult;

#[derive(Parser)]
#[command(
    about = "Turn Gemini Web into a local Coding Agent & Antigravity Subagent — loopback-only Streamable HTTP MCP gateway & delegate CLI",
    version,
    subcommand_negates_reqs = true
)]
pub(super) struct Cli {
    #[command(subcommand)]
    pub(super) command: Option<Commands>,
    #[arg(long, value_parser = parse_root)]
    pub(super) root: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1")]
    pub(super) host: String,
    #[arg(long, default_value_t = 3006)]
    pub(super) port: u16,
    #[doc = " Defaults to allowlist.toml alongside the executable, not in the workspace."]
    #[arg(long)]
    pub(super) allowlist: Option<PathBuf>,
    #[doc = " Defaults to secret.key alongside the executable, not in the workspace."]
    #[doc = " Required to be passed explicitly by local launch scripts."]
    #[arg(long)]
    pub(super) key_file: Option<PathBuf>,
    #[doc = " Opt into unrestricted shell_exec. Off by default (safe-by-default)."]
    #[arg(long)]
    pub(super) enable_shell_exec: bool,
    #[doc = " Opt into delegation task bus tools (get_pending_task, report_task_done)."]
    #[arg(long)]
    pub(super) enable_delegate: bool,
    #[doc = " Ignore Gemini Web Allow/Deny approval cards (do not exit 4 / needs_human) when an"]
    #[doc = " external auto-allow plugin or CDP helper handles approvals."]
    #[arg(long)]
    pub(super) ignore_approval_cards: bool,
    #[doc = " Opt into unrestricted filesystem mode (cross-directory/absolute access;"]
    #[doc = " allowlist.toml and secret.key remain protected). Off by default."]
    #[arg(long)]
    pub(super) unrestricted_fs: bool,
    #[doc = " Opt into the `read_image` MCP tool for inspecting PNG/JPEG/WebP/GIF images. Off by default."]
    #[arg(long)]
    pub(super) enable_read_image: bool,
    #[doc = " Repeatable extra read-only root directory for `read_image` (`DIR` or `alias=DIR`)."]
    #[arg(long = "read-root", value_name = "DIR_OR_ALIAS_EQ_DIR")]
    pub(super) read_roots: Vec<String>,
    #[doc = " Allow broad `extra_read_roots` (filesystem/drive/UNC roots or `$HOME`). Off by default."]
    #[arg(long)]
    pub(super) allow_broad_read_root: bool,
    #[doc = " Disable pattern-based text redaction for this gateway invocation."]
    #[arg(long)]
    pub(super) no_redact: bool,
    #[arg(long)]
    pub(super) rotate_key: bool,
    #[doc = " Opt into the Web Lead MCP endpoint (`/mcp/lead/{lead_key}`). Off by default (safe-by-default)."]
    #[arg(long)]
    pub(super) enable_web_lead: bool,
    #[doc = " Defaults to lead.key alongside secret.key (or the executable), not in the workspace."]
    #[arg(long)]
    pub(super) lead_key_file: Option<PathBuf>,
    #[doc = " Rotate lead.key before starting the gateway."]
    #[arg(long)]
    pub(super) rotate_lead_key: bool,
    #[doc = " Maximum concurrent global workers allowed across batches (1..=8)."]
    #[arg(long, default_value_t = 4)]
    pub(super) max_global_workers: usize,
}

pub(super) fn parse_read_root_arg(raw: &str) -> Result<gemlatch::sandbox::ReadRootSpec, String> {
    if raw.is_empty() {
        return Err("--read-root value cannot be empty".into());
    }
    let eq_pos = raw.find('=');
    let sep_pos = raw.find(['/', '\\']);
    if let Some(eq) = eq_pos
        && sep_pos.is_none_or(|sep| eq < sep)
    {
        let alias = &raw[..eq];
        let dir = &raw[eq + 1..];
        if alias.is_empty() || dir.is_empty() {
            return Err(format!("invalid --read-root '{raw}': expected alias=DIR"));
        }
        return Ok(gemlatch::sandbox::ReadRootSpec {
            alias: Some(alias.to_owned()),
            path: PathBuf::from(dir),
        });
    }
    Ok(gemlatch::sandbox::ReadRootSpec {
        alias: None,
        path: PathBuf::from(raw),
    })
}

#[derive(Subcommand)]
pub(super) enum Commands {
    #[doc = " Native managed Gemini Lead MCP stdio client. Gateway owns Job and Campaign state."]
    JobMcp { #[arg(long, default_value_t = 3006)] port: u16 },
    #[doc = " Delegate a task to Gemini Web via local Chrome CDP and block until completion."]
    Delegate(Box<DelegateArgs>),
    #[doc = " Wait for a delegated task and print its compact report."]
    Wait {
        task_id: String,
        #[arg(long, default_value_t = 3006)]
        port: u16,
        #[arg(long, default_value_t = 600, value_parser = clap::value_parser!(u64).range(1..=86400))]
        timeout: u64,
        #[arg(long, value_enum, default_value_t = CliFormat::Json)]
        format: CliFormat,
    },
    #[command(hide = true)]
    DelegateWorker {
        #[arg(long)]
        task_id: String,
    },
    #[doc = " Execute a sequential batch queue of delegated tasks from a JSON manifest."]
    DelegateBatch(DelegateBatchArgs),
    #[doc = " Manage delegated tasks or probe Chrome CDP connectivity."]
    Task {
        #[command(subcommand)]
        action: TaskAction,
    },
    #[doc = " Inspect or hot-switch the active workspace root on a running local gateway."]
    Workspace {
        #[command(subcommand)]
        action: WorkspaceAction,
    },
    #[doc = " Diagnose the local gateway, public tunnel, Chrome CDP, and Gemini Web readiness."]
    Doctor(DoctorArgs),
    #[doc = " Install a GemLatch delegation rule for Antigravity, Claude Code, Cursor, or Codex."]
    InstallRule(InstallRuleArgs),
}

#[derive(Args)]
pub(super) struct InstallRuleArgs {
    #[arg(long, value_enum)]
    pub(super) agent: RuleAgent,
    #[doc = " Gemini Web tool mention, with or without a leading @."]
    #[arg(long, default_value = "gemlatch")]
    pub(super) mention: String,
    #[arg(long, value_enum, default_value = "zh")]
    pub(super) lang: RuleLanguage,
    #[doc = " Defaults to global for Antigravity, Claude Code, and Codex; project for Cursor."]
    #[arg(long, value_enum)]
    pub(super) scope: Option<RuleScope>,
    #[doc = " `hybrid` (default) installs a concise resident rule plus the full on-demand SKILL.md."]
    #[doc = " `always_on` keeps the legacy full rule; `skill` installs only the on-demand skill."]
    #[arg(long, value_enum, default_value_t = RuleMode::ManagedLead)]
    pub(super) mode: RuleMode,
    #[doc = " Project directory for project scope (defaults to the working directory)."]
    #[arg(long)]
    pub(super) project_dir: Option<PathBuf>,
    #[doc = " Path to the dispatch script (auto-detected alongside the executable or in the source tree)."]
    #[arg(long)]
    pub(super) dispatch_script: Option<PathBuf>,
    #[arg(long)]
    pub(super) ui_mode: Option<String>,
    #[arg(long)]
    pub(super) web_model: Option<String>,
    #[doc = " Override the destination file."]
    #[arg(long)]
    pub(super) output: Option<PathBuf>,
    #[doc = " Override the SKILL.md destination (required with --output in hybrid mode)."]
    #[arg(long)]
    pub(super) skill_output: Option<PathBuf>,
    #[doc = " Print the destination and rendered rule without writing."]
    #[arg(long)]
    pub(super) dry_run: bool,
    #[doc = " Overwrite an existing Antigravity or Cursor rule."]
    #[arg(long)]
    pub(super) force: bool,
}

#[derive(Clone, Copy, ValueEnum)]
pub(super) enum DoctorCliFormat {
    Text,
    Json,
}

#[derive(Args)]
pub(super) struct DoctorArgs {
    #[doc = " Local gemlatch gateway port."]
    #[arg(long, default_value_t = 3006)]
    pub(super) port: u16,
    #[doc = " Local Chrome DevTools Protocol (CDP) port."]
    #[arg(long, default_value_t = 9222)]
    pub(super) cdp_port: u16,
    #[doc = " Optional TOML file overriding built-in Gemini Web DOM selectors."]
    #[arg(long)]
    pub(super) selectors: Option<PathBuf>,
    #[doc = " Output format on stdout."]
    #[arg(long, value_enum, default_value_t = DoctorCliFormat::Text)]
    pub(super) format: DoctorCliFormat,
    #[doc = " Skip delegate and Chrome CDP checks (verify the Mode 1 gateway and tunnel)."]
    #[arg(long)]
    pub(super) skip_cdp: bool,
}

#[derive(Subcommand)]
pub(super) enum WorkspaceAction {
    #[doc = " Show the current gateway workspace root and filesystem mode."]
    Get {
        #[arg(long, default_value_t = 3006)]
        port: u16,
    },
    #[doc = " Hot-switch the gateway workspace root when no task or write is active."]
    Set {
        path: PathBuf,
        #[arg(long, default_value_t = 3006)]
        port: u16,
    },
}

#[derive(Clone, Copy, ValueEnum)]
pub(super) enum CliFormat {
    Json,
    Markdown,
}

#[derive(Args)]
pub(super) struct DelegateArgs {
    #[doc = " Path to a markdown/text task specification file."]
    #[arg(long, conflicts_with = "prompt")]
    pub(super) task_file: Option<PathBuf>,
    #[doc = " Inline task prompt."]
    #[arg(long, conflicts_with = "task_file")]
    pub(super) prompt: Option<String>,
    #[doc = " Repeatable task constraint."]
    #[arg(long = "constraint")]
    pub(super) constraints: Vec<String>,
    #[doc = " Repeatable server-side acceptance command (executed on report_task_done; supports preset:<name>)."]
    #[arg(long = "acceptance")]
    pub(super) acceptance_commands: Vec<String>,
    #[doc = " Repeatable plain-text acceptance note (passed to Web as acceptance_criteria)."]
    #[arg(long = "acceptance-note")]
    pub(super) acceptance_criteria: Vec<String>,
    #[doc = " Working directory for acceptance commands (relative to workspace root, or absolute in unrestricted mode)."]
    #[arg(long)]
    pub(super) acceptance_cwd: Option<String>,
    #[doc = " Per-command timeout in seconds for acceptance commands (default 180, max 600)."]
    #[arg(long, default_value_t = DEFAULT_ACCEPTANCE_TIMEOUT_SEC)]
    pub(super) acceptance_timeout_sec: u64,
    #[doc = " Maximum report_task_done attempts before acceptance gate marks task failed (default 3, range 1..=10)."]
    #[arg(long, default_value_t = DEFAULT_MAX_ACCEPTANCE_RETRIES)]
    pub(super) max_acceptance_retries: u32,
    #[doc = " Task template injecting standardized instructions into get_pending_task."]
    #[arg(long, value_enum)]
    pub(super) template: Option<TaskTemplate>,
    #[doc = " Repeatable workspace-relative context file hint."]
    #[arg(long = "context-file")]
    pub(super) context_files: Vec<String>,
    #[doc = " Repeatable file to attach natively to Gemini Web via CDP."]
    #[arg(long = "attach", value_name = "FILE")]
    pub(super) attachments: Vec<String>,
    #[doc = " Allow attaching files outside workspace/read-roots or sensitive filenames (protected control files remain blocked)."]
    #[arg(long)]
    pub(super) attach_any: bool,
    #[doc = " Create a clean, repository-external worktree from HEAD (or --base-ref)."]
    #[doc = " Local uncommitted changes are absent from this checkout."]
    #[arg(long)]
    pub(super) isolate: bool,
    #[doc = " Commit or reference from which to create the isolated worktree."]
    #[arg(long, requires = "isolate")]
    pub(super) base_ref: Option<String>,
    #[doc = " Export the isolated changes as a patch instead of committing them."]
    #[arg(long, requires = "isolate")]
    pub(super) export_patch_only: bool,
    #[doc = " Let isolated verification commands share the original Cargo target directory."]
    #[arg(long, requires = "isolate")]
    pub(super) share_cargo_target: bool,
    #[doc = " Run the complete delegation in a background worker and return its ID."]
    #[arg(long)]
    pub(super) detach: bool,
    #[doc = " Allow concurrent single-task delegation alongside other concurrent tasks (requires --isolate for write tasks; incompatible with --force, --continue, and --tab-url)."]
    #[arg(long, conflicts_with_all = ["force", "continue_chat", "tab_url"])]
    pub(super) concurrent: bool,
    #[doc = " Repeatable allowed workspace-relative safe_patch glob for this task."]
    #[arg(long = "allow-write")]
    pub(super) allowed_write_globs: Vec<String>,
    #[doc = " Repeatable forbidden workspace-relative safe_patch glob for this task."]
    #[arg(long = "forbid-write")]
    pub(super) forbidden_paths: Vec<String>,
    #[doc = " Optional review feedback for --continue rework rounds."]
    #[arg(long)]
    pub(super) review_feedback: Option<String>,
    #[doc = " Local gemlatch gateway port."]
    #[arg(long, default_value_t = 3006)]
    pub(super) port: u16,
    #[doc = " Local Chrome DevTools Protocol (CDP) port."]
    #[arg(long, default_value_t = 9222)]
    pub(super) cdp_port: u16,
    #[doc = " Custom MCP App name to @-mention in a new Gemini Web chat (or GEMLATCH_MENTION env)."]
    #[arg(long)]
    pub(super) mention: Option<String>,
    #[doc = " Required Gemini Web UI mode (e.g. \"task\" or \"chat\"; or GEMLATCH_UI_MODE env). Fails closed if unmet."]
    #[arg(long)]
    pub(super) ui_mode: Option<String>,
    #[doc = " Required Gemini Web model name(s), comma-separated or repeatable (e.g. \"Hydrogen,Pro\"; or GEMLATCH_WEB_MODEL env). Fails closed if none match."]
    #[arg(long = "web-model")]
    pub(super) web_models: Vec<String>,
    #[doc = " Reasoning level for Gemini Web Task mode (auto, everyday=Helium with Hydrogen fallback, deep=Neon)."]
    #[arg(long = "task-reasoning", value_enum, conflicts_with = "web_models")]
    pub(super) task_reasoning: Option<TaskReasoning>,
    #[doc = " Start a fresh Gemini Web chat (default)."]
    #[arg(long, conflicts_with = "continue_chat")]
    pub(super) new_chat: bool,
    #[doc = " Reuse the previous Gemini Web chat tab and skip @-mention."]
    #[arg(long = "continue", conflicts_with = "new_chat")]
    pub(super) continue_chat: bool,
    #[doc = " Attach to an already-open Gemini Web tab matching this gemini.google.com URL (implies --continue and skips @-mention)."]
    #[arg(long = "tab-url", conflicts_with = "new_chat")]
    pub(super) tab_url: Option<String>,
    #[doc = " Cancel any currently active task before submitting this one."]
    #[arg(long)]
    pub(super) force: bool,
    #[doc = " Overall delegation timeout in seconds."]
    #[arg(long, default_value_t = 600)]
    pub(super) timeout_sec: u64,
    #[doc = " Retained for compatibility. An Allow/Deny card triggers an immediate exit unless --ignore-approval-cards is set."]
    #[arg(long, default_value_t = 180)]
    pub(super) approval_timeout_sec: u64,
    #[doc = " Ignore Gemini Web Allow/Deny approval cards (also enabled via GEMLATCH_IGNORE_APPROVAL_CARDS=1 or gateway --ignore-approval-cards)."]
    #[arg(long)]
    pub(super) ignore_approval_cards: bool,
    #[doc = " Disable the one-time report_task_done reminder for write tasks."]
    #[arg(long)]
    pub(super) no_nudge: bool,
    #[doc = " Opt into parsing a matching-task_id GEMLATCH_DONE text sentinel as fallback (blocked when acceptance_commands are configured)."]
    #[arg(long)]
    pub(super) allow_text_sentinel: bool,
    #[doc = " Output format on stdout."]
    #[arg(long, value_enum, default_value_t = CliFormat::Json)]
    pub(super) format: CliFormat,
    #[doc = " Optional TOML file overriding built-in Gemini Web DOM selectors."]
    #[arg(long)]
    pub(super) selectors: Option<PathBuf>,
    #[doc = " Optional target workspace directory; auto-switches gateway before delegating if different."]
    #[arg(long)]
    pub(super) workspace: Option<PathBuf>,
    #[doc = " Optional path overriding full report JSON output (defaults to .mcp-trash/reports/<task_id>.json)."]
    #[arg(long)]
    pub(super) report_path: Option<PathBuf>,
    #[doc = " UTF-8 bytes including the newline. Minimum 40, or 112 with --detach."]
    #[arg(long, default_value_t = MAX_COMPACT_REPORT_BYTES)]
    pub(super) max_stdout_bytes: usize,
    #[doc = " Run a second independent read-only Gemini Web session to cross-review changes."]
    #[arg(long)]
    pub(super) cross_review: bool,
    #[doc = " Candidate model(s) for cross-review session (defaults to --web-model)."]
    #[arg(long = "review-model")]
    pub(super) review_models: Vec<String>,
    #[doc = " Timeout in seconds for cross-review session (default 300)."]
    #[arg(long, default_value_t = 300)]
    pub(super) review_timeout_sec: u64,
    #[doc = " Exit with code 14 if cross-review finds BLOCKER or CHANGES_REQUESTED."]
    #[arg(long)]
    pub(super) fail_on_review_blocker: bool,
}

#[derive(Args)]
pub(super) struct DelegateBatchArgs {
    #[doc = " Path to JSON batch manifest file."]
    #[arg(long, required_unless_present = "resume", conflicts_with = "resume")]
    pub(super) batch_file: Option<PathBuf>,
    #[doc = " Resume an existing batch from its persisted gateway checkpoint."]
    #[arg(long, conflicts_with = "batch_file")]
    pub(super) resume: Option<String>,
    #[doc = " Maximum number of concurrent workers (1..=8, default 1)."]
    #[arg(long)]
    pub(super) max_parallel: Option<usize>,
    #[doc = " Commit or reference from which to pin the shared base_head for isolated tasks."]
    #[arg(long)]
    pub(super) base_ref: Option<String>,
    #[doc = " Export isolated task changes as patches instead of committing them."]
    #[arg(long)]
    pub(super) export_patch_only: bool,
    #[doc = " Let isolated verification commands share the original Cargo target directory."]
    #[arg(long)]
    pub(super) share_cargo_target: bool,
    #[doc = " Local gemlatch gateway port."]
    #[arg(long, default_value_t = 3006)]
    pub(super) port: u16,
    #[doc = " Local Chrome DevTools Protocol (CDP) port."]
    #[arg(long, default_value_t = 9222)]
    pub(super) cdp_port: u16,
    #[doc = " Custom MCP App name to @-mention in a new Gemini Web chat (or GEMLATCH_MENTION env)."]
    #[arg(long)]
    pub(super) mention: Option<String>,
    #[doc = " Default Gemini Web UI mode (or GEMLATCH_UI_MODE env)."]
    #[arg(long)]
    pub(super) ui_mode: Option<String>,
    #[doc = " Default candidate Gemini Web model(s), comma-separated or repeatable (or GEMLATCH_WEB_MODEL env)."]
    #[arg(long = "web-model")]
    pub(super) web_models: Vec<String>,
    #[doc = " Default reasoning level for Gemini Web Task mode (auto, everyday=Helium with Hydrogen fallback, deep=Neon)."]
    #[arg(long = "task-reasoning", value_enum, conflicts_with = "web_models")]
    pub(super) task_reasoning: Option<TaskReasoning>,
    #[doc = " Stop queue on general task failure (blocking errors always abort)."]
    #[arg(long)]
    pub(super) stop_on_error: bool,
    #[doc = " Ignore Gemini Web Allow/Deny approval cards across batch tasks (also enabled via GEMLATCH_IGNORE_APPROVAL_CARDS=1 or gateway --ignore-approval-cards)."]
    #[arg(long)]
    pub(super) ignore_approval_cards: bool,
    #[doc = " UTF-8 bytes including the newline. Minimum 40."]
    #[arg(long, default_value_t = MAX_COMPACT_REPORT_BYTES)]
    pub(super) max_stdout_bytes: usize,
    #[doc = " Optional path overriding full batch report JSON output."]
    #[arg(long)]
    pub(super) report_path: Option<PathBuf>,
    #[doc = " Output format on stdout."]
    #[arg(long, value_enum, default_value_t = CliFormat::Json)]
    pub(super) format: CliFormat,
    #[doc = " Optional TOML file overriding built-in Gemini Web DOM selectors."]
    #[arg(long)]
    pub(super) selectors: Option<PathBuf>,
}

#[derive(Subcommand)]
pub(super) enum TaskAction {
    #[doc = " Probe Chrome CDP connection, Gemini tab, login status and DOM selectors."]
    ProbeCdp {
        #[arg(long, default_value_t = 9222)]
        cdp_port: u16,
        #[arg(long)]
        selectors: Option<PathBuf>,
    },
    #[doc = " Inspect status and MCP heartbeat for a task (or the latest task)."]
    Status {
        #[arg(long, default_value_t = 3006)]
        port: u16,
        task_id: Option<String>,
    },
    #[doc = " Cancel an active task."]
    Cancel {
        #[arg(long, default_value_t = 3006)]
        port: u16,
        task_id: String,
        #[arg(long)]
        abort_inflight: bool,
    },
    #[doc = " Inspect status of a batch checkpoint (or list all batch checkpoints)."]
    BatchStatus {
        #[arg(long, default_value_t = 3006)]
        port: u16,
        batch_id: Option<String>,
        #[doc = " Show counts by status without prompts or individual task reports."]
        #[arg(long)]
        summary: bool,
    },
    #[doc = " Cancel active tasks belonging to a batch and mark its checkpoint cancelled."]
    BatchCancel {
        #[arg(long, default_value_t = 3006)]
        port: u16,
        batch_id: String,
        #[arg(long)]
        abort_inflight: bool,
    },
    #[doc = " Submit a task directly to the local task bus without driving Chrome."]
    Submit {
        #[arg(long, default_value_t = 3006)]
        port: u16,
        #[arg(long, conflicts_with = "prompt")]
        task_file: Option<PathBuf>,
        #[arg(long, conflicts_with = "task_file")]
        prompt: Option<String>,
        #[arg(long = "constraint")]
        constraints: Vec<String>,
        #[arg(long = "acceptance")]
        acceptance_commands: Vec<String>,
        #[arg(long = "acceptance-note")]
        acceptance_criteria: Vec<String>,
        #[arg(long)]
        acceptance_cwd: Option<String>,
        #[arg(long, default_value_t = DEFAULT_ACCEPTANCE_TIMEOUT_SEC)]
        acceptance_timeout_sec: u64,
        #[arg(long, default_value_t = DEFAULT_MAX_ACCEPTANCE_RETRIES)]
        max_acceptance_retries: u32,
        #[arg(long, value_enum)]
        template: Option<TaskTemplate>,
        #[arg(long = "context-file")]
        context_files: Vec<String>,
        #[arg(long)]
        review_feedback: Option<String>,
        #[arg(long)]
        force: bool,
    },
}

fn parse_root(value: &str) -> Result<PathBuf, std::convert::Infallible> {
    Ok(PathBuf::from(value))
}

pub(super) fn resolve_prompt(
    task_file: Option<PathBuf>,
    prompt: Option<String>,
) -> AppResult<String> {
    if let Some(path) = task_file {
        return Ok(String::from_utf8(gemlatch::budgets::read_file(
            &path,
            gemlatch::budgets::TASK_INPUT_BYTES,
        )?)?);
    }
    if let Some(text) = prompt {
        gemlatch::budgets::check_bytes(text.len(), gemlatch::budgets::TASK_INPUT_BYTES, "prompt")?;
        return Ok(text);
    }
    Err(io::Error::other("either --task-file or --prompt must be provided").into())
}
