use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::clock::{TimeDelta, Utc};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::git_diff::git;
use crate::process::{CaptureMode, ProcessResult, run_with_capture, run_with_stdout_file};
use crate::read_output::sha256_hex;
use crate::redact::Redactor;
use crate::runtime_state::{
    Isolation, IsolationResult, Lease, ManagedTaskRequest, RuntimeState, make_directory,
    write_atomic,
};
use crate::sandbox::strip_verbatim_prefix;

const MAX_DIAGNOSTIC_BYTES: usize = 8 * 1024 * 1024;
const PATCH_TIMEOUT_MS: u64 = 300_000;

pub async fn prepare(root: &Path, id: &str, request: &ManagedTaskRequest) -> io::Result<Lease> {
    crate::runtime_state::validate_task_id(id)?;
    let original_root = fs::canonicalize(root)?;
    let mut lease = Lease {
        task_id: id.to_owned(),
        original_root: original_root.clone(),
        active_root: original_root.clone(),
        worker_pid: request.worker_pid,
        expires_at: Utc::now()
            + TimeDelta::seconds(request.timeout_sec.clamp(1, 86_400) as i64 + 15),
        isolation: None,
    };
    if !request.isolate {
        return Ok(lease);
    }
    let repo = checked(
        git(&original_root).args(["rev-parse", "--show-toplevel"]),
        "resolve Git repository",
        8 * 1024,
    )
    .await?;
    let repo_root = fs::canonicalize(repo.trim_end())?;
    let scope = original_root
        .strip_prefix(&repo_root)
        .map_err(io::Error::other)?;
    let reference = request.base_ref.as_deref().unwrap_or("HEAD");
    if reference.is_empty()
        || reference.starts_with('-')
        || reference.len() > 1024
        || reference.chars().any(char::is_control)
    {
        return Err(io::Error::other("invalid isolation base ref"));
    }
    let base = checked(
        git(&repo_root).args([
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{reference}^{{commit}}"),
        ]),
        "resolve isolation base",
        4096,
    )
    .await?
    .trim()
    .to_owned();
    if !matches!(base.len(), 40 | 64) || !base.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(io::Error::other("Git returned an invalid commit ID"));
    }
    let cache = cache_dir()?;
    let cache = crate::sandbox::SandboxPath::new(&repo_root)
        .map_err(io::Error::other)?
        .with_unrestricted(true)
        .resolve_for_write(cache)
        .map_err(io::Error::other)?;
    if cache.starts_with(&repo_root) {
        return Err(io::Error::other(
            "worktree cache must be outside the original repository",
        ));
    }
    let cache = make_directory(&cache)?;
    let repo_hash = sha256_hex(repo_root.as_os_str().as_encoded_bytes());
    let parent = make_directory(&cache.join(&repo_hash[..16]))?;
    let worktree_path = parent.join(id);
    if fs::symlink_metadata(&worktree_path).is_ok() {
        return Err(io::Error::other("isolation worktree path already exists"));
    }
    let (cargo_target_dir, cargo_target_lock, pooled_cargo_target) = if request.share_cargo_target {
        let configured = env::var_os("CARGO_TARGET_DIR").map(PathBuf::from);
        (
            Some(repo_root.join(configured.unwrap_or_else(|| PathBuf::from("target")))),
            None,
            false,
        )
    } else if let Some((target, lock)) = acquire_target_pool(&parent, &base, id)? {
        (Some(target), Some(lock), true)
    } else {
        (Some(parent.join(format!("{id}-target"))), None, false)
    };
    lease.active_root = worktree_path.join(scope);
    lease.isolation = Some(Isolation {
        repo_root,
        worktree_path,
        branch: format!("gemlatch/{id}"),
        base,
        export_patch_only: request.export_patch_only,
        cargo_target_dir,
        private_cargo_target: !request.share_cargo_target && !pooled_cargo_target,
        pooled_cargo_target,
        cargo_target_lock,
        worktree_prepare_ms: 0,
    });
    Ok(lease)
}

fn acquire_target_pool(
    parent: &Path,
    base: &str,
    task_id: &str,
) -> io::Result<Option<(PathBuf, PathBuf)>> {
    let size = env::var("GEMLATCH_CARGO_TARGET_POOL_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0)
        .min(8);
    acquire_target_pool_slots(parent, base, task_id, size)
}

fn acquire_target_pool_slots(
    parent: &Path,
    base: &str,
    task_id: &str,
    size: usize,
) -> io::Result<Option<(PathBuf, PathBuf)>> {
    if size == 0 {
        return Ok(None);
    }
    let pool = parent.join(format!("target-pool-{}", &base[..12.min(base.len())]));
    fs::create_dir_all(&pool)?;
    for slot in 0..size {
        let lock = pool.join(format!("slot-{slot}.lock"));
        match OpenOptions::new().write(true).create_new(true).open(&lock) {
            Ok(mut file) => {
                writeln!(file, "{task_id}")?;
                writeln!(file, "{}", std::process::id())?;
                writeln!(file, "{}", crate::runtime_state::unix_now())?;
                return Ok(Some((pool.join(format!("slot-{slot}")), lock)));
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if target_lock_reclaimable(&lock) {
                    let _ = fs::remove_file(&lock);
                    if let Ok(mut file) =
                        OpenOptions::new().write(true).create_new(true).open(&lock)
                    {
                        writeln!(file, "{task_id}")?;
                        writeln!(file, "{}", std::process::id())?;
                        writeln!(file, "{}", crate::runtime_state::unix_now())?;
                        return Ok(Some((pool.join(format!("slot-{slot}")), lock)));
                    }
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

fn target_lock_is_stale(path: &Path) -> bool {
    let Ok(text) = fs::read_to_string(path) else {
        return false;
    };
    let mut lines = text.lines();
    let _task_id = lines.next();
    let pid = lines.next().and_then(|value| value.parse::<u32>().ok());
    if let Some(pid) = pid {
        return !crate::runtime_state::process_alive(pid);
    }
    fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .is_some_and(|age| age > Duration::from_secs(60))
}

fn target_lock_reclaimable(path: &Path) -> bool {
    let Ok(text) = fs::read_to_string(path) else {
        return false;
    };
    let mut lines = text.lines();
    let _task_id = lines.next();
    match lines.next().and_then(|value| value.parse::<u32>().ok()) {
        Some(pid) => !crate::runtime_state::process_alive(pid),
        None => target_lock_is_stale(path),
    }
}

#[cfg(windows)]
fn windows_cache_root(base: PathBuf) -> io::Result<PathBuf> {
    let probe = tempfile::Builder::new()
        .prefix("gemlatch-cache-")
        .tempdir_in(&base)?;
    let resolved = fs::canonicalize(probe.path())?;
    let physical = resolved
        .parent()
        .ok_or_else(|| io::Error::other("invalid cache parent"))?;
    Ok(physical.to_owned())
}

fn cache_dir() -> io::Result<PathBuf> {
    if let Some(path) = env::var_os("GEMLATCH_WORKTREE_CACHE") {
        let path = PathBuf::from(path);
        if path.is_absolute() {
            return Ok(path);
        }
        return Err(io::Error::other(
            "GEMLATCH_WORKTREE_CACHE must be an absolute path",
        ));
    }
    let base = if cfg!(windows) {
        env::var_os("LOCALAPPDATA").map(PathBuf::from)
    } else if cfg!(target_os = "macos") {
        env::home_dir().map(|home| home.join("Library/Caches"))
    } else {
        env::var_os("XDG_CACHE_HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .or_else(|| env::home_dir().map(|home| home.join(".cache")))
    };
    let base = base
        .filter(|base| base.is_absolute())
        .ok_or_else(|| io::Error::other("could not resolve the local worktree cache"))?;
    #[cfg(windows)]
    let base = windows_cache_root(base)?;
    Ok(base.join("gemlatch").join("worktrees"))
}

fn isolation_git(root: &Path, runtime: &RuntimeState) -> Command {
    let mut cmd = git(root);
    let mut hooks = std::ffi::OsString::from("core.hooksPath=");
    hooks.push(strip_verbatim_prefix(runtime.hooks()));
    cmd.args([
        "-c",
        "commit.gpgsign=false",
        "-c",
        "user.name=GemLatch",
        "-c",
        "user.email=gemlatch@local",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.quotePath=true",
        "-c",
    ])
    .arg(hooks);
    cmd
}

pub async fn create(lease: &Lease, runtime: &RuntimeState) -> io::Result<()> {
    let Some(isolation) = &lease.isolation else {
        return Ok(());
    };
    checked(
        isolation_git(&isolation.repo_root, runtime)
            .args(["worktree", "add", "--no-track", "-b", &isolation.branch])
            .arg(strip_verbatim_prefix(&isolation.worktree_path))
            .arg(&isolation.base),
        "create isolation worktree",
        16 * 1024,
    )
    .await?;
    Ok(())
}

pub fn validate_checkout(lease: &Lease) -> io::Result<()> {
    let Some(isolation) = &lease.isolation else {
        return Ok(());
    };
    if !lease.active_root.is_dir()
        || !fs::canonicalize(&lease.active_root)?.starts_with(&isolation.worktree_path)
    {
        return Err(io::Error::other(
            "workspace subdirectory is absent from the isolation base",
        ));
    }
    if isolation.private_cargo_target {
        let target = isolation
            .cargo_target_dir
            .as_deref()
            .expect("private Cargo target");
        fs::create_dir(target)?;
        fs::write(target.join(".gemlatch-owner"), &lease.task_id)?;
    } else if isolation.pooled_cargo_target
        && let Some(target) = &isolation.cargo_target_dir
    {
        fs::create_dir_all(target)?;
    }
    Ok(())
}

#[doc = " A durable receipt binds cleanup to the exact tree reconstructed from a local,"]
#[doc = " private recovery artifact. It is never treated as permission to delete newer work."]
#[derive(serde::Serialize, serde::Deserialize)]
struct Preservation {
    task_id: String,
    base: String,
    tree: String,
    patch_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    patch_bytes: Option<u64>,
    #[serde(default)]
    cleanup_allowed: bool,
}

pub(super) const FULL_SCOPE: &[&str] = &[
    "--",
    ".",
    ":(exclude,glob)**/.mcp-trash/**",
    ":(exclude,glob)**/.runtime/**",
];

pub async fn collect(
    lease: &Lease,
    runtime: &RuntimeState,
    success: bool,
    redactor: &Redactor,
) -> io::Result<Option<IsolationResult>> {
    let Some(isolation) = &lease.isolation else {
        return Ok(None);
    };
    let mut result = IsolationResult {
        isolation_branch: isolation.branch.clone(),
        worktree_prepare_ms: isolation.worktree_prepare_ms,
        ..Default::default()
    };
    if !isolation.worktree_path.exists() {
        return Err(io::Error::other(
            "isolation worktree is missing; recovery cannot be verified",
        ));
    }
    match collect_preserved(lease, runtime, success, redactor, &mut result).await {
        Ok(()) => Ok(Some(result)),
        Err(error) => {
            result.artifact_status = Some("worktree_retained".into());
            result.retained_worktree = Some(isolation.worktree_path.clone());
            result.preservation_error =
                Some(redactor.redact(crate::redact::TextKind::Output, &error.to_string()));
            Ok(Some(result))
        }
    }
}

async fn collect_preserved(
    lease: &Lease,
    runtime: &RuntimeState,
    success: bool,
    redactor: &Redactor,
    result: &mut IsolationResult,
) -> io::Result<()> {
    let isolation = lease.isolation.as_ref().expect("isolation checked");
    verify_location(isolation)?;
    let private = private_directory(lease, runtime).await?;
    private_write(
        &private.join("manifest.json"),
        &serde_json::to_vec_pretty(&Preservation {
            task_id: lease.task_id.clone(),
            base: isolation.base.clone(),
            tree: String::new(),
            patch_sha256: String::new(),
            patch_bytes: None,
            cleanup_allowed: false,
        })?,
    )?;
    let full_tree = current_tree(isolation, runtime).await?;
    let base_tree = object_id(
        isolation_git(&isolation.worktree_path, runtime)
            .args(["rev-parse", &format!("{}^{{tree}}", isolation.base)]),
        "read isolation base tree",
    )
    .await?;
    let recovery = private.join("recovery.patch");
    let recovery_fingerprint = export_patch(isolation, runtime, &full_tree, FULL_SCOPE, &recovery).await?;
    let rebuilt = replay_verified_patch(isolation, runtime, &recovery, &recovery_fingerprint).await?;
    if rebuilt != full_tree {
        return Err(io::Error::other(
            "recovery patch did not reconstruct the complete worktree tree",
        ));
    }
    let digest = recovery_fingerprint.sha256.clone();
    let mut preservation = Preservation {
        task_id: lease.task_id.clone(),
        base: isolation.base.clone(),
        tree: full_tree.clone(),
        patch_sha256: digest.clone(),
        patch_bytes: Some(recovery_fingerprint.bytes),
        cleanup_allowed: false,
    };
    private_write(
        &private.join("manifest.json"),
        &serde_json::to_vec_pretty(&preservation)?,
    )?;
    result.recovery_path = Some(recovery.clone());
    result.recovery_sha256 = Some(digest);
    result.artifact_status = Some(
        if base_tree == full_tree {
            "empty"
        } else {
            "verified"
        }
        .into(),
    );

    let branch = checked(
        isolation_git(&isolation.worktree_path, runtime).args(["symbolic-ref", "--short", "HEAD"]),
        "verify isolation branch",
        4096,
    )
    .await?;
    if branch.trim() != isolation.branch {
        return Err(io::Error::other(
            "isolated worktree HEAD changed branches; worktree retained",
        ));
    }
    checked(
        isolation_git(&isolation.worktree_path, runtime).args([
            "merge-base",
            "--is-ancestor",
            &isolation.base,
            "HEAD",
        ]),
        "verify isolation base ancestry",
        4096,
    )
    .await?;
    let scope = lease
        .active_root
        .strip_prefix(&isolation.worktree_path)
        .map_err(|_| io::Error::other("task scope escaped isolation worktree"))?;
    let full_workspace_scope = scope.as_os_str().is_empty();
    let scope = if full_workspace_scope {
        std::ffi::OsString::from(".")
    } else {
        let mut literal = std::ffi::OsString::from(":(literal)");
        for (index, component) in scope.components().enumerate() {
            if index != 0 {
                literal.push("/");
            }
            literal.push(component.as_os_str());
        }
        literal
    };
    let scopes = [
        std::ffi::OsString::from("--"),
        scope,
        std::ffi::OsString::from(":(exclude,glob)**/.mcp-trash/**"),
        std::ffi::OsString::from(":(exclude,glob)**/.runtime/**"),
    ];
    let deliverable_tree = capture_tree(isolation, runtime, false).await?;
    let delivery_path = private.join("delivery.patch");
    let excluded_changes = if full_workspace_scope && deliverable_tree == full_tree {
        checked(
            isolation_git(&isolation.worktree_path, runtime).args([
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--name-only",
                &isolation.base,
                &full_tree,
                "--",
                ":(glob)**/.mcp-trash/**",
                ":(glob)**/.runtime/**",
            ]),
            "check excluded runtime paths in full worktree",
            64 * 1024,
        )
        .await?
    } else {
        String::from("scoped")
    };
    let (delivery_tree, delivery_artifact_path) = if full_workspace_scope
        && deliverable_tree == full_tree
        && excluded_changes.trim().is_empty()
    {
        let _ = fs::remove_file(&delivery_path);
        verify_patch_fingerprint(&recovery, &recovery_fingerprint).await?;
        (rebuilt, recovery.clone())
    } else {
        let delivery_fingerprint =
            export_patch(isolation, runtime, &deliverable_tree, &scopes, &delivery_path).await?;
        if delivery_fingerprint == recovery_fingerprint {
            let _ = fs::remove_file(&delivery_path);
            verify_patch_fingerprint(&recovery, &recovery_fingerprint).await?;
            (rebuilt, recovery.clone())
        } else {
            let tree =
                replay_verified_patch(isolation, runtime, &delivery_path, &delivery_fingerprint)
                    .await?;
            (tree, delivery_path)
        }
    };
    result.delivery_tree = Some(delivery_tree.clone());
    result.delivery_patch_path = Some(delivery_artifact_path);
    let stat = bounded_diagnostic(
        isolation_git(&isolation.worktree_path, runtime).args([
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--stat",
            &isolation.base,
            &delivery_tree,
        ]),
        "summarize complete delivery",
        64 * 1024,
    )
    .await?;
    result.diff_stat = stat.map(|stat|redactor.redact(crate::redact::TextKind::Source, &stat))
        .unwrap_or_else(||"Verified delivery; diff stat exceeds diagnostic display budget.".into());
    let diagnostic = bounded_diagnostic(
        &mut tree_diff_command(isolation, runtime, &delivery_tree, FULL_SCOPE, false),
        "summarize complete delivery patch",
        MAX_DIAGNOSTIC_BYTES,
    ).await?;
    let (diagnostic, applicable) = inspection_patch(diagnostic, redactor);
    let path = runtime.reports().join(format!(
        "{}.{}",
        lease.task_id,
        if success { "patch" } else { "failed.patch" }
    ));
    write_atomic(&path, diagnostic.as_bytes())?;
    result.patch_path = Some(path);
    result.patch_applicable = applicable;
    if success && !isolation.export_patch_only && delivery_tree != base_tree {
        let commit = object_id(
            isolation_git(&isolation.worktree_path, runtime).args([
                "commit-tree",
                &delivery_tree,
                "-p",
                &isolation.base,
                "-m",
                &format!("GemLatch task {}", lease.task_id),
            ]),
            "create complete scoped delivery commit",
        )
        .await?;
        checked(
            isolation_git(&isolation.worktree_path, runtime).args([
                "update-ref",
                &format!("refs/gemlatch/deliveries/{}", lease.task_id),
                &commit,
            ]),
            "retain delivery commit",
            4096,
        )
        .await?;
        let committed_tree = object_id(
            isolation_git(&isolation.worktree_path, runtime)
                .args(["rev-parse", &format!("{commit}^{{tree}}")]),
            "verify delivery commit tree",
        )
        .await?;
        if committed_tree != delivery_tree {
            return Err(io::Error::other("delivery commit tree mismatch"));
        }
        result.merge_command = Some(format!("git cherry-pick {commit}"));
        result.commit_sha = Some(commit);
    }
    preservation.cleanup_allowed = true;
    private_write(
        &private.join("manifest.json"),
        &serde_json::to_vec_pretty(&preservation)?,
    )?;
    Ok(())
}

fn verify_location(isolation: &Isolation) -> io::Result<()> {
    if fs::canonicalize(&isolation.worktree_path)? != isolation.worktree_path {
        return Err(io::Error::other("isolated workspace changed location"));
    }
    Ok(())
}

async fn object_id(cmd: &mut Command, label: &str) -> io::Result<String> {
    let id = checked(cmd, label, 4096).await?.trim().to_owned();
    if !matches!(id.len(), 40 | 64) || !id.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(io::Error::other("Git returned an invalid object ID"));
    }
    Ok(id)
}

async fn current_tree(isolation: &Isolation, runtime: &RuntimeState) -> io::Result<String> {
    capture_tree(isolation, runtime, true).await
}

async fn capture_tree(
    isolation: &Isolation,
    runtime: &RuntimeState,
    include_ignored: bool,
) -> io::Result<String> {
    let temporary = tempfile::tempdir()?;
    let index = temporary.path().join("index");
    checked(
        isolation_git(&isolation.worktree_path, runtime)
            .env("GIT_INDEX_FILE", &index)
            .args(["read-tree", "HEAD"]),
        "initialize preservation index",
        4096,
    )
    .await?;
    let mut add = isolation_git(&isolation.worktree_path, runtime);
    add.env("GIT_INDEX_FILE", &index).args(["add", "-A"]);
    if include_ignored {
        add.arg("--force");
    }
    checked(
        add.args(FULL_SCOPE),
        "capture complete isolated changes",
        4096,
    )
    .await?;
    object_id(
        isolation_git(&isolation.worktree_path, runtime)
            .env("GIT_INDEX_FILE", &index)
            .arg("write-tree"),
        "capture isolated tree",
    )
    .await
}

fn tree_diff_command<S: AsRef<std::ffi::OsStr>>(
    isolation: &Isolation,
    runtime: &RuntimeState,
    tree: &str,
    scope: &[S],
    binary: bool,
) -> Command {
    let mut cmd = isolation_git(&isolation.worktree_path, runtime);
    cmd.args([
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--full-index",
    ]);
    if binary {
        cmd.arg("--binary");
    }
    cmd.args([&isolation.base, tree]).args(scope);
    cmd
}

#[derive(Debug, PartialEq, Eq)]
struct PatchFingerprint {
    bytes: u64,
    sha256: String,
}

fn ordinary_file(path: &Path) -> io::Result<fs::Metadata> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.file_type().is_file() {
        return Err(io::Error::other("recovery artifact is not an ordinary file; worktree retained"));
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x0400 != 0 {
            return Err(io::Error::other("recovery artifact is a reparse point; worktree retained"));
        }
    }
    Ok(metadata)
}

fn fingerprint_file(path: &Path) -> io::Result<PatchFingerprint> {
    let expected_len = ordinary_file(path)?.len();
    let mut file = fs::File::open(path)?;
    let mut hash = Sha256::new();
    let mut bytes = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 { break; }
        bytes = bytes.checked_add(count as u64).ok_or_else(||io::Error::other("patch size overflow"))?;
        if bytes > expected_len {
            return Err(io::Error::other("recovery artifact changed while hashing"));
        }
        hash.update(&buffer[..count]);
    }
    if bytes != expected_len || file.metadata()?.len() != bytes || ordinary_file(path)?.len() != bytes {
        return Err(io::Error::other("recovery artifact length changed while hashing"));
    }
    Ok(PatchFingerprint { bytes, sha256: hash.finalize().iter().map(|b|format!("{b:02x}")).collect() })
}

async fn patch_fingerprint(path: &Path) -> io::Result<PatchFingerprint> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || fingerprint_file(&path)).await.map_err(io::Error::other)?
}

async fn verify_patch_fingerprint(path: &Path, expected: &PatchFingerprint) -> io::Result<()> {
    if patch_fingerprint(path).await? != *expected {
        return Err(io::Error::other("saved patch changed during verification; worktree retained"));
    }
    Ok(())
}

async fn export_patch<S: AsRef<std::ffi::OsStr>>(
    isolation: &Isolation,
    runtime: &RuntimeState,
    tree: &str,
    scope: &[S],
    path: &Path,
) -> io::Result<PatchFingerprint> {
    let temporary = private_tempfile(path)?;
    let mut file = tokio::fs::File::from_std(temporary.reopen()?);
    let (result, stdout_sha256) = run_with_stdout_file(
        tree_diff_command(isolation, runtime, tree, scope, true),
        PATCH_TIMEOUT_MS,
        4096,
        CancellationToken::new(),
        &mut file,
    ).await?;
    process_succeeded(&result, "export complete isolated changes")?;
    file.flush().await?;
    file.sync_all().await?;
    drop(file);
    let fingerprint = PatchFingerprint { bytes: result.stdout_total_bytes, sha256: stdout_sha256 };
    verify_patch_fingerprint(temporary.path(), &fingerprint).await?;
    persist_private(temporary, path)?;
    verify_patch_fingerprint(path, &fingerprint).await?;
    Ok(fingerprint)
}

async fn replay_verified_patch(
    isolation: &Isolation,
    runtime: &RuntimeState,
    patch: &Path,
    expected: &PatchFingerprint,
) -> io::Result<String> {
    verify_patch_fingerprint(patch, expected).await?;
    let tree = replay_patch(isolation, runtime, patch).await?;
    verify_patch_fingerprint(patch, expected).await?;
    Ok(tree)
}

fn inspection_patch(diagnostic: Option<String>, redactor: &Redactor) -> (String, bool) {
    let Some(diagnostic) = diagnostic else {
        return ("# Inspection only: complete diff exceeds diagnostic display budget; use the private verified recovery artifact.\n".into(), false);
    };
    let binary = diagnostic.contains("Binary files ");
    let (diagnostic, hits) = redactor.redact_diff(&diagnostic);
    let applicable = hits == 0 && !binary;
    let prefix = "# Inspection only: redacted or binary content; use the private verified recovery artifact.\n";
    if diagnostic.len() > MAX_DIAGNOSTIC_BYTES.saturating_sub(if applicable {0} else {prefix.len()}) {
        return ("# Inspection only: redacted diff exceeds diagnostic display budget; use the private verified recovery artifact.\n".into(), false);
    }
    if applicable {
        (diagnostic, true)
    } else {
        (format!("{prefix}{diagnostic}"), false)
    }
}

async fn replay_patch(
    isolation: &Isolation,
    runtime: &RuntimeState,
    patch: &Path,
) -> io::Result<String> {
    let temporary = tempfile::tempdir()?;
    let index = temporary.path().join("index");
    checked(
        isolation_git(&isolation.worktree_path, runtime)
            .env("GIT_INDEX_FILE", &index)
            .args(["read-tree", &isolation.base]),
        "initialize recovery verification",
        4096,
    )
    .await?;
    if fs::metadata(patch)?.len() != 0 {
        checked_with_timeout(
            isolation_git(&isolation.worktree_path, runtime)
                .env("GIT_INDEX_FILE", &index)
                .args(["apply", "--cached", "--binary", "--whitespace=nowarn", "--"])
                .arg(strip_verbatim_prefix(patch)),
            "verify recovery patch application",
            4096,
            PATCH_TIMEOUT_MS,
        )
        .await?;
    }
    object_id(
        isolation_git(&isolation.worktree_path, runtime)
            .env("GIT_INDEX_FILE", &index)
            .arg("write-tree"),
        "verify recovered tree",
    )
    .await
}

async fn private_directory(lease: &Lease, runtime: &RuntimeState) -> io::Result<PathBuf> {
    let parent = make_directory(&runtime.reports().join("recovery"))?;
    let directory = make_directory(&parent.join(&lease.task_id))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))?;
        fs::File::open(&parent)?.sync_all()?;
        fs::File::open(runtime.reports())?.sync_all()?;
    }
    #[cfg(windows)]
    {
        let identity = checked(
            Command::new("whoami").args(["/user", "/fo", "csv", "/nh"]),
            "resolve recovery artifact owner",
            4096,
        )
        .await?;
        let sid = identity
            .trim()
            .split(',')
            .next_back()
            .unwrap_or("")
            .trim_matches('"');
        if !sid.starts_with("S-1-")
            || !sid
                .bytes()
                .all(|b| b.is_ascii_digit() || b == b'S' || b == b'-')
        {
            return Err(io::Error::other(
                "could not establish recovery artifact owner",
            ));
        }
        checked(
            Command::new("icacls")
                .arg(strip_verbatim_prefix(&directory))
                .args(["/inheritance:r", "/grant:r", &format!("*{sid}:(OI)(CI)F")]),
            "restrict local recovery artifact access",
            4096,
        )
        .await?;
    }
    Ok(directory)
}

pub async fn archive_unconfirmed_finish(lease:&Lease,runtime:&RuntimeState,raw:&[u8],proof:&[u8])->io::Result<()>{
    crate::runtime_state::validate_lease(lease)?;
    let directory=private_directory(lease,runtime).await?;
    for (name,bytes) in [("unconfirmed-finish-raw.json",raw),("unconfirmed-finish-evidence.json",proof)]{
        if bytes.len()>crate::budgets::REPORT_BYTES{return Err(io::Error::other("unconfirmed finish archive exceeds report budget"));}
        let path=directory.join(name);
        match fs::symlink_metadata(&path){
            Ok(_)=>{
                ordinary_file(&path)?;
                if crate::budgets::read_file(&path,crate::budgets::REPORT_BYTES)?!=bytes{return Err(io::Error::other("unconfirmed finish archive conflict; worktree retained"));}
            }
            Err(e) if e.kind()==io::ErrorKind::NotFound=>{
                let mut tmp=private_tempfile(&path)?;
                tmp.write_all(bytes)?;tmp.as_file().sync_all()?;
                tmp.persist_noclobber(&path).map_err(|e|e.error)?;
                #[cfg(unix)]
                fs::File::open(&directory)?.sync_all()?;
            }
            Err(e)=>return Err(e),
        }
    }
    Ok(())
}

fn private_tempfile(path: &Path) -> io::Result<tempfile::NamedTempFile> {
    let temporary = tempfile::NamedTempFile::new_in(
        path.parent()
            .ok_or_else(|| io::Error::other("missing private parent"))?,
    )?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temporary
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(temporary)
}

fn persist_private(temporary: tempfile::NamedTempFile, path: &Path) -> io::Result<()> {
    temporary.as_file().sync_all()?;
    temporary.persist(path).map_err(|e| e.error)?;
    #[cfg(unix)]
    fs::File::open(path.parent().expect("private parent checked"))?.sync_all()?;
    Ok(())
}

fn private_write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut temporary = private_tempfile(path)?;
    temporary.write_all(bytes)?;
    persist_private(temporary, path)
}

async fn verify_cleanup(lease: &Lease, runtime: &RuntimeState) -> io::Result<()> {
    let isolation = lease.isolation.as_ref().expect("isolation checked");
    let tree = current_tree(isolation, runtime).await?;
    let base_tree = object_id(
        isolation_git(&isolation.worktree_path, runtime)
            .args(["rev-parse", &format!("{}^{{tree}}", isolation.base)]),
        "read cleanup base",
    )
    .await?;
    if tree == base_tree {
        return Ok(());
    }
    let directory = private_directory(lease, runtime).await?;
    let manifest_path = directory.join("manifest.json");
    let patch_path = directory.join("recovery.patch");
    for path in [&manifest_path, &patch_path] {
        ordinary_file(path)?;
    }
    let mut manifest = Vec::new();
    fs::File::open(manifest_path)?
        .take(16 * 1024 + 1)
        .read_to_end(&mut manifest)?;
    if manifest.len() > 16 * 1024 {
        return Err(io::Error::other("recovery manifest exceeds budget"));
    }
    let manifest: Preservation = serde_json::from_slice(&manifest)?;
    if !manifest.cleanup_allowed
        || manifest.task_id != lease.task_id
        || manifest.base != isolation.base
        || manifest.tree != tree
    {
        return Err(io::Error::other("recovery manifest no longer matches worktree; worktree retained"));
    }
    let fingerprint = patch_fingerprint(&patch_path).await?;
    if manifest.patch_sha256 != fingerprint.sha256
        || manifest.patch_bytes.is_some_and(|bytes| bytes != fingerprint.bytes)
        || replay_verified_patch(isolation, runtime, &patch_path, &fingerprint).await? != tree
    {
        return Err(io::Error::other(
            "recovery artifact no longer matches worktree; worktree retained",
        ));
    }
    Ok(())
}

pub async fn remove(lease: &Lease, runtime: &RuntimeState) -> io::Result<()> {
    let Some(isolation) = &lease.isolation else {
        return Ok(());
    };
    if isolation.worktree_path.exists() {
        if fs::canonicalize(&isolation.worktree_path)? != isolation.worktree_path {
            return Err(io::Error::other("refusing to remove a relocated worktree"));
        }
        let mut last = None;
        for delay in [0, 100, 300, 800] {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            verify_cleanup(lease, runtime).await?;
            match checked(
                isolation_git(&isolation.repo_root, runtime)
                    .args(["worktree", "remove", "--force", "--"])
                    .arg(strip_verbatim_prefix(&isolation.worktree_path)),
                "remove isolation worktree",
                16 * 1024,
            )
            .await
            {
                Ok(_) => {
                    last = None;
                    break;
                }
                Err(error) => last = Some(error),
            }
        }
        if let Some(error) = last {
            return Err(error);
        }
    }
    checked(
        isolation_git(&isolation.repo_root, runtime).args(["worktree", "prune"]),
        "prune isolation worktree registration",
        16 * 1024,
    )
    .await?;
    if isolation.private_cargo_target
        && let Some(target) = &isolation.cargo_target_dir
    {
        let expected = isolation
            .worktree_path
            .with_file_name(format!("{}-target", lease.task_id));
        if target == &expected
            && fs::canonicalize(target).as_ref().ok() == Some(target)
            && fs::read_to_string(target.join(".gemlatch-owner"))
                .is_ok_and(|owner| owner == lease.task_id)
            && let Err(error) = fs::remove_dir_all(target)
        {
            eprintln!(
                "could not clean private Cargo target {}: {error}",
                target.display()
            );
        }
    }
    if isolation.pooled_cargo_target
        && let Some(lock) = &isolation.cargo_target_lock
        && fs::read_to_string(lock)
            .ok()
            .and_then(|text| text.lines().next().map(str::to_owned))
            .as_deref()
            == Some(lease.task_id.as_str())
    {
        let _ = fs::remove_file(lock);
    }
    Ok(())
}

#[doc = " Only called after a successful `worktree add -b` and failed task insertion."]
pub async fn discard_unsubmitted_branch(lease: &Lease, runtime: &RuntimeState) -> io::Result<()> {
    let Some(isolation) = &lease.isolation else {
        return Ok(());
    };
    let reference = format!("refs/heads/{}", isolation.branch);
    let branches = checked(
        isolation_git(&isolation.repo_root, runtime).args([
            "worktree",
            "list",
            "--porcelain",
            "-z",
        ]),
        "check worktree branch ownership",
        1024 * 1024,
    )
    .await?;
    if branches
        .split('\0')
        .any(|line| line.strip_prefix("branch ") == Some(&reference))
    {
        return Err(io::Error::other(
            "branch is checked out in another worktree",
        ));
    }
    checked(
        isolation_git(&isolation.repo_root, runtime).args([
            "update-ref",
            "-d",
            &reference,
            &isolation.base,
        ]),
        "remove unsubmitted branch at its original base",
        4096,
    )
    .await?;
    Ok(())
}

fn process_succeeded(result: &ProcessResult, label: &str) -> io::Result<()> {
    if result.exit_code != Some(0) || result.timed_out || result.cancelled {
        return Err(io::Error::other(format!(
            "{label} failed (exit {:?}, timed out {}, truncated {})",
            result.exit_code, result.timed_out, result.stdout_truncated
        )));
    }
    Ok(())
}

async fn captured(cmd: &mut Command, label: &str, limit: usize, timeout_ms: u64) -> io::Result<ProcessResult> {
    let result = run_with_capture(
        std::mem::replace(cmd, Command::new("git")),
        timeout_ms,
        limit,
        CaptureMode::Prefix,
        CancellationToken::new(),
    ).await?;
    process_succeeded(&result, label)?;
    Ok(result)
}

async fn checked_with_timeout(cmd: &mut Command, label: &str, limit: usize, timeout_ms: u64) -> io::Result<String> {
    let result = captured(cmd, label, limit, timeout_ms).await?;
    if result.stdout_truncated {
        return Err(io::Error::other(format!("{label} failed (exit {:?}, timed out {}, truncated true)",result.exit_code,result.timed_out)));
    }
    Ok(result.stdout)
}

async fn checked(cmd: &mut Command, label: &str, limit: usize) -> io::Result<String> {
    checked_with_timeout(cmd, label, limit, 30_000).await
}

async fn bounded_diagnostic(cmd: &mut Command, label: &str, limit: usize) -> io::Result<Option<String>> {
    let result = captured(cmd, label, limit, PATCH_TIMEOUT_MS).await?;
    Ok((!result.stdout_truncated).then_some(result.stdout))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn large_binary_patch_preserves_reconstructs_and_cleans_scoped_worktree() {
        use std::io::{Seek, SeekFrom};

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("repo");
        fs::create_dir_all(repo.join("scope")).unwrap();
        let repo = fs::canonicalize(repo).unwrap();
        let runtime = RuntimeState::open(&root, 0).unwrap();
        checked(isolation_git(&repo, &runtime).args(["init", "-q"]), "init fixture", 4096).await.unwrap();
        fs::write(repo.join("scope/input.txt"), b"original").unwrap();
        checked(isolation_git(&repo, &runtime).args(["add", "--", "."]), "stage fixture", 4096).await.unwrap();
        checked(isolation_git(&repo, &runtime).args(["commit", "-qm", "base"]), "commit fixture", 4096).await.unwrap();
        let base = object_id(isolation_git(&repo, &runtime).args(["rev-parse", "HEAD"]), "fixture base").await.unwrap();
        let task_id = "t_largepatch";
        let checkout = root.join("checkout");
        let lease = Lease {
            task_id: task_id.into(),
            original_root: repo.join("scope"),
            active_root: checkout.join("scope"),
            worker_pid: None,
            expires_at: Utc::now() + TimeDelta::seconds(60),
            isolation: Some(Isolation {
                repo_root: repo.clone(), worktree_path: checkout.clone(), branch: format!("gemlatch/{task_id}"),
                base: base.clone(), export_patch_only: false, cargo_target_dir: None,
                private_cargo_target: false, pooled_cargo_target: false, cargo_target_lock: None,
                worktree_prepare_ms: 0,
            }),
        };
        create(&lease, &runtime).await.unwrap();
        validate_checkout(&lease).unwrap();
        let isolation = lease.isolation.as_ref().unwrap();
        let mut bytes = vec![0u8; 11 * 1024 * 1024];
        let mut seed = 0x4da276637f40acf1u64;
        for chunk in bytes.chunks_mut(8) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            chunk.copy_from_slice(&seed.to_le_bytes()[..chunk.len()]);
        }
        bytes[0] = 0;
        let large = lease.active_root.join("large.bin");
        fs::write(&large, &bytes).unwrap();
        let original_blob = object_id(
            isolation_git(&checkout, &runtime).args(["hash-object", "scope/large.bin"]),
            "original binary blob",
        ).await.unwrap();
        fs::write(checkout.join("outside.txt"), b"private out-of-scope change").unwrap();
        let full_tree = current_tree(isolation, &runtime).await.unwrap();
        let redactor = Redactor::new(&crate::redact::RedactionConfig::default(), None).unwrap();
        let result = collect(&lease, &runtime, true, &redactor).await.unwrap().unwrap();
        assert_eq!(result.artifact_status.as_deref(), Some("verified"), "{:?}", result.preservation_error);
        assert!(result.preservation_error.is_none() && result.retained_worktree.is_none());
        let recovery = result.recovery_path.as_ref().unwrap();
        let delivery = result.delivery_patch_path.as_ref().unwrap();
        let recovery_fingerprint = patch_fingerprint(recovery).await.unwrap();
        let delivery_fingerprint = patch_fingerprint(delivery).await.unwrap();
        assert!(recovery_fingerprint.bytes > MAX_DIAGNOSTIC_BYTES as u64);
        assert!(delivery_fingerprint.bytes > MAX_DIAGNOSTIC_BYTES as u64);
        assert_eq!(result.recovery_sha256.as_deref(), Some(recovery_fingerprint.sha256.as_str()));
        assert_eq!(replay_verified_patch(isolation, &runtime, recovery, &recovery_fingerprint).await.unwrap(), full_tree);
        assert_eq!(object_id(
            isolation_git(&checkout, &runtime).args(["rev-parse", &format!("{full_tree}:scope/large.bin")]),
            "recovered binary blob",
        ).await.unwrap(), original_blob);
        assert!(object_id(isolation_git(&checkout, &runtime).args(["rev-parse", &format!("{full_tree}:outside.txt")]), "preserved outside change").await.is_ok());
        let delivery_tree = result.delivery_tree.as_ref().unwrap();
        assert_eq!(replay_verified_patch(isolation, &runtime, delivery, &delivery_fingerprint).await.unwrap(), *delivery_tree);
        let commit = result.commit_sha.as_ref().unwrap();
        let changed = checked(isolation_git(&repo, &runtime).args(["diff", "--name-only", &base, commit]), "scoped changes", 4096).await.unwrap();
        assert_eq!(changed.trim(), "scope/large.bin");
        assert_eq!(object_id(isolation_git(&repo, &runtime).args(["rev-parse", &format!("{commit}:scope/large.bin")]), "delivered binary blob").await.unwrap(), original_blob);
        assert!(!result.patch_applicable);
        assert!(fs::read_to_string(result.patch_path.as_ref().unwrap()).unwrap().starts_with("# Inspection only:"));
        let limited = bounded_diagnostic(
            &mut tree_diff_command(isolation, &runtime, &full_tree, FULL_SCOPE, false), "tiny fixture display budget", 16,
        ).await.unwrap();
        assert!(limited.is_none());
        let (inspection, applicable) = inspection_patch(limited, &redactor);
        assert!(!applicable && inspection.starts_with("# Inspection only:"));
        assert!(!inspection.contains("outside.txt"));

        let mut file = OpenOptions::new().read(true).write(true).open(recovery).unwrap();
        let mut first = [0u8; 1];
        file.read_exact(&mut first).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&[first[0] ^ 0x80]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        assert!(remove(&lease, &runtime).await.is_err());
        assert!(checkout.is_dir());
        let mut file = OpenOptions::new().write(true).open(recovery).unwrap();
        file.write_all(&first).unwrap();
        file.sync_all().unwrap();
        drop(file);
        remove(&lease, &runtime).await.unwrap();
        assert!(!checkout.exists());
        assert_eq!(patch_fingerprint(recovery).await.unwrap(), recovery_fingerprint);
        assert_eq!(object_id(isolation_git(&repo, &runtime).args(["rev-parse", &format!("{commit}:scope/large.bin")]), "retained delivery after cleanup").await.unwrap(), original_blob);
    }

    #[tokio::test]
    async fn identical_full_workspace_delivery_reuses_recovery_patch_without_duplication() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let repo = root.join("repo");
        fs::create_dir_all(&repo).unwrap();
        let repo = fs::canonicalize(repo).unwrap();
        let runtime = RuntimeState::open(&root, 0).unwrap();
        checked(isolation_git(&repo, &runtime).args(["init", "-q"]), "init fixture", 4096).await.unwrap();
        fs::write(repo.join("input.txt"), b"original").unwrap();
        checked(isolation_git(&repo, &runtime).args(["add", "--", "."]), "stage fixture", 4096).await.unwrap();
        checked(isolation_git(&repo, &runtime).args(["commit", "-qm", "base"]), "commit fixture", 4096).await.unwrap();
        let base = object_id(isolation_git(&repo, &runtime).args(["rev-parse", "HEAD"]), "fixture base").await.unwrap();
        let task_id = "t_deduppatch";
        let checkout = root.join("checkout");
        let lease = Lease {
            task_id: task_id.into(),
            original_root: repo.clone(),
            active_root: checkout.clone(),
            worker_pid: None,
            expires_at: Utc::now() + TimeDelta::seconds(60),
            isolation: Some(Isolation {
                repo_root: repo.clone(), worktree_path: checkout.clone(), branch: format!("gemlatch/{task_id}"),
                base: base.clone(), export_patch_only: false, cargo_target_dir: None,
                private_cargo_target: false, pooled_cargo_target: false, cargo_target_lock: None,
                worktree_prepare_ms: 0,
            }),
        };
        create(&lease, &runtime).await.unwrap();
        fs::write(checkout.join("output.pdf"), b"%PDF-1.4\nhello binary output\n").unwrap();
        let redactor = Redactor::new(&crate::redact::RedactionConfig::default(), None).unwrap();
        let result = collect(&lease, &runtime, true, &redactor).await.unwrap().unwrap();
        assert_eq!(result.artifact_status.as_deref(), Some("verified"), "{:?}", result.preservation_error);
        let recovery = result.recovery_path.as_ref().unwrap();
        let delivery = result.delivery_patch_path.as_ref().unwrap();
        assert_eq!(delivery, recovery);
        assert!(!recovery.parent().unwrap().join("delivery.patch").exists());
        assert!(result.commit_sha.is_some());
        remove(&lease, &runtime).await.unwrap();
        assert!(!checkout.exists());
    }

    #[test]
    fn target_pool_bounds_slots_and_reuses_released_slot() {
        let temp = tempfile::tempdir().unwrap();
        let base = "a".repeat(40);
        let (first_target, first_lock) =
            acquire_target_pool_slots(temp.path(), &base, "task_one", 2)
                .unwrap()
                .expect("first slot");
        let (second_target, second_lock) =
            acquire_target_pool_slots(temp.path(), &base, "task_two", 2)
                .unwrap()
                .expect("second slot");
        assert_ne!(first_target, second_target);
        assert_ne!(first_lock, second_lock);
        assert!(
            acquire_target_pool_slots(temp.path(), &base, "task_three", 2)
                .unwrap()
                .is_none()
        );
        let contents = fs::read_to_string(&first_lock).unwrap();
        assert!(contents.starts_with("task_one\n"));
        assert!(contents.lines().nth(1).unwrap().parse::<u32>().is_ok());

        fs::remove_file(&first_lock).unwrap();
        let (reused_target, reused_lock) =
            acquire_target_pool_slots(temp.path(), &base, "task_three", 2)
                .unwrap()
                .expect("released slot");
        assert_eq!(reused_target, first_target);
        assert_eq!(reused_lock, first_lock);
        assert!(
            fs::read_to_string(reused_lock)
                .unwrap()
                .starts_with("task_three\n")
        );
    }
}
