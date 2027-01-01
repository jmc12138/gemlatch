//! Read-only, bounded context reuse using fingerprints of redacted file text.
use super::{AgentTools, ToolOutput, MAX_FILE_BYTES};
use rmcp::model::CallToolRequestParams;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use tokio_util::sync::CancellationToken;

const MAX_FILES: usize = 8;
const MAX_SCAN_BYTES: usize = 32 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Debug, Deserialize, JsonSchema)]
pub(super) struct ContextDeltaFile {
    /// Path relative to the workspace or configured read root.
    path: String,
    /// Full 64-character SHA-256 returned by an earlier context_delta call.
    /// This hashes redacted UTF-8, NOT raw file bytes or a patch precondition.
    known_sha256: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub(super) struct ContextDeltaArgs {
    /// One to eight files. Pass the previous redacted SHA-256 for each known file.
    files: Vec<ContextDeltaFile>,
    /// Include complete redacted text for changed files when it fits; default true.
    include_text: Option<bool>,
    /// Maximum serialized JSON response bytes, capped by server policy; default 24 KiB.
    max_bytes: Option<usize>,
}

pub(super) async fn call(
    core: &AgentTools,
    request: CallToolRequestParams,
    cancel: CancellationToken,
) -> ToolOutput {
    let args: ContextDeltaArgs = match super::arguments(request.arguments) {
        Ok(args) => args,
        Err(err) => return ToolOutput::failure(&err.message, true),
    };
    match delta(core, args, &cancel).await {
        Ok(result) => ToolOutput::json(result.to_string()),
        Err(err) => ToolOutput::failure(&err, true),
    }
}

async fn delta(
    core: &AgentTools,
    args: ContextDeltaArgs,
    cancel: &CancellationToken,
) -> Result<Value, String> {
    if !core.redactor.is_enabled() {
        return Err("context_delta requires enabled secret redaction".into());
    }
    if args.files.is_empty() || args.files.len() > MAX_FILES {
        return Err("context_delta requires 1 to 8 files".into());
    }
    for (index, file) in args.files.iter().enumerate() {
        if file.path.is_empty() || file.path.len() > 1024 {
            return Err(format!("invalid path at file index {index}"));
        }
        if file.known_sha256.as_ref().is_some_and(|hash| {
            hash.len() != 64 || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
        }) {
            return Err(format!("invalid known_sha256 at file index {index}"));
        }
    }
    let budget = args.max_bytes.unwrap_or(24 * 1024)
        .min(MAX_RESPONSE_BYTES).min(core.response_bytes);
    if budget < 1024 {
        return Err("context_delta requires a response budget of at least 1024 bytes".into());
    }
    let include_text = args.include_text.unwrap_or(true);
    let _guard = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err("context_delta cancelled".into()),
        guard = core.mutation.lock() => guard,
    };
    let mut remaining = MAX_SCAN_BYTES;
    let mut paths = BTreeSet::new();
    let mut entries = Vec::with_capacity(args.files.len());
    let mut candidates = Vec::with_capacity(args.files.len());
    for (index, file) in args.files.into_iter().enumerate() {
        if cancel.is_cancelled() {
            return Err("context_delta cancelled".into());
        }
        // Do not echo untrusted paths or resolver errors, which can contain secrets.
        let unavailable = |reason: &str| json!({
            "index": index, "status": "unavailable", "reason": reason
        });
        let (entry, candidate) = (|| {
            let resolved = match core.resolve_read_path(&file.path) {
                Ok(resolved) => resolved,
                Err(_) => return (unavailable("path_not_readable"), None),
            };
            if (!resolved.path.starts_with(core.sandbox.root()) && !resolved.in_extra_read_root)
                || crate::sandbox::is_sensitive_filename(&resolved.path)
            {
                return (unavailable("path_not_readable"), None);
            }
            let (_, path_hits) = core.redactor.redact_counted(
                crate::redact::text_kind_for_path(&resolved.path), &resolved.display_path,
            );
            if path_hits != 0 || resolved.display_path.len() > 1024 {
                return (unavailable("path_not_readable"), None);
            }
            if !paths.insert(resolved.path.clone()) {
                return (json!({"index": index, "status": "duplicate"}), None);
            }
            let metadata = match std::fs::metadata(&resolved.path) {
                Ok(metadata) if metadata.is_file() => metadata,
                _ => return (unavailable("not_text_file"), None),
            };
            let file_bytes = metadata.len();
            if file_bytes > MAX_FILE_BYTES as u64 || file_bytes > remaining as u64 {
                return (unavailable("scan_budget_exceeded"), None);
            }
            let raw_text = match super::helpers::read_text(&resolved.path) {
                Ok(text) => text,
                Err(_) => return (unavailable("not_readable_text"), None),
            };
            if raw_text.len() > remaining {
                remaining = 0;
                return (unavailable("scan_budget_exceeded"), None);
            }
            remaining -= raw_text.len();
            let (safe_text, _) = core.redactor.redact_counted(
                crate::redact::text_kind_for_path(&resolved.path), &raw_text,
            );
            let sha256 = crate::read_output::sha256_hex(safe_text.as_bytes());
            let unchanged = file.known_sha256.as_ref()
                .is_some_and(|known| known.eq_ignore_ascii_case(&sha256));
            let mut entry = json!({
                "index": index,
                "path": resolved.display_path,
                "status": if unchanged { "unchanged" } else { "changed" },
                "sha256": sha256,
                "bytes": safe_text.len(),
                "line_count": safe_text.lines().count(),
                "text_included": false
            });
            if unchanged {
                return (entry, None);
            }
            entry["text_omitted_reason"] = json!(if include_text {
                "response_budget"
            } else {
                "not_requested"
            });
            // No partial text: a client may only cache a full matching snapshot.
            let candidate = if include_text && safe_text.len() <= budget {
                Some(safe_text)
            } else {
                None
            };
            (entry, candidate)
        })();
        entries.push(entry);
        candidates.push(candidate);
    }
    let mut result = json!({
        "fingerprint": "sha256_redacted_utf8",
        "files": entries,
        "reuse_hint": "Reuse cached full snapshots on unchanged. For omitted text, use targeted batch_read; do not treat this fingerprint as a raw file hash."
    });
    if result.to_string().len() > budget {
        return Err("context_delta metadata exceeds response budget; use fewer files or a larger budget".into());
    }
    for (index, candidate) in candidates.into_iter().enumerate() {
        if cancel.is_cancelled() {
            return Err("context_delta cancelled".into());
        }
        if let Some(text) = candidate {
            let previous = result["files"][index].clone();
            let entry = &mut result["files"][index];
            entry["text_included"] = json!(true);
            entry["text"] = json!(text);
            if let Some(object) = entry.as_object_mut() {
                object.remove("text_omitted_reason");
            }
            if result.to_string().len() > budget {
                result["files"][index] = previous;
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn setup() -> (tempfile::TempDir, AgentTools) {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("root");
        fs::create_dir(&root).unwrap();
        let allowlist = directory.path().join("allowlist.toml");
        fs::write(&allowlist, include_str!("../../allowlist.toml")).unwrap();
        let core = AgentTools::new(&root, allowlist).unwrap();
        (directory, core)
    }

    fn request(path: &str, previous: Option<String>, max_bytes: Option<usize>) -> ContextDeltaArgs {
        ContextDeltaArgs {
            files: vec![ContextDeltaFile { path: path.into(), known_sha256: previous }],
            include_text: None,
            max_bytes,
        }
    }

    #[tokio::test]
    async fn context_delta_reuses_full_fingerprint_and_detects_changes() {
        let (directory, core) = setup();
        let path = directory.path().join("root").join("note.txt");
        fs::write(&path, "first version\n").unwrap();
        let cancel = CancellationToken::new();
        let first = delta(&core, request("note.txt", None, None), &cancel).await.unwrap();
        assert_eq!(first["files"][0]["status"], "changed");
        assert_eq!(first["files"][0]["text"], "first version\n");
        let fingerprint = first["files"][0]["sha256"].as_str().unwrap().to_owned();
        assert_eq!(fingerprint.len(), 64);
        let second = delta(
            &core, request("note.txt", Some(fingerprint.clone()), None), &cancel,
        ).await.unwrap();
        assert_eq!(second["files"][0]["status"], "unchanged");
        assert!(second["files"][0].get("text").is_none());
        fs::write(&path, "second version\n").unwrap();
        let third = delta(
            &core, request("note.txt", Some(fingerprint), None), &cancel,
        ).await.unwrap();
        assert_eq!(third["files"][0]["status"], "changed");
        assert_eq!(third["files"][0]["text"], "second version\n");
    }

    #[tokio::test]
    async fn context_delta_never_returns_partial_text_or_sensitive_paths() {
        let (directory, core) = setup();
        let root = directory.path().join("root");
        fs::write(root.join("large.txt"), "a".repeat(10000)).unwrap();
        fs::write(root.join(".env"), "SECRET=hidden").unwrap();
        fs::write(directory.path().join("outside.txt"), "outside").unwrap();
        let cancel = CancellationToken::new();
        let result = delta(&core, request("large.txt", None, Some(1024)), &cancel)
            .await.unwrap();
        assert!(result.to_string().len() <= 1024);
        assert_eq!(result["files"][0]["status"], "changed");
        assert_eq!(result["files"][0]["text_omitted_reason"], "response_budget");
        assert!(result["files"][0].get("text").is_none());
        for path in [".env", "../outside.txt"] {
            let result = delta(&core, request(path, None, None), &cancel).await.unwrap();
            assert_eq!(result["files"][0]["status"], "unavailable");
            assert!(result["files"][0].get("sha256").is_none());
            assert!(result["files"][0].get("path").is_none());
        }
    }

    #[tokio::test]
    async fn context_delta_refuses_invalid_fingerprints_and_cancellation() {
        let (_directory, core) = setup();
        let cancel = CancellationToken::new();
        assert!(delta(
            &core, request("note.txt", Some("short".into()), None), &cancel,
        ).await.is_err());
        cancel.cancel();
        assert!(delta(&core, request("note.txt", None, None), &cancel).await.is_err());
    }
}
