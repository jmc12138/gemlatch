# Native Rust Managed Lead / Campaign MCP

The default host-facing Managed Lead implementation now runs in the existing
Rust GemLatch gateway. No Python runtime, controller, extra service, or browser
is needed. The older worker and manual batch APIs remain available for explicit
operator workflows when a Managed Lead job is not holding the gateway.

## Configure the host

Use the installed GemLatch executable as a stdio MCP transport:

    {
      "mcpServers": {
        "gemlatch": {
          "type": "stdio",
          "command": "D:\\tools\\gemlatch\\gemlatch.exe",
          "args": ["job-mcp", "--port", "3006"]
        }
      }
    }

The stdio command is a stateless Rust transport to the gateway's loopback-only
/local/jobs/mcp route. It has no private scheduler or persistence. A remote
authorized host can use SSH stdio to this same executable on the gateway host;
do not expose the loopback route through a public proxy.

The new install-rule default mode is managed-lead. Existing explicitly
configured Codex transports are preserved; migrate those deliberately. The
hybrid, always-on and skill modes are retained as explicit legacy/manual modes.

## Native API

- job_submit: original prompt, workspace, stable idempotency_key, max_parallel
  (1..4), max_rounds (1..128), task_timeout_sec (60..7200), optional exact
  expected_outputs. Returns j_ job ID and revision immediately.
- job_list: bounded list of jobs; historical Python job receipts are read-only.
- job_health: read-only gateway/engine/active-work health.
- job_status: compact revision, campaign round, wave and child progress.
- job_wait: event-driven wait for revision change or terminal status, up to 90 s.
- job_result: verified artifact hashes, round history, final review and report
  handles.
- job_cancel: cancels even a paused job; only confirms cancelled after verifying
  the known child stopped. Queued, never-submitted jobs cancel immediately.
- job_resume: dry_run by default, then expected_revision for explicit resume.
  A completed child is never replayed. Only provably unsent child items can
  be submitted in a fresh attempt; completed items are preserved. Human,
  approval, quota or ambiguous send blockers are not silently retried.

Job state, child batch checkpoints and reports use the same gateway runtime
directory. Former Python completed jobs are preserved as historical receipts;
no legacy job is silently resumed. Closing the thin host does not stop the
gateway campaign.

## Campaign and staging

Gemini Lead repeatedly plans the next bounded round (up to 12 coarse tasks);
after each group it independently reviews each task's actual outputs, with
at most two scoped repairs. It plans another round if work remains, within
the operator's campaign round budget. A separate final campaign review and
artifact validation gate completion.

Planner output is durable structured data, not the host prompt budget. The per-round plan limit is 256 KiB; invalid or oversized planning responses trigger up to two bounded read-only replans with compact rounds. Full child reports are stored in the existing report store and rehydrated for recovery; Job state retains compact report previews. Native admission opts into the existing adaptive concurrency mechanism where supported.

Every write wave copies only declared exact read paths and pre-existing
output preimages into a fresh private Git snapshot under the requested
workspace's .mcp-trash/managed-lead-staging. Parallel workers use independent
Git worktrees for disjoint write paths; the user's original repository need
not exist or be clean. Validated output commits must match the stage base and
write fence. Native publication verifies file hashes and the original file
preimage, refuses concurrent edits, and can reconcile an interrupted partial
publication without replaying completed child work. User repositories are
never reset, staged, or committed by the controller. Staging is retained for
recovery. Existing gateway patch/report size limits still apply; a very large
binary delivery can be handled by a separate single staged rendering task.

Full shell access is a separate operator option. An unrestricted OS shell is
not a filesystem sandbox; the staging write fence and publication check only
validate the files that GemLatch delivers. Native approval, cooldown and
CAPTCHA decisions are not bypassed. PDF outputs must have a PDF signature and
EOF and pass a bounded local pdfinfo parser check; a missing parser pauses the
job rather than certifying a file by extension alone. Coverage and semantic
correctness still require independent review.

The default accepted root is the configured workspace. An operator may set
additional explicit roots in the existing .runtime/managed-lead-settings.json:

    {"allowed_workspace_roots":["D:\\work"]}

Only the idle gateway may switch into an authorized project/stage. External
legacy batch submissions and workspace switches are rejected while a native
Job owns it. A completed job restores the previous workspace if safe; paused
or concurrently active work is preserved.

## Test

    cargo test --locked --bin gemlatch jobs::
    cargo test --locked --bin gemlatch --lib

The tests cover event-driven multi-round campaigns, exact-path validation,
idempotent queued cancellation, non-replay of ambiguous children, independent
parallel staged commit publication from a dirty project, subsequent waves,
preimage conflict/recovery and invalid-PDF rejection.
