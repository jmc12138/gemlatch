# Managed Gemini Lead Job MCP

This is the default thin-host mode for a GLM/Claude/OpenCode client. Unlike the
interactive, separately authenticated Web Lead app, the managed Lead uses the
existing GemLatch task bus and worker MCP endpoint to plan, dispatch, inspect
and review automatically. It does not need another Gemini app, browser, HTTP
gateway, or API token; the existing **one** local gateway and its existing
CDP/worker permissions are reused. The gateway's manual WebLead endpoint
remains a separate optional feature.

## Install and use

Python 3.10+ (standard library only). Copy scripts/gemlatch_job.py to the
GemLatch installation's scripts directory. Start the existing gateway in
delegate mode. Register the following **stdio** MCP server on the host:

    {
      "mcpServers": {
        "gemlatch": {
          "type": "stdio",
          "command": "python",
          "args": ["D:\\tools\\gemlatch\\scripts\\gemlatch_job.py", "mcp"]
        }
      }
    }

For a remote host that is authorized to SSH to JU, use an SSH stdio transport
with the JU Python path and script as the command. The adapter must execute
on the gateway host; it never exposes the loopback management paths through
a public tunnel.

The host's only default work entry point is job_submit:
- prompt: original user request, unchanged (1..24 KiB)
- workspace: explicit project directory; omit only when the gateway is idle
  and its existing configured workspace is intended
- idempotency_key: stable unique request identifier (use the same value if
  the tool answer is lost; a fresh key is needed for an intentional new job)
- max_parallel: 1..4, default 4

The response is an immediate job ID. The detached Job runner persists its
control state in the installation's .runtime/3006/jobs directory and
continues after the host disconnects. job_status / job_wait / job_result
expose status and report/artifact handles; job_cancel targets the exact Job.
A host does not have to poll or forward worker results for the job to advance.

## Lifecycle and safety

1. Gemini Lead independently inspects the project and returns a validated
   JSON DAG of up to 12 coarse tasks, exact relative write paths, dependencies
   and acceptance notes. Model output is data, not an arbitrary command.
2. A background controller dispatches ready tasks through the existing
   idempotent batch API. Up to four independent workers run together. Parallel
   writes require a clean Git project and isolated worktrees; otherwise writers
   execute sequentially. The controller verifies delivery commit ancestry,
   exact file paths, artifact status, and patch applicability before applying
   combined patches to the clean project without committing.
3. A fresh Gemini Reviewer reads the actual files, original input and
   requirements, and returns pass / revise / blocked. The controller can
   run up to two bounded repairs within the originally planned file scope.
   A successful job independently checks that every expected output exists and
   records its SHA-256.
4. A failed, paused, ambiguous, blocked or approval-required batch is not
   blindly replayed. The gateway's existing permissions, native confirmation,
   cooldowns and tab ownership rules still apply. No shell execution or
   unrestricted filesystem permission is enabled.
5. Existing nonterminal Jobs can be recovered using "python gemlatch_job.py
   recover" after gateway restart. The stable batch receipt prevents duplicate
   submissions; paused/cancelled/completed Jobs are not auto-restarted.
   An interrupted merge pauses instead of risking a duplicate mutation.

By default the adapter accepts the current gateway workspace. An operator can
allow explicit projects under known directory roots with a local
.runtime/managed-lead-settings.json file, for example:

    {"allowed_workspace_roots":["D:\\work"]}

The controller may then temporarily switch the shared gateway using the
existing atomic idle-only workspace endpoint; it records and restores the
previous root only if no other work is active. It never grants unrestricted
access or changes the gateway during another active batch. An intentionally
selected different, non-allowlisted project requires the operator's normal
workspace configuration step.

## Test

    python -m unittest discover -s scripts -p test_gemlatch_job.py -v

A production smoke test should submit a synthetic task from the configured
small model, disconnect it, wait for Gemini's independent review, and inspect
the artifacts. Do not use a private real project for a smoke test.
