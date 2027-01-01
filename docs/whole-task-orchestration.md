# Managed whole-task orchestration

The Rust gateway is the sole durable Job coordinator. New jobs use dispatch policy 1; legacy persisted jobs retain their original prompts and semantics.

- One complete independently useful deliverable per worker Task. Keep all internal research, implementation, testing, correction and export in that Task. Split only where ownership and outputs are independent; preserve the user's full request and shared requirements.
- Lead plans and conducts independent review in one dedicated conversation. Four worker conversations execute concurrently; the queue may hold up to twelve ready independent units and fills free slots without a wave barrier.
- Fixed conversation roles are opt-in through GEMLATCH_FIXED_CHAT_LANES_FILE. Configure one Lead and four workers, use existing normal idle pages only, preserve verified receipts and stop on login, verification, rate-limit or ambiguous sends. Never turn an uncertain send into a retry.
- Workers use MCP directly in scoped staging workspaces. Directory inputs are bounded and sensitive/cache subtrees excluded; outputs remain precisely declared, conflict-checked and checksum-verified. Individual task timeout defaults to 7200 seconds, maximum 43200 seconds.
- The gateway validates independent reviews and runs corrections before declaring completion. Candidate artifacts are currently checksum-published before independent semantic review; published does not mean accepted. A final audit and expected-output checks gate completed status. Review revisions use the latest worker report.
- Malformed structured reports can use GLM format normalization only if the original typed field associations can independently be verified. Unverifiable scopes, verdicts, or task identities pause safely.
- Resume requires exact persisted state; possible admission without a checkpoint is ambiguous and does not authorize resubmission.

Operator: use job_submit, job_status, job_wait, job_result, job_cancel, job_health and job_list. Use authorized correction/resume only after inspecting the current durable state. A cancelled campaign stays cancelled.