# Explicit isolated-wave correction

Ordinary job_resume remains fail-closed for sent failures, human blockers and ambiguous send states.

job_repair is an operator-authorized alternative for a terminal partial isolated write wave with exactly one known failed sent item. It requires a dry-run, exact current Job revision, exact original batch state token, failed item ID, and explicit correction instruction. The original failed full report is hashed and retained; successful siblings must have verified commits against the same snapshot and no retained worktrees or uncertain state. No active workers or other batches may exist.

The gateway collects and publishes only the original successful commits using their original write fences and preimage hashes. It then creates a new task ID and correction stage, freshly snapshots the same allowed inputs/outputs, and submits that independent corrective work. It never replays the original failed prompt, nor reissues the successful siblings. The original wave's independent reviewer checks both salvaged and corrected outputs before proceeding.

A recorded correction is durable and idempotent. Normal resume may continue it only if the original partial checkpoint and failed report still match their recorded tokens. Further failure or a human action stops and remains visible for operator review.