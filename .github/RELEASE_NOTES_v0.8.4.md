# GemLatch v0.8.4

## 简体中文

本次更新针对已部署自动点击 Allow 插件/CDP 助手的环境，从底层源码解决了审批卡误触发 `exit 4 (needs_human)` 的问题：

- **新增 `--ignore-approval-cards` 全链路开关**：支持在网关启动参数、`allowlist.toml`（`ignore_approval_cards = true`）、环境变量 `GEMLATCH_IGNORE_APPROVAL_CARDS=1`、`delegate` / `delegate-batch` CLI、批次清单以及 `dispatch-delegate.ps1` / `.sh` 中开启。网关开启后通过 `/health` 与后台批次调度器自动透传，不再因 Allow/Deny 卡片提前退出或覆盖已完成任务；同时保留登录、人机验证与限频检测。
- **修复历史轮次残留审批卡误报**：`hasVisibleApprovalCard` 在多轮对话（`--continue`）中自动忽略旧 `model-response` 节点中的残留审批卡。

## English

- **Opt-in `--ignore-approval-cards` flag & gateway propagation**: Disables premature `exit 4 (needs_human)` exits on Allow/Deny approval cards when an external auto-allow plugin or CDP helper handles approvals. Configurable via gateway `--ignore-approval-cards`, `allowlist.toml` (`ignore_approval_cards = true`), `GEMLATCH_IGNORE_APPROVAL_CARDS=1`, CLI flags, and batch manifests, with automatic propagation through `/health` and managed batch schedulers. Login, CAPTCHA, and rate-limit guards remain unchanged.
- **Stale-turn approval card filter**: Ignores residual approval cards inside earlier `model-response` turns during multi-turn `--continue` sessions.
