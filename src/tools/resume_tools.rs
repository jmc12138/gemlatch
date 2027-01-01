use std::time::Duration;

use rmcp::model::CallToolRequestParams;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::ToolOutput;
use crate::local_http::post_json;
use crate::local_request::RequestRole;
use crate::runtime_state::validate_batch_id;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BatchResumeArgs {
    #[doc = " Exact existing paused batch ID (local-host origin only)."]
    pub batch_id: String,
    #[doc = " Defaults to true. Preview eligibility without launching a scheduler."]
    pub dry_run: Option<bool>,
    #[doc = " Revision returned by the dry run; required for actual resume."]
    pub expected_revision: Option<u64>,
    #[doc = " State token returned by the dry run; required for actual resume."]
    pub expected_state_token: Option<String>,
    #[doc = " Set only after reviewing and resolving the original human/approval blocker."]
    pub blocker_resolved: Option<bool>,
}

fn failure(message: impl std::fmt::Display) -> ToolOutput {
    ToolOutput::json(json!({"error": message.to_string()}).to_string())
}

pub(super) async fn call(
    port: Option<u16>,
    role: RequestRole,
    request: CallToolRequestParams,
    cancel: CancellationToken,
) -> ToolOutput {
    if role != RequestRole::LocalHost {
        return failure("batch_resume is available only to the verified local host");
    }
    let Some(port) = port else {
        return failure("batch_resume requires a local gateway");
    };
    let args: BatchResumeArgs = match super::arguments(request.arguments) {
        Ok(args) => args,
        Err(error) => return failure(error.message),
    };
    if let Err(error) = validate_batch_id(&args.batch_id) {
        return failure(error);
    }
    let body = json!({
        "dry_run": args.dry_run,
        "expected_revision": args.expected_revision,
        "expected_state_token": args.expected_state_token,
        "blocker_resolved": args.blocker_resolved
    });
    let route = format!("/local/batches/{}/resume", args.batch_id);
    tokio::select! {
        _ = cancel.cancelled() => failure("resume request cancelled; check batch_status before retrying"),
        result = post_json::<Value>(port, &route, &body, Duration::from_secs(10)) => match result {
            Ok(value) => ToolOutput::json(value.to_string()),
            Err(error) => failure(error),
        }
    }
}
