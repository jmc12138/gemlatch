#![doc = " Bounded host-only observation; never return raw task or report records."]
use std::{collections::{BTreeMap, BTreeSet}, time::Duration};
use futures_util::stream::{self, StreamExt};
use rmcp::model::CallToolRequestParams;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use crate::{local_http::{LocalHttpError, get_json}, metrics::{BatchMetrics, TaskMetrics}, runtime_state::{validate_batch_id, validate_task_id}};
use super::ToolOutput;

const TIMEOUT: Duration = Duration::from_secs(2);
const REPORT_LIMIT: usize = 24;
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct TaskStatusArgs {
    #[doc = " Optional task ID; omit to inspect active tasks, or latest when idle."]
    task_id: Option<String>,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct HealthCheckArgs {
    #[doc = " Local Chrome DevTools port; defaults to 9222."]
    cdp_port: Option<u16>,
    #[doc = " Explicitly test authenticated initialization over the operator-configured HTTPS public endpoint. No URL overrides."]
    public_probe: Option<bool>,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct UsageDiagnosticsArgs {
    #[doc = " Optional persisted batch ID."]
    batch_id: Option<String>,
    #[doc = " Recent batch limit, 1..=20, default 10."]
    limit: Option<usize>,
}

fn error(message: &str) -> Value { json!({"ok":false,"error":message}) }
fn http_error(err: &LocalHttpError) -> &'static str {
    match err {
        LocalHttpError::Timeout(_) => "timeout",
        LocalHttpError::HttpStatus { status:404,.. } => "not_found",
        LocalHttpError::HttpStatus { status:403,.. } => "unavailable_or_disabled",
        LocalHttpError::ResourceLimit { .. } => "response_budget_exceeded",
        LocalHttpError::Io(_) => "connection_error",
        _ => "unexpected_response",
    }
}
async fn local(port:u16,path:&str) -> Result<Value,&'static str> {
    get_json(port,path,TIMEOUT).await.map_err(|e| http_error(&e))
}
pub(super) async fn call(port:Option<u16>,request:CallToolRequestParams,cancel:CancellationToken)->ToolOutput {
    let Some(port)=port else {return ToolOutput::json(error("local gateway not configured").to_string());};
    let run=async {
        match request.name.as_ref() {
            "task_status" => match super::arguments::<TaskStatusArgs>(request.arguments) {
                Ok(args)=>task_status(port,args).await, Err(_)=>error("invalid arguments")
            },
            "health_check" => match super::arguments::<HealthCheckArgs>(request.arguments) {
                Ok(args)=>health_check(port,args).await, Err(_)=>error("invalid arguments")
            },
            "usage_diagnostics" => match super::arguments::<UsageDiagnosticsArgs>(request.arguments) {
                Ok(args)=>usage_diagnostics(port,args).await, Err(_)=>error("invalid arguments")
            },
            _=>error("unknown observability tool"),
        }
    };
    let result=tokio::select! {
        biased;
        _=cancel.cancelled()=>error("cancelled"),
        result=tokio::time::timeout(Duration::from_secs(12),run)=>result.unwrap_or_else(|_|error("observability deadline exceeded")),
    };
    ToolOutput::json(result.to_string())
}

fn status_name(v:&Value)->&'static str {
    match v.as_str(){
        Some("pending")=>"pending", Some("claimed")=>"claimed", Some("running")=>"running",
        Some("completed")=>"completed", Some("failed")=>"failed", Some("needs_input")=>"needs_input",
        Some("completed_unreported")=>"completed_unreported",Some("needs_human")=>"needs_human",
        Some("cancelled")=>"cancelled",Some("timed_out")=>"timed_out",Some("rate_limited")=>"rate_limited",
        Some("preparing")=>"preparing",Some("sending")=>"sending",Some("sent")=>"sent",
        Some("queued")=>"queued",Some("paused")=>"paused",Some("skipped")=>"skipped",Some("succeeded")=>"succeeded",
        _=>"unknown",
    }
}
fn task_view(record:&Value)->Value {
    let task=&record["task"];let hb=&record["mcp_heartbeat"];
    let state=status_name(&task["status"]);
    let calls=hb["in_flight_calls"].as_u64();
    let stage=match state{
        "pending"=>"awaiting_claim",
        "claimed"|"running" if hb["acceptance_in_flight"].as_u64().unwrap_or(0)>0=>"acceptance",
        "claimed"|"running" if calls.unwrap_or(0)>0=>"mcp_tool_active",
        "claimed"|"running"=>"worker_active_or_waiting",
        _=>state,
    };
    json!({"task_id":task["task_id"].as_str().filter(|s|validate_task_id(s).is_ok()),
        "batch_id":task["batch_id"].as_str().filter(|s|validate_batch_id(s).is_ok()),
        "batch_index":task["batch_index"].as_u64(),"state":state,"stage":stage,
        "stage_source":"task_bus_and_mcp_heartbeat",
        "created_at":task["created_at"].as_str(),"claimed_at":task["claimed_at"].as_str(),
        "updated_at":task["updated_at"].as_str(),"completed_at":task["completed_at"].as_str(),
        "acceptance_attempts":task["acceptance_attempts"].as_u64(),
        "heartbeat":{"last_activity_at":hb["last_activity_at"].as_str(),"in_flight_calls":calls,
        "completed_calls":hb["completed_calls"].as_u64(),"total_calls_for_task":hb["total_calls_for_task"].as_u64(),
        "acceptance_in_flight":hb["acceptance_in_flight"].as_u64(),"total_tool_duration_ms":hb["total_tool_duration_ms"].as_u64()}
    })
}
async fn task_status(port:u16,args:TaskStatusArgs)->Value {
    if let Some(id)=args.task_id{
        if validate_task_id(&id).is_err(){return error("invalid task_id");}
        return match local(port,&format!("/local/tasks/{id}")).await{
            Ok(record)=>json!({"ok":true,"task":task_view(&record)}),Err(e)=>error(e),
        };
    }
    let listing=match local(port,"/local/tasks").await{Ok(v)=>v,Err(e)=>return error(e)};
    let ids:Vec<_>=listing["active_task_ids"].as_array().into_iter().flatten().filter_map(Value::as_str)
        .filter(|id|validate_task_id(id).is_ok()).map(str::to_owned).collect();
    let count=ids.len();
    if count==0{
        return json!({"ok":true,"active_task_count":0,"latest":if listing["latest"]["task"].is_object(){task_view(&listing["latest"])}else{Value::Null}});
    }
    let tasks:Vec<_>=stream::iter(ids.into_iter().take(8)).map(|id: String|async move{
        match local(port,&format!("/local/tasks/{id}")).await{
            Ok(record)=>task_view(&record),Err(e)=>json!({"task_id":id,"state":"unavailable","error":e}),
        }
    }).buffered(4).collect().await;
    json!({"ok":true,"active_task_count":count,"truncated":count>tasks.len(),"tasks":tasks})
}

fn slots(h:&Value)->Value{
    let ids=h["active_task_ids"].as_array();
    let leases=h["active_leases"].as_array();
    let union=match(ids,leases){
        (Some(ids),Some(leases)) if h.get("lease_error").is_some_and(Value::is_null)=>{
            let mut occupied=BTreeSet::new();
            for id in ids.iter().filter_map(Value::as_str){occupied.insert(id);}
            for id in leases.iter().filter_map(|v|v["task_id"].as_str()){occupied.insert(id);}
            Some(occupied.len())
        },_=>None,
    };
    let max=h["max_global_workers"].as_u64();
    json!({"max_global_workers":max,"active_tasks":ids.map(Vec::len),"active_leases":leases.map(Vec::len),
        "distinct_active_tasks_or_leases":union,"estimated_free_slots":max.zip(union).map(|(m,n)|m.saturating_sub(n as u64)),
        "lease_check_ok":h.get("lease_error").is_some_and(Value::is_null),
        "global_in_flight_calls":h["in_flight_calls"].as_u64(),
        "note":"Observed task/lease estimate only, not a scheduler reservation or provider quota."})
}
fn gemini_page_url(url:&str)->bool {
    url=="https://gemini.google.com"||url.starts_with("https://gemini.google.com/")||
        url.starts_with("https://gemini.google.com?")||url.starts_with("https://gemini.google.com#")
}
fn valid_public_origin(value: &str) -> bool {
    let Some(host_port) = value.strip_prefix("https://") else { return false; };
    let (host, port) = host_port.split_once(':').map_or((host_port, None), |(h,p)| (h, Some(p)));
    !host.is_empty() && host.len()<=253 && host.contains('.') && !host.contains("..")
        && host.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b,b'.'|b'-'))
        && port.is_none_or(|p| p.parse::<u16>().is_ok_and(|n| n>0))
}

#[doc = " A credential is used only for its existing, operator-configured public route."]
#[doc = " No arbitrary URL arguments, redirects, insecure TLS, or secret logging."]
async fn configured_public_probe() -> Value {
    use tokio::io::AsyncWriteExt;
    use std::process::Stdio;
    let Ok(origin) = std::env::var("GEMLATCH_PUBLIC_ORIGIN") else {
        return json!({"status":"not_configured","reason":"Set the operator-owned GEMLATCH_PUBLIC_ORIGIN on gateway startup."});
    };
    let origin=origin.trim_end_matches('/');
    if !valid_public_origin(origin) { return json!({"status":"invalid_config"}); }
    let Ok(exe)=std::env::current_exe() else { return json!({"status":"not_configured"}); };
    let Some(dir)=exe.parent().map(|p|p.join(".runtime")) else { return json!({"status":"not_configured"}); };
    let (Ok(key),Ok(saved))=(std::fs::read_to_string(dir.join("secret.key")),std::fs::read_to_string(dir.join("current-mcp-url.txt"))) else { return json!({"status":"not_configured"}); };
    let key=key.trim();
    if key.len()!=43 || !key.bytes().all(|b|b.is_ascii_alphanumeric()||matches!(b,b'_'|b'-')) {return json!({"status":"invalid_config"});}
    let endpoint=format!("{origin}/mcp/{key}");
    if saved.trim()!=endpoint {return json!({"status":"config_mismatch"});}
    let payload=json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"gemlatch-health","version":"1.0"}}}).to_string();
    let payload=payload.replace('\\',"\\\\").replace('"',"\\\"");
    let config=format!("url = \"{endpoint}\"\nrequest = \"POST\"\nheader = \"Content-Type: application/json\"\nheader = \"Accept: application/json, text/event-stream\"\nheader = \"MCP-Protocol-Version: 2025-11-25\"\ndata-binary = \"{payload}\"\n");
    let command=if cfg!(windows){"curl.exe"}else{"curl"};
    let mut cmd=tokio::process::Command::new(command);
    cmd.args(["--disable","--config","-","--silent","--fail","--connect-timeout","4","--max-time","8","--max-filesize","65536","--proto","=https","--max-redirs","0"])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true);
    #[cfg(windows)] { cmd.creation_flags(0x08000000); }
    let Ok(mut child)=cmd.spawn() else { return json!({"status":"probe_unavailable"}); };
    let Some(mut input)=child.stdin.take() else {return json!({"status":"probe_unavailable"});};
    if input.write_all(config.as_bytes()).await.is_err() {return json!({"status":"probe_failed"});}
    drop(input);
    match tokio::time::timeout(Duration::from_secs(9),child.wait_with_output()).await {
        Ok(Ok(output)) if output.status.success() && output.stdout.len()<=65536 => {
            let ok=serde_json::from_slice::<Value>(&output.stdout).ok().is_some_and(|v|v["result"]["protocolVersion"].as_str()==Some("2025-11-25"));
            json!({"status":if ok{"verified"}else{"unexpected_response"},"authenticated_initialize":ok})
        },
        Ok(Ok(output))=>json!({"status":"probe_failed","curl_exit_code":output.status.code()}),
        _=>json!({"status":"probe_timeout_or_unavailable"}),
    }
}

async fn health_check(port:u16,args:HealthCheckArgs)->Value{
    let cdp_port=args.cdp_port.unwrap_or_else(crate::delegate::default_cdp_port);
    if cdp_port==0{return error("invalid cdp_port");}
    let public_requested=args.public_probe.unwrap_or(false);
    let public=async {if public_requested{configured_public_probe().await}else{json!({"status":"not_tested","reason":"Set public_probe=true for an authenticated HTTPS initialize check."})}};
    let (gateway,cdp,task_listing,mut public_route)=tokio::join!(local(port,"/health"),
        get_json::<Vec<crate::cdp::CdpTarget>>(cdp_port,"/json/list",TIMEOUT), local(port,"/local/tasks"), public);
    let callback = match task_listing {
        Ok(list) => {
            let hb=&list["latest"]["mcp_heartbeat"];
            let calls=hb["completed_calls"].as_u64().unwrap_or(0);
            json!({"observed":calls>0,"last_activity_at":hb["last_activity_at"].as_str(),"completed_calls":calls})
        }
        Err(_) => json!({"observed":null,"reason":"local task state unavailable"}),
    };
    let (gateway_ok,gateway_view,workers)=match gateway{
        Ok(h)=>{
            let ok=h["status"].as_str()==Some("ok");
            (ok,json!({"status":if ok{"ok"}else{"unexpected_response"},
                "delegation_enabled":h["delegate"].as_bool(),"web_lead_enabled":h["web_lead"].as_bool(),
                "legacy_lease_active":h["legacy_lease_active"].as_bool(),"registered_tools":h["tools"].as_u64()}),slots(&h))
        },Err(e)=>(false,json!({"status":e}),Value::Null),
    };
    let (cdp_ok,cdp_view)=match cdp{
        Ok(targets)=>{
            let pages=targets.iter().filter(|t|t.target_type=="page");
            let gemini=pages.clone().filter(|t|gemini_page_url(&t.url)).count();
            (true,json!({"status":"reachable","page_count":pages.count(),"gemini_page_count":gemini,
                "port":cdp_port,"note":"Discovery only; does not check login, model readiness or provider quota."}))
        },Err(e)=>(false,json!({"status":http_error(&e),"port":cdp_port})),
    };
    public_route["recent_worker_callback"]=callback;
    let public_ok=!public_requested || public_route["status"].as_str()==Some("verified");
    json!({"ok":gateway_ok&&cdp_ok&&public_ok,"gateway":gateway_view,"chrome_cdp":cdp_view,"worker_slots":workers,"public_route":public_route})
}

#[derive(Default)]
struct Usage {
    metrics:BatchMetrics,items:usize,checkpoint_metrics:usize,report_metrics:usize,
    statuses:BTreeMap<&'static str,usize>, successes:usize,failures:usize,no_exit_code:usize,
    report_candidates:BTreeSet<String>,duration_sum:u64,duration_count:usize,
}
fn read_metrics(value:&Value)->Option<TaskMetrics>{
    if !value.is_object(){return None;}
    serde_json::from_value::<TaskMetrics>(value.clone()).ok().filter(|m|!m.is_zero())
}
impl Usage{
    fn add_batch(&mut self,checkpoint:&Value){
        let Some(items)=checkpoint["items"].as_array()else{return;};
        for item in items{
            self.items+=1;
            *self.statuses.entry(status_name(&item["status"])).or_default()+=1;
            match item["exit_code"].as_i64(){Some(0)=>self.successes+=1,Some(_)=>self.failures+=1,None=>self.no_exit_code+=1}
            if let Some(d)=item["duration_ms"].as_u64().filter(|n|*n>0){
                self.duration_sum=self.duration_sum.saturating_add(d);self.duration_count+=1;
            }
            if let Some(metrics)=read_metrics(&item["metrics"]){
                self.metrics.add(&metrics);self.checkpoint_metrics+=1;
            }else if item["exit_code"].as_i64().is_some(){
                if let Some(id)=item["task_id"].as_str().filter(|s|validate_task_id(s).is_ok()){
                    self.report_candidates.insert(id.to_owned());
                }
            }
        }
    }
}

async fn usage_diagnostics(port:u16,args:UsageDiagnosticsArgs)->Value{
    let limit=args.limit.unwrap_or(10);
    if !(1..=20).contains(&limit){return error("limit must be between 1 and 20");}
    let ids:Vec<String>=match args.batch_id{
        Some(id) if validate_batch_id(&id).is_ok()=>vec![id],
        Some(_)=>return error("invalid batch_id"),
        None=>{
            let listing=match local(port,"/local/batches?summary=true").await{Ok(v)=>v,Err(e)=>return error(e)};
            let Some(records)=listing.as_array()else{return error("unexpected batch list response");};
            let mut records:Vec<_>=records.iter().filter_map(|v|{
                let id=v["batch_id"].as_str()?;
                if validate_batch_id(id).is_err(){return None;}
                Some((v["updated_at"].as_str().unwrap_or(""),id))
            }).collect();
            records.sort_unstable_by(|a,b|b.cmp(a));
            records.into_iter().take(limit).map(|(_,id)|id.to_owned()).collect()
        }
    };
    let mut usage=Usage::default();
    let mut loaded=0usize;
    let mut failed=0usize;
    let requested_batches=ids.len();
    let mut checkpoints=stream::iter(ids.into_iter()).map(|id: String|async move{
        local(port,&format!("/local/batches/{id}?progress=true")).await
    }).buffered(8);
    while let Some(record)=checkpoints.next().await{
        match record{
            Ok(v) if v["items"].is_array()=>{usage.add_batch(&v);loaded+=1;},
            _=>failed+=1,
        }
    }
    let candidates=usage.report_candidates.len();
    let report_ids:Vec<String>=usage.report_candidates.iter().take(REPORT_LIMIT).cloned().collect();
    let mut reports=stream::iter(report_ids.into_iter()).map(|id: String|async move{
        local(port,&format!("/local/tasks/{id}")).await
    }).buffered(8);
    let mut checked=0usize;
    while let Some(record)=reports.next().await{
        checked+=1;
        if let Ok(record)=record{
            if let Some(metrics)=read_metrics(&record["delegate_report"]["metrics"]){
                usage.metrics.add(&metrics);usage.report_metrics+=1;
            }
        }
    }
    drop(reports);
    json!({"ok":failed==0,"source":"persisted_batch_checkpoints_and_delegate_reports",
        "requested_batches":requested_batches,"loaded_batches":loaded,"unavailable_batches":failed,"items":usage.items,
        "by_status":usage.statuses,"exit_codes":{"zero":usage.successes,"nonzero":usage.failures,"missing":usage.no_exit_code},
        "coverage":{"checkpoint_metrics":usage.checkpoint_metrics,"report_metrics":usage.report_metrics,
            "report_candidates":candidates,"report_lookups":checked,"report_lookup_limit":REPORT_LIMIT},
        "average_observed_item_duration_ms":if usage.duration_count>0{Some(usage.duration_sum/usage.duration_count as u64)}else{None},
        "observed_duration_items":usage.duration_count,
        "aggregated_metrics":if usage.checkpoint_metrics+usage.report_metrics>0{serde_json::to_value(usage.metrics).unwrap_or(Value::Null)}else{Value::Null},
        "provider_quota":{"status":"unknown","remaining":null},
        "notes":["Batch selection is bounded; archived or unavailable records may be excluded.",
            "Metrics are local measured spans and counts, not tokens or model inference time. Task spans may overlap; wall_total_ms is not measured by this aggregation.",
            "Legacy zero counters may mean missing data. A rate-limit event is an observation, not a remaining-quota estimate."]})
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn public_origin_does_not_accept_paths_or_credentials(){
        assert!(valid_public_origin("https://mcp.example.com"));
        assert!(!valid_public_origin("http://mcp.example.com"));
        assert!(!valid_public_origin("https://mcp.example.com/path"));
        assert!(!valid_public_origin("https://mcp.example.com@other.invalid"));
        assert!(!valid_public_origin("https://mcp.example.com\nurl=evil"));
    }
    #[test]
    fn task_view_keeps_only_safe_fields(){
        let input=json!({"task":{"task_id":"t_ab","status":"running","prompt":"secret-prompt","nonce":"secret",
            "report":{"summary":"secret-report"}},"mcp_heartbeat":{"in_flight_calls":1,"acceptance_in_flight":1,"last_tool_name":"secret-tool"}});
        let result=task_view(&input);
        assert_eq!(result["state"],"running");
        assert_eq!(result["stage"],"acceptance");
        assert!(!result.to_string().contains("secret"));
    }
    #[test]
    fn slots_use_union_and_omit_uncertain_capacity(){
        let mut input=json!({"active_task_ids":["t_ab"],"active_leases":[{"task_id":"t_ab"}],
            "max_global_workers":4,"lease_error":null});
        assert_eq!(slots(&input)["estimated_free_slots"],3);
        input["lease_error"]=json!("private error");
        assert!(slots(&input)["estimated_free_slots"].is_null());
        assert!(!slots(&input).to_string().contains("private"));
    }
    #[test]
    fn observed_metrics_exclude_missing(){
        let mut usage=Usage::default();
        usage.add_batch(&json!({"items":[
            {"status":"succeeded","exit_code":0,"metrics":{"rate_limit_events":2,"total_ms":300}},
            {"status":"failed","exit_code":1,"task_id":"t_ab","metrics":{}},{"status":"queued"}]}));
        assert_eq!(usage.items,3);
        assert_eq!(usage.checkpoint_metrics,1);
        assert_eq!(usage.metrics.rate_limit_events,2);
        assert_eq!(usage.report_candidates.len(),1);
        assert_eq!(usage.successes,1);
        assert_eq!(usage.failures,1);
        assert_eq!(usage.no_exit_code,1);
    }
    #[test]
    fn gemini_hostname_match_excludes_other_origins(){
        assert!(gemini_page_url("https://gemini.google.com/app"));
        assert!(!gemini_page_url("https://gemini.google.com.example.test/app"));
        assert!(!gemini_page_url("https://gemini.google.com@evil.test/app"));
    }
}
