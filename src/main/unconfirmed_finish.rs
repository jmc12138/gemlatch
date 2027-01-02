use std::{fs,path::{Path,PathBuf}};
use serde::Deserialize;
use sha2::{Digest,Sha256};
use gemlatch::{delegate::DelegateReport,runtime_state::{BatchCheckpoint,BatchCheckpointItem,BatchOrigin,Lease,RuntimeState,worker_may_be_alive}, task_bus::{TaskSnapshot,TaskStatus}};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    schema:u32,lease:Lease,batch_id:String,batch_revision:u64,batch_state_token:String,
    item:BatchCheckpointItem,raw_sha256:String,task_id:String,
    claimed_at:Option<String>,completed_at:Option<String>,mcp_completed_calls:u64
}
pub(super) struct VerifiedFinish {
    pub archive_sha256:String,pub raw_sha256:String,pub report_sha256:String,
    pub report_path:PathBuf,pub report:DelegateReport
}
fn hash(bytes:&[u8])->String{Sha256::digest(bytes).iter().map(|b|format!("{b:02x}")).collect()}
fn regular(path:&Path)->Result<Vec<u8>,String>{
    if !fs::symlink_metadata(path).map_err(|e|e.to_string())?.file_type().is_file(){return Err("unconfirmed finish evidence is not a regular file".into());}
    gemlatch::budgets::read_file(path,gemlatch::budgets::REPORT_BYTES).map_err(|e|e.to_string())
}
pub(super) fn transport_item(i:&BatchCheckpointItem)->bool{
    i.status=="gateway_unreachable"&&i.exit_code==Some(10)&&i.exit_reason.as_deref()==Some("gateway_unreachable")&&i.send_phase=="sent"&&
        i.target_id.is_some()&&i.commit_sha.is_none()&&i.artifact_status.is_none()&&i.retained_worktree.is_none()
}
pub(super) fn verify(runtime:&RuntimeState,cp:&BatchCheckpoint,item:&BatchCheckpointItem,snapshot:&TaskSnapshot)->Result<VerifiedFinish,String>{
    let bad=||"unconfirmed finish archive/report identity or terminal proof mismatch".to_owned();
    let id=item.task_id.as_deref().ok_or_else(bad)?;
    gemlatch::runtime_state::validate_task_id(id).map_err(|e|e.to_string())?;
    if !transport_item(item)||cp.origin!=BatchOrigin::LocalHost||
        !matches!(cp.status.as_str(),"paused"|"partial"|"failed"|"aborted"|"cancelled")||
        cp.scheduler_pid.is_none_or(|pid|worker_may_be_alive(pid,cp.scheduler_identity.as_deref()))||
        item.worker_pid.is_none_or(|pid|worker_may_be_alive(pid,item.process_identity.as_deref()))||
        cp.items.iter().filter(|i|i.task_id.as_deref()==Some(id)).count()!=1||
        !cp.items.iter().any(|i|i==item)||runtime.lease_for(id).map_err(|e|e.to_string())?.is_some(){
        return Err(bad());
    }
    let task=&snapshot.task;
    if task.task_id!=id||!task.managed||task.status!=TaskStatus::Completed||task.claimed_at.is_none()||task.completed_at.is_none()||
        task.batch_id.as_deref()!=Some(cp.batch_id.as_str())||task.batch_index!=Some(item.index)||
        snapshot.mcp_heartbeat.in_flight_calls!=0||snapshot.mcp_heartbeat.acceptance_in_flight!=0{
        return Err(bad());
    }
    let dir=runtime.reports().join("recovery").join(id);
    let canonical_dir=fs::canonicalize(&dir).map_err(|e|e.to_string())?;
    if !fs::symlink_metadata(&dir).map_err(|e|e.to_string())?.file_type().is_dir()||
        gemlatch::sandbox::strip_verbatim_prefix(&canonical_dir)!=gemlatch::sandbox::strip_verbatim_prefix(&dir){return Err(bad());}
    let archived=regular(&dir.join("unconfirmed-finish-evidence.json"))?;
    let a:Archive=serde_json::from_slice(&archived).map_err(|e|e.to_string())?;
    let lease=&a.lease;
    let iso=lease.isolation.as_ref().ok_or_else(bad)?;
    gemlatch::runtime_state::validate_lease(lease).map_err(|e|e.to_string())?;
    let root=item.workspace_root.as_ref().or(cp.workspace_root.as_ref()).and_then(|p|fs::canonicalize(p).ok());
    let original=fs::canonicalize(&lease.original_root).map_err(|e|e.to_string())?;
    if a.schema!=1||a.task_id!=id||a.batch_id!=cp.batch_id||a.batch_revision!=cp.revision||a.batch_state_token!=RuntimeState::batch_state_token(cp)||
        a.item!=*item||a.claimed_at!=task.claimed_at||a.completed_at!=task.completed_at||a.mcp_completed_calls==0||(snapshot.mcp_heartbeat.completed_calls!=0&&snapshot.mcp_heartbeat.completed_calls!=a.mcp_completed_calls)||
        lease.task_id!=id||lease.worker_pid!=item.worker_pid||root.as_ref()!=Some(&original)||
        fs::canonicalize(&iso.repo_root).ok().as_ref()!=Some(&original)||iso.export_patch_only||iso.worktree_path.exists()||
        task.base_head.as_deref()!=Some(iso.base.as_str())||item.base_head.as_deref()!=Some(iso.base.as_str())||
        task.isolation_branch.as_deref()!=Some(iso.branch.as_str())||item.isolation_branch.as_ref().is_some_and(|branch|branch!=&iso.branch){
        return Err(bad());
    }
    let raw_bytes=regular(&dir.join("unconfirmed-finish-raw.json"))?;
    if hash(&raw_bytes)!=a.raw_sha256{return Err(bad());}
    let raw:DelegateReport=serde_json::from_slice(&raw_bytes).map_err(|e|e.to_string())?;
    let path=runtime.full_report_path(id).map_err(|e|e.to_string())?;
    let final_bytes=regular(&path)?;let path=fs::canonicalize(path).map_err(|e|e.to_string())?;
    if !path.starts_with(runtime.reports()){return Err(bad());}
    let same_path=|p:Option<&str>|p.and_then(|p|fs::canonicalize(p).ok()).as_ref()==Some(&path);
    let terminal=|r:&DelegateReport|r.task_id==id&&r.status==TaskStatus::Completed&&r.exit_code==0&&r.exit_reason=="completed"&&
        r.send_phase.as_deref()==Some("sent")&&r.target_id==item.target_id&&r.mcp_tool_calls>0&&!r.partial_output&&
        r.action_required.is_none()&&r.report_copy_pending_since.is_none()&&r.report_copy_error.is_none()&&same_path(r.report_path.as_deref());
    if !terminal(&raw)||raw.mcp_tool_calls!=a.mcp_completed_calls||raw.isolation.is_some()||
        raw.chat_url.as_deref().is_none_or(|u|!u.starts_with("https://gemini.google.com/")||!gemlatch::delegate::is_specific_gemini_chat_url(u))||
        item.report_path.as_ref().is_some_and(|p|!same_path(Some(p))){return Err(bad());}
    let full:DelegateReport=serde_json::from_slice(&final_bytes).map_err(|e|e.to_string())?;
    let compact=runtime.completed_report(id).map_err(|e|e.to_string())?.ok_or_else(bad)?;
    let fin=full.isolation.as_ref().ok_or_else(bad)?;
    let hex_id=|v:&str|v.len()==40&&v.bytes().all(|b|b.is_ascii_hexdigit());
    let verified=|r:&DelegateReport|terminal(r)&&r.chat_url==raw.chat_url&&r.mcp_tool_calls==raw.mcp_tool_calls&&
        r.isolation.as_ref().is_some_and(|v|v.artifact_status.as_deref()==Some("verified")&&v.retained_worktree.is_none()&&v.preservation_error.is_none()&&
            v.isolation_branch==iso.branch&&v.commit_sha==fin.commit_sha&&v.delivery_tree==fin.delivery_tree&&
            v.commit_sha.as_deref().is_some_and(hex_id)&&v.delivery_tree.as_deref().is_some_and(hex_id));
    if !verified(&full)||!verified(&compact){return Err(bad());}
    Ok(VerifiedFinish{archive_sha256:hash(&archived),raw_sha256:a.raw_sha256,report_sha256:hash(&final_bytes),
        report_path:path,report:full})
}

#[cfg(test)]
mod tests {
 use super::*;
 use gemlatch::{clock::Utc,runtime_state::{Isolation,IsolationResult},task_bus::TaskBus};
 use serde_json::json;
 #[test]
 fn unconfirmed_finish_archive_verifies_exact_original_checkpoint_and_final_report(){
  let d=tempfile::tempdir().unwrap();let root=d.path().join("project");fs::create_dir(&root).unwrap();let root=fs::canonicalize(root).unwrap();
  let runtime=RuntimeState::open(d.path(),0).unwrap();let id="t_abc";let base="a".repeat(40);let branch=format!("gemlatch/{id}");
  let bus=TaskBus::load(&root).unwrap();let rec=bus.submit_task(serde_json::from_value(json!({"prompt":"fixture"})).unwrap()).unwrap();
  let mut snapshot=bus.get_task(&rec.task_id).unwrap();
  snapshot.task.task_id=id.into();snapshot.task.managed=true;snapshot.task.status=TaskStatus::Completed;
  snapshot.task.claimed_at=Some("2027-01-02T00:00:00Z".into());snapshot.task.completed_at=Some("2027-01-02T00:01:00Z".into());
  snapshot.task.batch_id=Some("j_fixture-c0-w0".into());snapshot.task.batch_index=Some(0);
  snapshot.task.base_head=Some(base.clone());snapshot.task.isolation_branch=Some(branch.clone());snapshot.mcp_heartbeat.completed_calls=0;
  let worktree=d.path().join("worktrees").join(id);
  let lease=Lease{task_id:id.into(),original_root:root.clone(),active_root:worktree.clone(),worker_pid:Some(u32::MAX),expires_at:Utc::now(),
    isolation:Some(Isolation{repo_root:root.clone(),worktree_path:worktree,branch:branch.clone(),base:base.clone(),export_patch_only:false,cargo_target_dir:None,private_cargo_target:false,pooled_cargo_target:false,cargo_target_lock:None,worktree_prepare_ms:0})};
  let item=BatchCheckpointItem{id:"old".into(),task_id:Some(id.into()),status:"gateway_unreachable".into(),exit_code:Some(10),exit_reason:Some("gateway_unreachable".into()),send_phase:"sent".into(),target_id:Some("target".into()),base_head:Some(base),worker_pid:lease.worker_pid,..Default::default()};
  let mut cp=BatchCheckpoint{batch_id:"j_fixture-c0-w0".into(),origin:BatchOrigin::LocalHost,status:"paused".into(),paused_reason:Some("gateway_unreachable".into()),workspace_root:Some(root),scheduler_pid:Some(u32::MAX),revision:17,items:vec![item.clone()],..Default::default()};
  let full=runtime.full_report_path(id).unwrap();let raw=DelegateReport{task_id:id.into(),status:TaskStatus::Completed,exit_code:0,exit_reason:"completed".into(),mcp_tool_calls:2,chat_url:Some("https://gemini.google.com/app/abcdef1234".into()),target_id:item.target_id.clone(),send_phase:Some("sent".into()),report_path:Some(full.display().to_string()),..Default::default()};
  let raw_bytes=serde_json::to_vec(&raw).unwrap();let dir=runtime.reports().join("recovery").join(id);fs::create_dir_all(&dir).unwrap();
  fs::write(dir.join("unconfirmed-finish-raw.json"),&raw_bytes).unwrap();
  let archive=json!({"schema":1,"lease":lease,"batch_id":cp.batch_id,"batch_revision":cp.revision,"batch_state_token":RuntimeState::batch_state_token(&cp),"item":item,"raw_sha256":hash(&raw_bytes),"task_id":id,"claimed_at":snapshot.task.claimed_at,"completed_at":snapshot.task.completed_at,"mcp_completed_calls":2});
  let archive_bytes=serde_json::to_vec(&archive).unwrap();fs::write(dir.join("unconfirmed-finish-evidence.json"),&archive_bytes).unwrap();
  let report=DelegateReport{isolation:Some(IsolationResult{isolation_branch:branch,commit_sha:Some("b".repeat(40)),delivery_tree:Some("c".repeat(40)),artifact_status:Some("verified".into()),..Default::default()}),..raw};
  fs::write(&full,serde_json::to_vec(&report).unwrap()).unwrap();runtime.set_completed_report(&report).unwrap();
  let proof=verify(&runtime,&cp,&item,&snapshot).unwrap();
  assert_eq!(proof.archive_sha256,hash(&archive_bytes));assert_eq!(proof.raw_sha256,hash(&raw_bytes));assert_eq!(proof.report.exit_code,0);
  snapshot.mcp_heartbeat.completed_calls=1;assert!(verify(&runtime,&cp,&item,&snapshot).is_err());snapshot.mcp_heartbeat.completed_calls=0;
  cp.revision+=1;assert!(verify(&runtime,&cp,&item,&snapshot).is_err());cp.revision-=1;
  snapshot.task.batch_index=Some(1);assert!(verify(&runtime,&cp,&item,&snapshot).is_err());snapshot.task.batch_index=Some(0);
  fs::write(dir.join("unconfirmed-finish-raw.json"),b"tampered").unwrap();assert!(verify(&runtime,&cp,&item,&snapshot).is_err());fs::write(dir.join("unconfirmed-finish-raw.json"),raw_bytes).unwrap();
  runtime.set_lease_for(&lease).unwrap();assert!(verify(&runtime,&cp,&item,&snapshot).is_err());
 }
}
