#![doc = " Native Rust managed Gemini Lead: one gateway, one durable queue, existing batch engine."]
#[path = "jobs/model.rs"]
mod model;
#[path = "jobs/staging.rs"]
mod staging;
#[path = "jobs/format_repair.rs"]
mod format_repair;
use super::server::{LocalAppState, WorkspaceManager};
use axum::{Router, Json, extract::State, routing::post, http::StatusCode, response::{IntoResponse,Response}};
use gemlatch::{runtime_state::{RuntimeState,BatchCheckpoint,BatchCheckpointItem},local_http::post_json};
use model::{Artifact,Plan,Task,Review,Res};
use serde::{Serialize,Deserialize};
use serde_json::{Value,json};
use staging::{Snapshot,Delivery};
use std::{collections::{BTreeMap,BTreeSet},path::{Path,PathBuf},sync::{Arc,Mutex},fs,io::{Read,Write},time::{Duration,SystemTime,UNIX_EPOCH}};
use tokio::sync::{watch,Notify};
use tokio_util::sync::CancellationToken;

fn now()->u64{SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()}
fn terminal(s:&str)->bool{matches!(s,"completed"|"cancelled"|"failed"|"paused")}
fn batch_terminal(s:&str)->bool{matches!(s,"completed"|"partial"|"failed"|"aborted"|"cancelled")}
fn confirmed_complete(i:&BatchCheckpointItem)->bool{i.status=="completed"&&i.exit_code==Some(0)}
fn child_stopping(cp:&BatchCheckpoint)->bool{cp.status!="completed"&&(cp.status=="paused"||batch_terminal(&cp.status))}
fn child_progress(cp:&BatchCheckpoint)->Value{
 json!({"batch_id":cp.batch_id,"status":cp.status,"paused_reason":cp.paused_reason,"max_parallel":cp.max_parallel,"items":cp.items.iter().map(|i|json!({"id":i.id,"status":i.status,"task_id":i.task_id,"send_phase":i.send_phase,"exit_reason":i.exit_reason,"target_id":i.target_id,"duration_ms":i.duration_ms})).collect::<Vec<_>>()})
}
fn retryable_unsent(i:&BatchCheckpointItem)->bool{
 i.send_phase=="not_sent"&&!matches!(i.exit_reason.as_deref(),Some("needs_human"|"rate_limited"|"needs_input"|"gate_mismatch"|"approval_required"))
}
fn safe_partial(cp:&BatchCheckpoint)->bool{
 !cp.items.is_empty()&&cp.items.iter().any(|i|!confirmed_complete(i))&&cp.items.iter().all(|i|confirmed_complete(i)||retryable_unsent(i))&&
 !cp.paused_reason.as_deref().is_some_and(|p|["captcha","approval","cooldown","rate limit","human input"].iter().any(|word|p.to_lowercase().contains(word)))
}
fn correction_items(cp:&BatchCheckpoint,failed_id:&str,base:&str)->Res<(Vec<BatchCheckpointItem>,BatchCheckpointItem)>{
 if cp.status=="failed"&&cp.items.len()==1{
  let i=&cp.items[0];
  if i.id==failed_id&&i.status=="needs_input"&&i.exit_reason.as_deref()==Some("needs_input")&&i.exit_code==Some(3)&&i.send_phase=="sent"&&i.base_head.is_none()&&i.commit_sha.is_none()&&i.retained_worktree.is_none()&&i.worktree_path.is_none()&&i.task_id.is_some()&&i.report_path.is_some()&&cp.paused_reason.is_none(){
   return Ok((vec![],i.clone()));
  }
  return Err("serial correction requires an exact terminal needs_input report; not human or ambiguous stop".into());
 }
 if cp.status!="partial"||cp.items.len()<2{return Err("correction requires a terminal partial isolated batch".into());}
 let mut ok=Vec::new();let mut failed=None;let mut names=BTreeSet::new();
 for i in &cp.items{
  if !names.insert(i.id.clone())||i.base_head.as_deref()!=Some(base)||i.retained_worktree.is_some()||i.worktree_path.is_some()||i.send_phase!="sent"{
   return Err("correction refuses duplicate, mismatched, retained or uncertain item".into());
  }
  if confirmed_complete(i){
   if i.artifact_status.as_deref()!=Some("verified")||i.commit_sha.as_ref().is_none_or(|v|v.len()!=40||!v.bytes().all(|b|b.is_ascii_hexdigit())){return Err("successful item lacks verified commit".into());}
   ok.push(i.clone());
  }else if i.id==failed_id&&i.status=="failed"&&i.exit_reason.as_deref()==Some("failed")&&i.exit_code==Some(2)&&i.commit_sha.is_none()&&i.task_id.is_some()&&i.report_path.is_some()&&failed.is_none(){
   failed=Some(i.clone());
  }else{return Err("only one exact terminal failed item may be corrected".into());}
 }
 if ok.is_empty(){return Err("nothing verified to preserve".into());}
 Ok((ok,failed.ok_or("specified isolated failed item not found")?))
}
fn combine(stage:&Stage,mut cp:BatchCheckpoint)->Res<BatchCheckpoint>{
 let mut found=BTreeSet::new();
 let mut combined=stage.preserved.clone();
 combined.extend(cp.items);
 if combined.iter().any(|i|!found.insert(i.id.clone())){return Err("duplicate child identity in recovered stage".into());}
 cp.items=combined;Ok(cp)
}
fn valid_job(id:&str)->bool{id.len()==22&&id.starts_with("j_")&&id[2..].bytes().all(|c|c.is_ascii_hexdigit())}
fn bounded(s:&str,n:usize)->String{if s.len()<=n{s.into()}else{s[..s.floor_char_boundary(n)].into()}}
fn read_json<T:serde::de::DeserializeOwned>(p:&Path)->Res<T>{
 let mut f=fs::File::open(p).map_err(|e|e.to_string())?;let mut b=vec![];Read::by_ref(&mut f).take(16*1024*1024+1).read_to_end(&mut b).map_err(|e|e.to_string())?;
 if b.len()>16*1024*1024{return Err("job state/report too large".into());}serde_json::from_slice(&b).map_err(|e|e.to_string())
}
fn atomic(p:&Path,v:&impl Serialize)->Res<()>{
 let parent=p.parent().ok_or("missing state parent")?;let parent=gemlatch::runtime_state::make_directory(parent).map_err(|e|e.to_string())?;
 let b=serde_json::to_vec(v).map_err(|e|e.to_string())?;if b.len()>16*1024*1024{return Err("job state budget exceeded".into());}
 let mut f=tempfile::NamedTempFile::new_in(&parent).map_err(|e|e.to_string())?;f.write_all(&b).map_err(|e|e.to_string())?;f.as_file().sync_all().map_err(|e|e.to_string())?;f.persist(p).map_err(|e|e.error.to_string())?;Ok(())
}

#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitArgs{
 prompt:String,workspace:Option<PathBuf>,idempotency_key:Option<String>,
 #[serde(default="parallel_default")]max_parallel:usize,
 #[serde(default="round_default")]max_rounds:u32,
 #[serde(default)]task_timeout_sec:Option<u64>,
 #[serde(default)]expected_outputs:Vec<String>,
 #[serde(default)]required_acceptance:Vec<RequiredAcceptanceArg>,
}
fn parallel_default()->usize{4}fn round_default()->u32{64}fn timeout_default()->u64{7200}
#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
struct Request{prompt:String,workspace:PathBuf,max_parallel:usize,max_rounds:u32,task_timeout_sec:u64,expected_outputs:Vec<String>,#[serde(default,skip_serializing_if="Vec::is_empty")]required_acceptance:Vec<RequiredAcceptanceRule>}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq,PartialOrd,Ord)]
#[serde(deny_unknown_fields)]
struct RequiredAcceptanceArg{output_path:String,preset_id:String}
#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
struct RequiredAcceptanceRule{output_path:String,preset_id:String,fingerprint:String}
#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
struct ArtifactAcceptanceReceipt{task_id:String,artifact_sha256:String,preset_fingerprint:String,validator_output_sha256:String}
fn required_commands(rules:&[RequiredAcceptanceRule],task:&Task)->Res<Vec<String>>{
 let mut cmds=BTreeSet::new();
 for rule in rules{
  for path in &task.write_paths{
   if path.to_lowercase()==rule.output_path.to_lowercase(){
    if path!=&rule.output_path{return Err("required acceptance output path casing must match exactly".into());}
    cmds.insert(format!("preset:{} {}",rule.preset_id,gemlatch::exec::artifact_acceptance_arg(&rule.output_path).map_err(|e|e.to_string())?));
   }
  }
 }
 let mut out=task.acceptance_presets.clone();
 if !cmds.is_empty(){let mut seen=BTreeSet::new();out.retain(|c|seen.insert(c.clone()));}
 for cmd in cmds{if !out.contains(&cmd){out.push(cmd);}}
 if out.len()>16{return Err("required acceptance exceeds 16 commands per task; narrow the next deliverable queue".into());}
 Ok(out)
}



async fn native_artifact_acceptance(root:&Path,allow:&Path,files:&[Delivery],rules:&[RequiredAcceptanceRule],tid:&str,cancel:CancellationToken)->Res<Vec<(String,String,ArtifactAcceptanceReceipt)>>{
 let temp_base=std::env::temp_dir().canonicalize().map_err(|e|e.to_string())?;
 if temp_base.starts_with(root){return Err("required validator scratch must be outside job workspace".into());}
 let mut out=vec![];
 let paths:BTreeSet<_>=rules.iter().map(|r|r.output_path.as_str()).collect();
 for path in paths{
  if cancel.is_cancelled(){return Err("required artifact validation cancelled".into());}
  let d=files.iter().find(|d|d.path==path).ok_or("required output missing from validator copy")?;
  let temp=tempfile::tempdir_in(&temp_base).map_err(|e|e.to_string())?;
  let scratch=temp.path().canonicalize().map_err(|e|e.to_string())?;
  let dest=model::target(&scratch,path)?;fs::create_dir_all(dest.parent().ok_or("missing validator parent")?).map_err(|e|e.to_string())?;
  if model::hash_file(&d.source)?!=d.sha256{return Err("delivery changed before required validator copy".into());}
  fs::copy(&d.source,&dest).map_err(|e|e.to_string())?;
  if model::hash_file(&dest)?!=d.sha256{return Err("required validator copy hash mismatch".into());}
  let ex=gemlatch::exec::AllowlistExecutor::load(&scratch,allow).map_err(|e|e.to_string())?;
  for rule in rules.iter().filter(|r|r.output_path==path){
   if cancel.is_cancelled(){return Err("required artifact validation cancelled".into());}
   let output_hash=ex.execute_required_preset(&rule.preset_id,&rule.fingerprint,path,cancel.clone()).await.map_err(|e|e.to_string())?;
   if model::hash_file(&model::target(&scratch,path)?)?!=d.sha256||model::hash_file(&d.source)?!=d.sha256{return Err("required validator changed or observed changed delivery bytes".into());}
   let relative=model::rel(path)?;let mut parts=relative.components().peekable();let mut dir=scratch.clone();while let Some(part)=parts.next(){let entries=fs::read_dir(&dir).map_err(|e|e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e|e.to_string())?;if entries.len()!=1||entries[0].file_name()!=part.as_os_str(){return Err("required read-only validator left unexpected scratch entries".into());}let kind=entries[0].file_type().map_err(|e|e.to_string())?;if (parts.peek().is_some()&&!kind.is_dir())||(parts.peek().is_none()&&!kind.is_file()){return Err("required read-only validator changed scratch file type".into());}dir=entries[0].path();}
   out.push((d.path.clone(),rule.preset_id.clone(),ArtifactAcceptanceReceipt{task_id:tid.into(),artifact_sha256:d.sha256.clone(),preset_fingerprint:rule.fingerprint.clone(),validator_output_sha256:output_hash}));
  }
 }
 Ok(out)
}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
struct DeliveryRecovery{
 batch_id:String,batch_token:String,item_id:String,task_id:String,report_path:PathBuf,report_sha256:String,
 commit_sha:String,delivery_tree:String,archive_sha256:String,output_hashes:BTreeMap<String,String>
}
impl DeliveryRecovery{
 fn token(&self)->Res<String>{Ok(model::hash(&serde_json::to_vec(self).map_err(|e|e.to_string())?))}
}
#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
struct UnconfirmedFinishAdoption{proof:DeliveryRecovery,review_notes:String}
impl UnconfirmedFinishAdoption{fn token(&self)->Res<String>{Ok(model::hash(&serde_json::to_vec(self).map_err(|e|e.to_string())?))}}
fn exact_unconfirmed_items(cp:&BatchCheckpoint,tid:&str,base:&str)->Res<BatchCheckpointItem>{
 if !matches!(cp.status.as_str(),"paused"|"partial")||cp.origin!=gemlatch::runtime_state::BatchOrigin::LocalHost||
    cp.paused_reason.as_deref().is_some_and(|v|v!="gateway_unreachable")||cp.items.is_empty(){return Err("unconfirmed finish requires exact stopped local batch".into());}
 let mut names=BTreeSet::new();let mut ids=BTreeSet::new();let mut indices=BTreeSet::new();let mut found=None;
 for i in &cp.items{
  if !names.insert(&i.id)||!indices.insert(i.index)||i.base_head.as_deref()!=Some(base){return Err("original task identity or base mismatch".into());}
  if let Some(id)=i.task_id.as_deref(){
   gemlatch::runtime_state::validate_task_id(id).map_err(|e|e.to_string())?;
   if !ids.insert(id){return Err("duplicate original task ID".into());}
   if id==tid{
    if !super::unconfirmed_finish::transport_item(i){return Err("original item is not exact sent finish transport failure".into());}
    found=Some(i.clone());
   }else if !confirmed_complete(i)||i.send_phase!="sent"||i.artifact_status.as_deref()!=Some("verified")||
      i.commit_sha.as_ref().is_none_or(|v|v.len()!=40||!v.bytes().all(|b|b.is_ascii_hexdigit()))||i.report_path.is_none()||
      i.retained_worktree.is_some()||i.worktree_path.is_some(){return Err("another original sent task is not verified complete".into());}
  }else if !retryable_unsent(i)||i.target_id.is_some()||i.worker_pid.is_some()||i.commit_sha.is_some()||
      i.report_path.is_some()||i.retained_worktree.is_some()||i.worktree_path.is_some()||i.artifact_status.is_some()||i.isolation_branch.is_some(){
   return Err("remaining item is not provably new and never sent".into());
  }
 }
 found.ok_or_else(||"exact unconfirmed finish not found".into())
}
fn recovery_items(cp:&BatchCheckpoint,tid:&str,base:&str)->Res<BatchCheckpointItem>{
 if cp.status!="partial"||cp.origin!=gemlatch::runtime_state::BatchOrigin::LocalHost||cp.paused_reason.is_some()||cp.items.len()<2{return Err("delivery recovery requires exact terminal partial isolated batch".into());}
 let mut names=BTreeSet::new();let mut ids=BTreeSet::new();let mut indices=BTreeSet::new();let mut found=None;
 for i in &cp.items{
  let id=i.task_id.as_deref().ok_or("missing original task ID")?;
  gemlatch::runtime_state::validate_task_id(id).map_err(|e|e.to_string())?;
  if !names.insert(&i.id)||!ids.insert(id)||!indices.insert(i.index)||i.base_head.as_deref()!=Some(base)||i.send_phase!="sent"{return Err("original item identity, base or send state mismatch".into());}
  if id==tid{
   if i.status!="delivery_incomplete"||i.exit_reason.as_deref()!=Some("delivery_incomplete")||i.exit_code!=Some(gemlatch::delegate::EXIT_LOCAL_ERROR)||
      i.artifact_status.as_deref()!=Some("worktree_retained")||i.retained_worktree.is_none()||i.commit_sha.is_some()||i.report_path.is_none()||i.isolation_branch.is_none(){return Err("task is not the exact retained incomplete delivery".into());}
   found=Some(i.clone());
  }else if !confirmed_complete(i)||i.artifact_status.as_deref()!=Some("verified")||i.commit_sha.as_ref().is_none_or(|v|v.len()!=40||!v.bytes().all(|b|b.is_ascii_hexdigit()))||i.retained_worktree.is_some()||i.worktree_path.is_some(){return Err("another original item is not a verified complete delivery".into());}
 }
 found.ok_or_else(||"exact retained task not found".into())
}

#[derive(Clone,Debug,Default,Serialize,Deserialize)]
struct Stage{batch_id:String,request_hash:String,workspace:PathBuf,attempt:u32,done:bool,reports:Vec<Report>,progress:Value,#[serde(default)]preserved:Vec<BatchCheckpointItem>,#[serde(default)]admission:Option<String>,#[serde(default)]recovery:Option<DeliveryRecovery>,#[serde(default,skip_serializing_if="Option::is_none")]unconfirmed_recovery:Option<UnconfirmedFinishAdoption>,#[serde(default,skip_serializing_if="BTreeSet::is_empty")]salvaged_pending_review:BTreeSet<String>}
fn missing_checkpoint_safe_to_admit(s:&Stage)->bool{s.admission.as_deref()==Some("not_attempted")&&!s.done&&s.progress.is_null()}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct Report{id:String,task_id:String,report_path:PathBuf,summary:String,web_model:Option<String>}
#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
struct CorrectedInput{path:String,before_sha256:String,after_sha256:String}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct IsolatedCorrection {
 batch_id:String,batch_token:String,failed_id:String,failed_task_id:String,
 failed_report:PathBuf,failed_report_hash:String,summary:String,instruction:String,
 #[serde(default)] corrected_inputs:Vec<CorrectedInput>,#[serde(default)] continuation_url:Option<String>,
}
#[derive(Clone,Debug,Default,Serialize,Deserialize)]
struct Work{snapshot:Option<Snapshot>,deliveries:Option<Vec<Delivery>>,published:bool,reports:Vec<Report>}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct Job{
 schema_version:u32,job_id:String,request:Request,status:String,revision:u64,created_at:u64,updated_at:u64,
 #[serde(default)]dispatch_policy:u8,
 #[serde(default)]prompt_version:u8,
 #[serde(default)]cancel_requested:bool,
 #[serde(default)]retry_unsent:bool,
 #[serde(default)]prior_root:Option<PathBuf>,
 #[serde(default)]workspace_restore:Option<String>,
 #[serde(default)]active_stage:Option<String>,#[serde(default)]error:Option<String>,
 #[serde(default)]round:u32,#[serde(default)]wave:u32,#[serde(default)]plan:Option<Plan>,
 #[serde(default)]done_tasks:BTreeSet<String>,#[serde(default)]stages:BTreeMap<String,Stage>,
 #[serde(default)]works:BTreeMap<String,Work>,#[serde(default)]artifacts:BTreeMap<String,Artifact>,
 #[serde(default)]round_history:Vec<String>,#[serde(default)]reviews:BTreeMap<String,Review>,
 #[serde(default)]final_review:Option<Review>,
 #[serde(default)]corrections:BTreeMap<String,IsolatedCorrection>,
 #[serde(default,skip_serializing_if="BTreeMap::is_empty")]required_acceptance_receipts:BTreeMap<String,BTreeMap<String,ArtifactAcceptanceReceipt>>,
}
impl Job{
 fn pending_review_paths(&self)->BTreeSet<&str>{
  self.stages.values().flat_map(|s|s.salvaged_pending_review.iter().map(String::as_str)).collect()
 }
 fn mark_wave_reviewed(&mut self,label:&str){
  let prefix=format!("{label}-");
  for (name,stage) in &mut self.stages{
   if name==label||name.starts_with(&prefix){stage.salvaged_pending_review.clear();}
  }
 }
 fn status(&self)->Value{json!({"job_id":self.job_id,"schema_version":self.schema_version,"mode":"gemini_lead","engine":"rust_native","dispatch_policy":if self.dispatch_policy==1{"whole_task_rolling_v1"}else{"legacy_wave_v0"},"status":self.status,"revision":self.revision,"workspace":self.request.workspace,"round":self.round,"wave":self.wave,"active_stage":self.active_stage,"progress":self.active_stage.as_ref().and_then(|s|self.stages.get(s)).map(|s|&s.progress),"cancel_requested":self.cancel_requested,"error":self.error,"artifacts_count":self.artifacts.len(),"salvaged_pending_review_count":self.pending_review_paths().len(),"completed_tasks_in_round":self.done_tasks.len(),"created_at":self.created_at,"updated_at":self.updated_at,"workspace_restore":self.workspace_restore})}
}
#[derive(Default)]struct Owner{job:Option<String>,batch:Option<String>,fixed_manifest:Option<Value>}
impl Owner{
 fn fixed_width(&self,manifest:&Value,requested:Option<usize>)->Option<usize>{
  self.job.as_ref()?;
  if self.batch.as_deref()?!=manifest["batch_id"].as_str()?||self.fixed_manifest.as_ref()?!=manifest{return None}
  requested.filter(|&width|manifest["max_parallel"].as_u64()==Some(width as u64))
 }
}
pub(super) struct JobEngine{
 manager:Arc<WorkspaceManager>,runtime:Arc<RuntimeState>,port:u16,store:PathBuf,
 lock:Mutex<()>,owner:Mutex<Owner>,change:watch::Sender<u64>,wake:Notify,shutdown:CancellationToken,
}
impl JobEngine{
 pub(super) fn new(manager:Arc<WorkspaceManager>,port:u16,shutdown:CancellationToken)->Res<Arc<Self>>{
  let runtime=manager.runtime.clone().ok_or("managed runtime unavailable")?;
  let store=runtime.reports().parent().ok_or("runtime parent missing")?.join("jobs");
  let store=gemlatch::runtime_state::make_directory(&store).map_err(|e|e.to_string())?;
  let e=Arc::new(Self{manager,runtime,port,store,lock:Mutex::new(()),owner:Mutex::new(Owner::default()),change:watch::channel(0).0,wake:Notify::new(),shutdown});
  let runner=e.clone();tokio::spawn(async move{runner.run_loop().await;});
  if std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(){
    let startup=e.clone();tokio::spawn(async move{
      tokio::time::sleep(Duration::from_secs(2)).await;
      let t=startup.manager.current_tools();
      if !startup.shutdown.is_cancelled()&&!startup.active()&&startup.runtime.finalizing_task_ids().is_empty()&&startup.active_batches(None).is_ok_and(|v|!v)&&t.task_bus().is_some_and(|b|b.active_task_count()==0&&b.in_flight_calls()==0){
        if let Err(err)=gemlatch::delegate::prepare_fixed_chat_pool(startup.port,9222).await{eprintln!("GemLatch fixed-pool initialization paused: {err}");}
      }
    });
  }
  Ok(e)
 }
 fn path(&self,id:&str)->Res<PathBuf>{
  if !valid_job(id){return Err("invalid job id".into());}
  let dir=self.store.join(id);
  if dir.exists()&&!fs::canonicalize(&dir).map_err(|e|e.to_string())?.starts_with(&self.store){return Err("job path escapes store".into());}
  Ok(dir.join("state.json"))
 }
 fn read(&self,id:&str)->Res<Job>{let p=self.path(id)?;let v:Value=read_json(&p)?;if v.get("schema_version").and_then(Value::as_u64)!=Some(2){return Err("legacy Python job history is read-only; use job_result".into())};let j:Job=serde_json::from_value(v).map_err(|e|e.to_string())?;if j.job_id!=id{return Err("job identity mismatch".into());}Ok(j)}
 fn save(&self,j:&mut Job)->Res<()>{
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;
  let p=self.path(&j.job_id)?;
  if p.exists(){let disk=self.read(&j.job_id)?;j.cancel_requested|=disk.cancel_requested;j.revision=j.revision.max(disk.revision);if disk.status=="cancelled"&&j.status!="cancelled"{return Err("job cancelled".into());}}
  j.revision=j.revision.saturating_add(1);j.updated_at=now();atomic(&p,j)?;
  self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(())
 }
 fn live_status(&self,j:&Job)->Value{
  let mut status=j.status();
  if let Some(stage)=j.active_stage.as_ref().and_then(|name|j.stages.get(name)){
   match self.runtime.batch_progress(&stage.batch_id){
    Ok(Some(cp)) if cp.batch_id==stage.batch_id&&cp.workspace_root.as_ref().is_none_or(|p|fs::canonicalize(p).ok().as_ref()==Some(&stage.workspace))=>{
     status["progress"]=child_progress(&cp);status["child_revision"]=json!(cp.revision);
    }
    Ok(Some(_))=>status["progress_refresh_error"]=json!("child checkpoint identity mismatch"),
    Ok(None)=>status["progress_refresh_error"]=json!("child checkpoint not yet available"),
    Err(_)=>status["progress_refresh_error"]=json!("child checkpoint could not be read"),
   }
  }
  status
 }
 fn status_value(&self,id:&str)->Res<Value>{
  let raw:Value=read_json(&self.path(id)?)?;
  if raw.get("schema_version").and_then(Value::as_u64)==Some(2){Ok(self.live_status(&self.read(id)?))}
  else{Ok(json!({"job_id":raw.get("job_id"),"status":raw.get("status"),"mode":"gemini_lead","engine":"legacy_python_history","read_only":true,"review":raw.get("review"),"artifacts":raw.get("artifacts")}))}
 }
 fn list(&self)->Res<Vec<Value>>{
  let mut v=vec![];
  for e in fs::read_dir(&self.store).map_err(|e|e.to_string())?{
   let e=e.map_err(|e|e.to_string())?;let id=e.file_name().to_string_lossy().to_string();
   if valid_job(&id)&&e.file_type().map_err(|e|e.to_string())?.is_dir(){
    if let Ok(s)=self.status_value(&id){v.push(s);}
   }
  }
  v.sort_by_key(|x|x["created_at"].as_u64().unwrap_or(0));Ok(v)
 }
 pub(super) fn active(&self)->bool{self.owner.lock().expect("job owner lock").job.is_some()}
 pub(super) fn permits_batch(&self,id:Option<&str>)->bool{
  let owner=self.owner.lock().expect("job owner lock");owner.job.is_none()||id.is_some()&&owner.batch.as_deref()==id
 }
 fn set_batch(&self,id:Option<String>){
  let mut owner=self.owner.lock().expect("job owner lock");
  owner.batch=id;owner.fixed_manifest=None;
 }
 pub(super) fn fixed_width(&self,manifest:&Value,requested:Option<usize>)->Option<usize>{
  self.owner.lock().expect("job owner lock").fixed_width(manifest,requested)
 }
 fn operator_allows(&self,root:&Path)->bool{
  let current=self.manager.current_tools().root().to_path_buf();
  if root==current{return true}
  let policy=self.runtime.reports().parent().and_then(Path::parent).map(|p|p.join("managed-lead-settings.json"));
  let Some(p)=policy else{return false};let Ok(v)=read_json::<Value>(&p)else{return false};
  v.get("allowed_workspace_roots").and_then(Value::as_array).is_some_and(|a|a.iter().filter_map(Value::as_str).filter_map(|p|fs::canonicalize(p).ok()).any(|p|root.starts_with(p)))
 }

 fn required_rules(&self,workspace:&Path,expected:&[String],requested:&[RequiredAcceptanceArg],old:Option<&Request>)->Res<Vec<RequiredAcceptanceRule>>{
  if requested.len()>64{return Err("required acceptance is limited to 64 exact output/preset pairs".into());}
  let mut ordered=requested.to_vec();ordered.sort();
  if ordered.windows(2).any(|p|p[0]==p[1]){return Err("duplicate required acceptance rule".into());}
  if !ordered.is_empty(){
   let mut names=BTreeSet::new();
   if expected.iter().any(|p|!names.insert(p.to_lowercase())){return Err("profiled job expected outputs must be distinct exact paths".into());}
   for rule in &ordered{
    if !expected.contains(&rule.output_path)||!model::valid_id(&rule.preset_id){return Err("required acceptance must name an exact expected output and existing preset ID".into());}
    model::target(workspace,&rule.output_path)?;
    gemlatch::exec::artifact_acceptance_arg(&rule.output_path).map_err(|e|e.to_string())?;
   }
  }
  if let Some(old)=old{
   let old_args:Vec<_>=old.required_acceptance.iter().map(|r|RequiredAcceptanceArg{output_path:r.output_path.clone(),preset_id:r.preset_id.clone()}).collect();
   if old_args!=ordered{return Err("idempotency key reused with different required acceptance profile".into());}
   return Ok(old.required_acceptance.clone());
  }
  if ordered.is_empty(){return Ok(vec![])}
  let ex=self.required_executor(workspace)?;
  ordered.into_iter().map(|r|Ok(RequiredAcceptanceRule{fingerprint:ex.required_preset_fingerprint(&r.preset_id).map_err(|e|e.to_string())?,output_path:r.output_path,preset_id:r.preset_id})).collect()
 }
 fn required_executor(&self,root:&Path)->Res<gemlatch::exec::AllowlistExecutor>{
  gemlatch::exec::AllowlistExecutor::ensure_outside_root(root,&self.manager.allowlist_path).map_err(|e|e.to_string())?;
  gemlatch::exec::AllowlistExecutor::load(root,&self.manager.allowlist_path).map_err(|e|e.to_string())
 }
 fn verify_required_profile(&self,j:&Job)->Res<()>{
  if j.request.required_acceptance.is_empty(){return Ok(())}
  let mut names=BTreeSet::new();
  if j.request.required_acceptance.len()>64||j.request.required_acceptance.iter().any(|r|!j.request.expected_outputs.contains(&r.output_path)||!model::valid_id(&r.preset_id)||!names.insert((&r.output_path,&r.preset_id))){return Err("persisted required acceptance scope is invalid".into());}
  let ex=self.required_executor(&j.request.workspace)?;
  let mut checked:BTreeMap<String,String>=BTreeMap::new();
  for rule in &j.request.required_acceptance{
   let value=if let Some(v)=checked.get(&rule.preset_id){v.clone()}else{
    let v=ex.required_preset_fingerprint(&rule.preset_id).map_err(|e|e.to_string())?;checked.insert(rule.preset_id.clone(),v.clone());v};
   if value!=rule.fingerprint{return Err(format!("required acceptance preset '{}' changed since submission",rule.preset_id));}
  }
  Ok(())
 }
 fn validate_required_plan(&self,j:&Job,p:&Plan)->Res<()>{
  if j.request.required_acceptance.is_empty(){return Ok(())}
  for t in &p.tasks{required_commands(&j.request.required_acceptance,t)?;}
  if p.campaign_complete&&j.request.required_acceptance.iter().any(|r|!j.artifacts.contains_key(&r.output_path)&&!p.tasks.iter().any(|t|t.write_paths.contains(&r.output_path))){
   return Err("completed campaign plan omits a required acceptance output".into());
  }
  Ok(())
 }
 fn task_with_required_acceptance(&self,j:&Job,t:&Task,prompt:String,isolate:bool)->Res<Value>{
  let mut v=model::task_json(t,prompt,isolate,j.request.task_timeout_sec);
  if !j.request.required_acceptance.is_empty()&&!t.write_paths.is_empty(){let commands=required_commands(&j.request.required_acceptance,t)?;if !commands.is_empty(){v["acceptance"]=json!(commands);}}
  Ok(v)
 }
 fn verify_worker_required(&self,j:&Job,tasks:&[Task],items:&[BatchCheckpointItem])->Res<()>{
  if j.request.required_acceptance.is_empty(){return Ok(())}
  self.verify_required_profile(j)?;
  let bus=self.manager.current_tools().task_bus().ok_or("task bus missing for required receipt")?;
  for t in tasks{
   let wanted=j.request.required_acceptance.iter().filter(|r|t.write_paths.contains(&r.output_path)).map(|r|Ok(format!("preset:{} {}",r.preset_id,gemlatch::exec::artifact_acceptance_arg(&r.output_path).map_err(|e|e.to_string())?))).collect::<Res<Vec<_>>>()?;
   if wanted.is_empty(){continue}
   let i=items.iter().find(|i|i.id==t.id).ok_or("missing required acceptance worker item")?;
   let id=i.task_id.as_deref().ok_or("missing required acceptance task ID")?;
   let snap=bus.get_task(id).map_err(|e|e.to_string())?;
   let task=&snap.task;
   let latest=task.acceptance_history.last().ok_or("required worker acceptance receipt absent")?;
   if !confirmed_complete(i)||i.send_phase!="sent"||task.task_id!=id||!task.managed||task.batch_index!=Some(i.index)||task.status!=gemlatch::task_bus::TaskStatus::Completed||
      task.acceptance_pending.is_some()||task.acceptance_attempts!=latest.attempt||!latest.passed||task.report.as_ref().and_then(|r|r.acceptance_passed)!=Some(true)||
      wanted.iter().any(|c|!task.acceptance_commands.contains(c)||latest.results.iter().filter(|r|r.command==*c).count()!=1||!latest.results.iter().any(|r|r.command==*c&&r.passed&&r.exit_code==Some(0)&&!r.timed_out)){
     return Err(format!("required acceptance receipt missing or failed for task {}",t.id));
   }
  }
  Ok(())
 }
 async fn collect_required(&self,j:&mut Job,snap:&Snapshot,tasks:&[Task],items:&[BatchCheckpointItem],isolated:bool)->Res<Vec<Delivery>>{
  self.verify_worker_required(j,tasks,items)?;
  let snapshot=snap.clone();let ts=tasks.to_vec();let item_copy=items.to_vec();
  let ds=tokio::task::spawn_blocking(move||staging::collect(&snapshot,&ts,&item_copy,isolated)).await.map_err(|e|e.to_string())??;
  if j.request.required_acceptance.is_empty(){return Ok(ds)}
  for t in tasks{
   let rules:Vec<_>=j.request.required_acceptance.iter().filter(|r|t.write_paths.contains(&r.output_path)).cloned().collect();
   if rules.is_empty(){continue}
   self.check_cancel(j)?;
   let tid=items.iter().find(|i|i.id==t.id).and_then(|i|i.task_id.clone()).ok_or("missing required acceptance task ID")?;
   let files:Vec<_>=ds.iter().filter(|d|t.write_paths.contains(&d.path)).cloned().collect();
   if files.len()!=t.write_paths.len(){return Err("required acceptance delivery set mismatch".into());}
   let root=j.request.workspace.clone();let rule_copy=rules.clone();let tid_copy=tid.clone();let file_copy=files.clone();
   let allow=self.manager.allowlist_path.clone();let cancel=self.shutdown.child_token();
   let receipts=tokio::task::spawn_blocking(move||{
    let runtime=tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e|e.to_string())?;
    runtime.block_on(native_artifact_acceptance(&root,&allow,&file_copy,&rule_copy,&tid_copy,cancel))
   }).await.map_err(|e|e.to_string())??;
   self.check_cancel(j)?;
   for (path,preset,receipt) in receipts{j.required_acceptance_receipts.entry(path).or_default().insert(preset,receipt);}
   self.save(j)?;
  }
  self.verify_delivery_receipts(j,&ds)?;
  Ok(ds)
 }
 fn verify_delivery_receipts(&self,j:&Job,files:&[Delivery])->Res<()>{
  if j.request.required_acceptance.is_empty(){return Ok(())}
  self.verify_required_profile(j)?;
  for d in files{
   let rules:Vec<_>=j.request.required_acceptance.iter().filter(|r|r.output_path==d.path).collect();
   if rules.is_empty(){continue}
   if model::hash_file(&d.source)?!=d.sha256{return Err("required validated delivery changed before publishing".into());}
   for rule in rules{
    if j.required_acceptance_receipts.get(&d.path).and_then(|rs|rs.get(&rule.preset_id)).is_none_or(|r|r.artifact_sha256!=d.sha256||r.preset_fingerprint!=rule.fingerprint){
     return Err(format!("required artifact acceptance receipt absent for {} ({})",d.path,rule.preset_id));
    }
   }
  }
  Ok(())
 }

 fn verify_published_required(&self,j:&Job,tasks:&[Task])->Res<()>{
  if j.request.required_acceptance.is_empty(){return Ok(())}
  self.verify_required_profile(j)?;
  for rule in j.request.required_acceptance.iter().filter(|r|tasks.iter().any(|t|t.write_paths.contains(&r.output_path))){
   let artifact=j.artifacts.get(&rule.output_path).ok_or("required published artifact absent")?;
   let path=model::target(&j.request.workspace,&rule.output_path)?;
   if model::hash_file(&path)?!=artifact.sha256||j.required_acceptance_receipts.get(&rule.output_path).and_then(|rs|rs.get(&rule.preset_id)).is_none_or(|r|r.artifact_sha256!=artifact.sha256||r.preset_fingerprint!=rule.fingerprint){
    return Err("required published artifact validation receipt or actual bytes changed before review".into());
   }
  }
  Ok(())
 }

 fn verify_final_acceptance(&self,j:&Job)->Res<()>{
  if j.request.required_acceptance.is_empty(){return Ok(())}
  self.verify_required_profile(j)?;
  for rule in &j.request.required_acceptance{
   let artifact=j.artifacts.get(&rule.output_path).ok_or("required validated artifact absent")?;
   if j.required_acceptance_receipts.get(&rule.output_path).and_then(|rs|rs.get(&rule.preset_id)).is_none_or(|r|r.artifact_sha256!=artifact.sha256||r.preset_fingerprint!=rule.fingerprint){
     return Err("required final artifact acceptance receipt does not match delivered bytes".into());
   }
  }
  Ok(())
 }

 fn submit(&self,args:SubmitArgs)->Res<Value>{
  if args.prompt.trim().is_empty()||args.prompt.len()>model::MAX_PROMPT_BYTES||!(1..=4).contains(&args.max_parallel)||!(1..=model::MAX_ROUNDS).contains(&args.max_rounds)||args.task_timeout_sec.is_some_and(|v|!(60..=model::MAX_TASK_TIMEOUT_SEC).contains(&v)){return Err("invalid prompt, concurrency, campaign round budget, or task timeout".into());}
  if args.idempotency_key.as_ref().is_some_and(|s|s.is_empty()||s.len()>180||s.chars().any(char::is_control)){return Err("invalid idempotency key".into());}
  let id=if let Some(k)=&args.idempotency_key{format!("j_{}",&model::hash(k.as_bytes())[..20])}else{format!("j_{}",&model::hash(format!("{}-{}-{:?}",args.prompt,now(),SystemTime::now()).as_bytes())[..20])};
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;
  let path=self.path(&id)?;
  let old=if path.exists(){Some(self.read(&id)?)}else{None};
  let workspace=if let Some(ws)=args.workspace {fs::canonicalize(ws).map_err(|e|e.to_string())?}else if let Some(o)=&old{o.request.workspace.clone()}else if self.active()||self.manager.current_tools().task_bus().is_some_and(|b|b.active_task_count()>0){return Err("explicit workspace required while gateway is busy".into())}else{self.manager.current_tools().root().to_path_buf()};
  if !workspace.is_dir()||(!self.operator_allows(&workspace)&&old.is_none()){return Err("workspace not in operator-authorized job roots".into());}
  for p in &args.expected_outputs{model::target(&workspace,p)?;}
  let task_timeout_sec=args.task_timeout_sec.or_else(||old.as_ref().map(|o|o.request.task_timeout_sec)).unwrap_or_else(timeout_default);
  let required_acceptance=self.required_rules(&workspace,&args.expected_outputs,&args.required_acceptance,old.as_ref().map(|o|&o.request))?;
  let req=Request{prompt:args.prompt,workspace,max_parallel:args.max_parallel,max_rounds:args.max_rounds,task_timeout_sec,expected_outputs:args.expected_outputs,required_acceptance};
  if let Some(o)=old{if o.request!=req{return Err("idempotency key reused with different request".into());}if !terminal(&o.status){self.wake.notify_one();}return Ok(o.status())}
  let j=Job{schema_version:2,job_id:id,request:req,status:"queued".into(),dispatch_policy:1,prompt_version:model::CURRENT_PROMPT_VERSION,revision:1,created_at:now(),updated_at:now(),cancel_requested:false,retry_unsent:false,prior_root:None,workspace_restore:None,active_stage:None,error:None,round:0,wave:0,plan:None,done_tasks:BTreeSet::new(),stages:BTreeMap::new(),works:BTreeMap::new(),artifacts:BTreeMap::new(),round_history:vec![],reviews:BTreeMap::new(),final_review:None,corrections:BTreeMap::new(),required_acceptance_receipts:BTreeMap::new()};
  atomic(&path,&j)?;self.wake.notify_one();self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(j.status())
 }
 fn cancel(&self,id:&str)->Res<Value>{
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;let mut j=self.read(id)?;
  if matches!(j.status.as_str(),"completed"|"cancelled"){return Ok(j.status());}
  j.cancel_requested=true;
  if j.active_stage.is_none()&&j.status=="queued"{j.status="cancelled".into();}else{j.status="cancelling".into();}
  j.revision+=1;j.updated_at=now();atomic(&self.path(id)?,&j)?;self.wake.notify_one();self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(j.status())
 }
 fn resume_preview(&self,j:&Job)->Res<(bool,String)>{
  if let Err(reason)=model::validate_prompt_version(j.prompt_version).and_then(|_|self.verify_required_profile(j)){return Ok((false,reason));}
  if j.cancel_requested||!matches!(j.status.as_str(),"paused"|"failed"){return Ok((false,"only paused/failed, non-cancelled native jobs can resume".into()));}
  if let Some(s)=j.active_stage.as_ref().and_then(|name|j.stages.get(name)){
   if let Some(proof)=&s.recovery{return Ok(match self.recovered_stage(j,j.active_stage.as_deref().unwrap_or_default(),proof){Ok(_)=>(true,"native delivery recovery verified; reattach original stage without replay".into()),Err(e)=>(false,e)});}
   if let Some(a)=&s.unconfirmed_recovery{
    match self.verify_unconfirmed_adoption(j,j.active_stage.as_deref().unwrap_or_default(),a){
     Err(e)=>return Ok((false,e)),
     Ok(cp) if s.batch_id==a.proof.batch_id=>return Ok((cp.status=="completed","exact native finish reattached, no sent task replay".into())),
     Ok(_)=>{}
    }
   }
   if let Some(cp)=self.runtime.batch_progress(&s.batch_id).map_err(|e|e.to_string())?{
    if child_stopping(&cp)&&self.child_inflight(&cp)?{return Ok((false,"child dispatch stopped; original workers are still draining; no replay".into()));}
    if cp.status=="completed"||matches!(cp.status.as_str(),"queued"|"running"){return Ok((true,"reattach the same batch; never resend delivered work".into()));}
    if safe_partial(&cp){return Ok((true,"preserve successful items and retry only provably unsent items after verified cancellation".into()));}
    if let Some(c)=j.active_stage.as_ref().and_then(|n|j.corrections.get(n)){
     if let Some(snap)=j.active_stage.as_ref().and_then(|n|j.works.get(n)).and_then(|w|w.snapshot.as_ref()){
      if c.batch_id==cp.batch_id&&RuntimeState::batch_state_token(&cp)==c.batch_token
          &&model::hash_file(&c.failed_report).ok().as_ref()==Some(&c.failed_report_hash)
          &&correction_items(&cp,&c.failed_id,&snap.base).is_ok() {
       return Ok((true,"continue previously authorized distinct correction; never replay original child".into()));
      }
     }
    }
    return Ok((false,"child batch contains sent/completed/ambiguous items; recover exact existing batch first, no replay".into()));
   }else if !missing_checkpoint_safe_to_admit(s){return Ok((false,"child checkpoint missing after possible admission; reconcile durable receipts, no replay".into()));}
  }
  Ok((true,"no submitted child requiring replay; continue from persisted checkpoint".into()))
 }
 fn resume(&self,id:&str,dry_run:bool,revision:Option<u64>)->Res<Value>{
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;let mut j=self.read(id)?;
  if self.owner.lock().expect("job owner lock").job.as_deref()==Some(id){return Err("job runner is still reconciling; wait before resuming".into());}
  let (allowed,reason)=self.resume_preview(&j)?;
  if dry_run{return Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":allowed,"reason":reason}));}
  if !allowed||revision!=Some(j.revision){return Err(format!("resume refused: {reason}; obtain current dry-run revision"));}
  j.status="queued".into();j.error=None;j.retry_unsent=true;j.revision+=1;j.updated_at=now();atomic(&self.path(id)?,&j)?;
  self.wake.notify_one();self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(j.status())
 }
 fn execution_cap(&self,j:&Job)->usize{j.request.max_parallel.min(self.manager.max_global_workers).min(4)}
 fn execution_queue(&self,j:&Job,plan:&Plan)->Vec<Task>{
  if j.dispatch_policy==1{model::whole_task_queue(plan,&j.done_tasks)}
  else{model::wave(plan,&j.done_tasks,self.execution_cap(j))}
 }
 fn work_parallel(&self,j:&Job,count:usize)->usize{
  if j.dispatch_policy==1{self.execution_cap(j).min(count)}else{count}
 }
 fn whole_worker_prompt(&self,j:&Job,t:&Task)->String{
  let shared=j.plan.as_ref().map(|p|p.shared_requirements.as_str()).unwrap_or("");
  format!("OWN THIS COMPLETE DELIVERABLE end-to-end in one long-lived Task-mode conversation. Read the whole relevant source/context, plan your internal steps, call MCP directly, create/modify the permitted outputs, run objective checks and correct issues before reporting. Do not hand off internal steps or make incremental completion claims. Use the exact isolated input context and output fence.\nORIGINAL USER REQUEST (complete):\n{}\nSHARED GLOBAL REQUIREMENTS (apply across all deliverables):\n{}\nASSIGNED COMPLETE DELIVERABLE:\n{}\nInput file/directory scopes: {}\nExact output files: {}\nEnd-to-end acceptance: {}",j.request.prompt,shared,t.prompt,t.read_paths.join(", "),t.write_paths.join(", "),t.acceptance_note)
 }
 fn correction_tasks(&self,j:&Job,stage:&str)->Res<Vec<Task>>{
  let label=format!("c{}-w{}",j.round,j.wave);
  let plan=j.plan.as_ref().ok_or("missing original plan")?;
  let mut pending=self.execution_queue(j,plan);
  if stage==label{return Ok(pending);}
  let attempt=stage.strip_prefix(&format!("{label}-repair")).and_then(|s|s.parse::<u32>().ok()).filter(|n|*n<=1).ok_or("not an original write or bounded review repair stage")?;
  for n in 0..=attempt{
   let mut next=vec![];let mut fixes=vec![];
   for t in &pending{
    let r=j.reviews.get(&format!("{label}-{}-v{n}",t.id)).ok_or("missing prior independent review")?.clone();
    let verdict=model::validate_review(r,&t.write_paths)?;
    match verdict.verdict.as_str(){
     "pass"=>{},
     "revise"=>{let mut correction=t.clone();correction.prompt=format!("Repair independent review: {}. {}",verdict.summary,verdict.repair_prompt);correction.write_paths=verdict.write_paths;fixes.push(correction);next.push(t.clone());},
     _=>return Err("prior review blocked; cannot repair".into())
    }
   }
   if n==attempt{return Ok(fixes);}
   pending=next;
  }
  Err("invalid repair attempt".into())
 }
 fn verify_corrected_inputs(&self,j:&Job,snap:&Snapshot,task:&Task,inputs:&[CorrectedInput])->Res<Vec<Artifact>>{
  if inputs.len()>16{return Err("operator correction input scope exceeds 16 files".into());}
  let mut seen=BTreeSet::new();let mut out=vec![];
  for i in inputs{
   if !seen.insert(&i.path)||!task.read_paths.iter().any(|scope|model::is_input_scope(&i.path,scope))||task.write_paths.contains(&i.path)||i.before_sha256==i.after_sha256{return Err("corrected input is not a distinct original read-only task input".into());}
   let before=model::target(&snap.path,&i.path)?;
   if model::hash_file(&before)?!=i.before_sha256{return Err("corrected input original snapshot hash mismatch".into());}
   if j.artifacts.get(&i.path).is_some_and(|a|a.sha256!=i.before_sha256&&a.sha256!=i.after_sha256){return Err("corrected input prior published artifact hash mismatch".into());}
   let after=model::artifact(&j.request.workspace,&i.path)?;
   if after.sha256!=i.after_sha256{return Err("corrected input current hash mismatch".into());}
   out.push(after);
  }
  Ok(out)
 }

 fn delivery_recovery_candidate(&self,j:&Job,name:&str,tid:&str)->Res<(DeliveryRecovery,BatchCheckpoint)>{
  use gemlatch::{delegate::DelegateReport,task_bus::TaskStatus,runtime_state::worker_may_be_alive};
  model::validate_prompt_version(j.prompt_version)?;self.verify_required_profile(j)?;
  if j.cancel_requested||j.corrections.contains_key(name){return Err("cancelled or corrected stage cannot adopt recovery".into());}
  let saved=j.stages.get(name).ok_or("missing original stage")?;
  let snap=j.works.get(name).and_then(|w|w.snapshot.as_ref()).ok_or("missing original snapshot")?;
  if !saved.preserved.is_empty()||saved.workspace!=snap.path||saved.admission.as_deref()!=Some("confirmed"){return Err("original stage identity mismatch".into());}
  let cp=self.runtime.batch_progress(&saved.batch_id).map_err(|e|e.to_string())?.ok_or("missing original checkpoint")?;
  if cp.batch_id!=saved.batch_id||cp.workspace_root.as_ref().and_then(|p|fs::canonicalize(p).ok()).as_ref()!=Some(&snap.path)||
      cp.scheduler_pid.is_none_or(|pid|worker_may_be_alive(pid,cp.scheduler_identity.as_deref()))||
      cp.items.iter().any(|i|i.worker_pid.is_none_or(|pid|worker_may_be_alive(pid,i.process_identity.as_deref()))){
      return Err("original batch identity or dead-worker proof incomplete".into());
  }
  let old=recovery_items(&cp,tid,&snap.base)?;
  let tasks=self.correction_tasks(j,name)?;
  let ids:BTreeSet<_>=tasks.iter().map(|t|t.id.as_str()).collect();
  if tasks.len()!=cp.items.len()||cp.items.iter().any(|i|!ids.contains(i.id.as_str()))||tasks.iter().any(|t|t.write_paths.is_empty()){return Err("original plan/write set mismatch".into());}
  let task=tasks.iter().find(|t|t.id==old.id).ok_or("missing original task scope")?;
  let tools=self.manager.current_tools();let bus=tools.task_bus().ok_or("task bus unavailable")?;
  if bus.active_task_count()!=0||bus.in_flight_calls()!=0||self.active_batches(None)?||!self.runtime.all_leases().map_err(|e|e.to_string())?.is_empty(){return Err("gateway still has active or retained work; complete native task recovery first".into());}
  let snap_task=bus.get_task(tid).map_err(|e|e.to_string())?;
  if !snap_task.task.managed||snap_task.task.task_id!=tid||snap_task.task.batch_id.as_deref()!=Some(cp.batch_id.as_str())||snap_task.task.batch_index!=Some(old.index)||
      snap_task.task.status!=TaskStatus::Completed||snap_task.task.isolation_branch!=old.isolation_branch||
      snap_task.mcp_heartbeat.in_flight_calls!=0||snap_task.mcp_heartbeat.acceptance_in_flight!=0{
      return Err("terminal task identity, completion or call proof mismatch".into());
  }

  let dir=self.runtime.reports().join("recovery").join(tid);
  let archive_path=dir.join("delivery-incomplete-evidence.json");
  let archived=gemlatch::budgets::read_file(&archive_path,gemlatch::budgets::REPORT_BYTES).map_err(|e|format!("native retained lease archive missing: {e}"))?;
  let av:Value=serde_json::from_slice(&archived).map_err(|e|e.to_string())?;
  let lease:gemlatch::runtime_state::Lease=serde_json::from_value(av["lease"].clone()).map_err(|e|e.to_string())?;
  let iso_old=lease.isolation.as_ref().ok_or("archived lease lacks isolation")?;
  let plain=|p:&Path|gemlatch::sandbox::strip_verbatim_prefix(p);
  if lease.task_id!=tid||plain(&lease.original_root)!=plain(&snap.path)||plain(&iso_old.repo_root)!=plain(&snap.path)||
     iso_old.base!=snap.base||Some(iso_old.branch.as_str())!=old.isolation_branch.as_deref()||iso_old.export_patch_only||
     old.retained_worktree.as_ref().map(|p|plain(p)).as_ref()!=Some(&plain(&iso_old.worktree_path))||
     !plain(&lease.active_root).starts_with(plain(&iso_old.worktree_path))||
     lease.worker_pid.is_some_and(|pid|worker_may_be_alive(pid,old.process_identity.as_deref()))||
     iso_old.worktree_path.exists(){return Err("archived retained lease identity or cleanup mismatch".into());}
  for (file,key) in [("delivery-incomplete-full.json","full_sha256"),("delivery-incomplete-compact.json","compact_sha256")]{
   let p=dir.join(file);
   if !fs::symlink_metadata(&p).map_err(|e|e.to_string())?.file_type().is_file(){return Err("invalid original report archive".into());}
   let bytes=gemlatch::budgets::read_file(&p,gemlatch::budgets::REPORT_BYTES).map_err(|e|e.to_string())?;
   if av[key].as_str()!=Some(model::hash(&bytes).as_str()){return Err("original incomplete report archive hash mismatch".into());}
   let r:DelegateReport=serde_json::from_slice(&bytes).map_err(|e|e.to_string())?;
   if r.task_id!=tid||r.status!=TaskStatus::Completed||r.exit_code!=gemlatch::delegate::EXIT_LOCAL_ERROR||r.exit_reason!="delivery_incomplete"||
      r.send_phase.as_deref()!=Some("sent")||r.action_required.as_deref()!=Some("Delivery incomplete. Inspect preservation_error and the retained worktree before recovery.")||
      r.report_copy_error.is_some()||r.report_copy_pending_since.is_some()||
      r.isolation.as_ref().is_none_or(|v|v.artifact_status.as_deref()!=Some("worktree_retained")||v.retained_worktree.as_ref().map(|p|plain(p)).as_ref()!=Some(&plain(&iso_old.worktree_path))||
           v.preservation_error.is_none()||v.isolation_branch!=iso_old.branch){return Err("archived report does not prove exact retained sent delivery".into());}
  }
  let path=self.runtime.full_report_path(tid).map_err(|e|e.to_string())?;
  if !fs::symlink_metadata(&path).map_err(|e|e.to_string())?.file_type().is_file(){return Err("recovered report is not a regular file".into());}
  let path=fs::canonicalize(path).map_err(|e|e.to_string())?;
  let same_path=|p:Option<&str>|p.and_then(|p|fs::canonicalize(p).ok()).as_ref()==Some(&path);
  if !same_path(old.report_path.as_deref())||!path.starts_with(self.runtime.reports()){return Err("original report identity mismatch".into());}
  let bytes=gemlatch::budgets::read_file(&path,gemlatch::budgets::REPORT_BYTES).map_err(|e|e.to_string())?;
  let full:DelegateReport=serde_json::from_slice(&bytes).map_err(|e|e.to_string())?;
  let compact=self.runtime.completed_report(tid).map_err(|e|e.to_string())?.ok_or("missing native recovered receipt")?;
  let iso=full.isolation.as_ref().ok_or("missing native isolation recovery")?;
  let sha=iso.commit_sha.as_ref().ok_or("native recovery has no verified commit")?;
  let tree=iso.delivery_tree.as_ref().ok_or("native recovery has no verified delivery tree")?;
  let matching=|r:&DelegateReport|r.task_id==tid&&r.status==TaskStatus::Completed&&r.exit_code==0&&r.exit_reason=="completed"&&
      r.send_phase.as_deref()==Some("sent")&&r.action_required.is_none()&&!r.partial_output&&r.report_copy_error.is_none()&&r.report_copy_pending_since.is_none()&&
      same_path(r.report_path.as_deref())&&r.target_id==full.target_id&&r.chat_url==full.chat_url&&
      r.isolation.as_ref().is_some_and(|v|v.artifact_status.as_deref()==Some("verified")&&v.retained_worktree.is_none()&&v.preservation_error.is_none()&&
         Some(v.isolation_branch.as_str())==old.isolation_branch.as_deref()&&v.commit_sha.as_ref()==Some(sha)&&v.delivery_tree.as_ref()==Some(tree));
  if !matching(&full)||!matching(&compact)||old.target_id.as_ref().is_some_and(|id|full.target_id.as_ref()!=Some(id)){return Err("native recovered report is not verified terminal evidence".into());}
  let hashes=staging::verify_recovered_commit(snap,task,tid,sha,tree,&j.request.workspace)?;
  let proof=DeliveryRecovery{batch_id:cp.batch_id.clone(),batch_token:RuntimeState::batch_state_token(&cp),item_id:old.id.clone(),task_id:tid.into(),report_path:path,
       report_sha256:model::hash(&bytes),commit_sha:sha.clone(),delivery_tree:tree.clone(),archive_sha256:model::hash(&archived),output_hashes:hashes};
  let mut composite=cp;
  let item=composite.items.iter_mut().find(|i|i.task_id.as_deref()==Some(tid)).ok_or("missing recovered item")?;
  item.status="completed".into();item.exit_code=Some(0);item.exit_reason=Some("completed".into());item.artifact_status=Some("verified".into());item.commit_sha=Some(sha.clone());
  item.retained_worktree=None;item.worktree_path=None;item.error=None;item.summary=Some("Native delivery recovered; quality review pending".into());
  composite.status="completed".into();
  self.verify_worker_required(j,&tasks,&composite.items)?;
  self.report(&composite,&saved.workspace)?;
  Ok((proof,composite))
 }
 fn unconfirmed_finish_candidate(&self,j:&Job,name:&str,tid:&str,original_batch:&str)->Res<(DeliveryRecovery,BatchCheckpoint)>{
  use gemlatch::{delegate::DelegateReport,task_bus::TaskStatus,runtime_state::worker_may_be_alive};
  model::validate_prompt_version(j.prompt_version)?;
  if j.cancel_requested||j.corrections.contains_key(name){return Err("cancelled or corrected stage cannot reconcile unconfirmed finish".into());}
  let saved=j.stages.get(name).ok_or("missing original stage")?;
  let snap=j.works.get(name).and_then(|w|w.snapshot.as_ref()).ok_or("missing original snapshot")?;
  if saved.workspace!=snap.path||saved.recovery.is_some(){return Err("original stage identity mismatch".into());}
  let mut cp=self.runtime.batch_progress(original_batch).map_err(|e|e.to_string())?.ok_or("missing original checkpoint")?;
  if cp.batch_id!=original_batch||cp.workspace_root.as_ref().and_then(|p|fs::canonicalize(p).ok()).as_ref()!=Some(&snap.path)||
      cp.scheduler_pid.is_none_or(|pid|worker_may_be_alive(pid,cp.scheduler_identity.as_deref()))||
      cp.items.iter().any(|i|i.task_id.is_some()&&i.worker_pid.is_none_or(|pid|worker_may_be_alive(pid,i.process_identity.as_deref()))){
   return Err("original batch or dead-worker proof incomplete".into());
  }
  let old=exact_unconfirmed_items(&cp,tid,&snap.base)?;
  let original_token=RuntimeState::batch_state_token(&cp);
  let tasks=self.correction_tasks(j,name)?;
  let ids:BTreeSet<_>=tasks.iter().map(|t|t.id.as_str()).collect();
  if tasks.len()!=cp.items.len()||cp.items.iter().any(|i|!ids.contains(i.id.as_str()))||tasks.iter().any(|t|t.write_paths.is_empty()){
   return Err("original plan/write set mismatch".into());
  }
  let tools=self.manager.current_tools();let bus=tools.task_bus().ok_or("task bus unavailable")?;
  let task=bus.get_task(tid).map_err(|e|e.to_string())?;
  let recovered=super::unconfirmed_finish::verify(&self.runtime,&cp,&old,&task)?;
  let iso=recovered.report.isolation.as_ref().ok_or("missing recovered isolation")?;
  let sha=iso.commit_sha.clone().ok_or("missing recovered commit")?;
  let tree=iso.delivery_tree.clone().ok_or("missing recovered tree")?;
  let item=cp.items.iter_mut().find(|i|i.task_id.as_deref()==Some(tid)).ok_or("missing recovered item")?;
  item.status="completed".into();item.exit_code=Some(0);item.exit_reason=Some("completed".into());item.artifact_status=Some("verified".into());item.commit_sha=Some(sha.clone());
  item.report_path=Some(recovered.report_path.display().to_string());item.isolation_branch=Some(iso.isolation_branch.clone());
  item.retained_worktree=None;item.worktree_path=None;item.error=None;item.summary=Some("Native finish recovered; independent quality review pending".into());
  let mut outputs=BTreeMap::new();
  let mut success=cp.clone();success.items.retain(confirmed_complete);
  let reports=self.report(&success,&snap.path)?;
  for (i,r) in success.items.iter().zip(&reports){
   let t=tasks.iter().find(|t|t.id==i.id).ok_or("original complete task scope missing")?;
   let full:DelegateReport=read_json(&r.report_path)?;
   let iso=full.isolation.as_ref().ok_or("missing verified sibling isolation")?;
   let commit=i.commit_sha.as_deref().ok_or("missing verified sibling commit")?;
   let delivery_tree=iso.delivery_tree.as_deref().ok_or("missing verified sibling tree")?;
   if full.task_id!=r.task_id||full.status!=TaskStatus::Completed||full.exit_code!=0||full.exit_reason!="completed"||
      full.send_phase.as_deref()!=Some("sent")||full.action_required.is_some()||full.partial_output||full.report_copy_pending_since.is_some()||full.report_copy_error.is_some()||
      iso.artifact_status.as_deref()!=Some("verified")||iso.retained_worktree.is_some()||iso.preservation_error.is_some()||
      iso.commit_sha.as_deref()!=Some(commit)||Some(iso.isolation_branch.as_str())!=i.isolation_branch.as_deref()||
      i.target_id.as_ref().is_some_and(|target|full.target_id.as_ref()!=Some(target))||self.runtime.lease_for(&r.task_id).map_err(|e|e.to_string())?.is_some(){
    return Err("original sibling does not have verified terminal delivery".into());
   }
   for (path,hash) in staging::verify_recovered_commit(snap,t,&r.task_id,commit,delivery_tree,&j.request.workspace)?{
    if outputs.insert(path,hash).is_some(){return Err("overlapping original output scopes".into());}
   }
  }
  let proof=DeliveryRecovery{batch_id:original_batch.into(),batch_token:original_token,item_id:old.id,task_id:tid.into(),
      report_path:recovered.report_path,report_sha256:recovered.report_sha256,commit_sha:sha,delivery_tree:tree,archive_sha256:recovered.archive_sha256,output_hashes:outputs};
  if cp.items.iter().all(confirmed_complete){cp.status="completed".into();cp.paused_reason=None;}
  Ok((proof,cp))
 }
 fn verify_unconfirmed_adoption(&self,j:&Job,name:&str,a:&UnconfirmedFinishAdoption)->Res<BatchCheckpoint>{
  let (proof,cp)=self.unconfirmed_finish_candidate(j,name,&a.proof.task_id,&a.proof.batch_id)?;
  if proof!=a.proof{return Err("unconfirmed finish recovery evidence changed; no replay".into());}
  Ok(cp)
 }
 fn recover_unconfirmed_finish(&self,id:&str,tid:&str,dry_run:bool,revision:Option<u64>,token:Option<&str>,notes:&str)->Res<Value>{
  if notes.len()>4000{return Err("operator QA evidence exceeds 4000 bytes".into());}
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;let mut j=self.read(id)?;
  if let Some((name,a))=j.stages.iter().find_map(|(name,s)|s.unconfirmed_recovery.as_ref().filter(|a|a.proof.task_id==tid).map(|a|(name,a))){
   let actual=a.token()?;
   if !dry_run&&(token!=Some(actual.as_str())||notes!=a.review_notes){return Err("existing unconfirmed finish adoption token/evidence mismatch".into());}
   return Ok(json!({"job_id":id,"revision":j.revision,"status":j.status,"dry_run":dry_run,"allowed":false,"already_adopted":true,"stage":name,"delivery_token":actual,"reason":"native finish already adopted; inspect job status or safe resume"}));
  }
  let candidate=(||->Res<(String,UnconfirmedFinishAdoption,BatchCheckpoint)>{
   if j.status!="paused"||j.cancel_requested||self.active(){return Err("unconfirmed finish adoption requires idle paused job".into());}
   let name=j.active_stage.as_ref().ok_or("missing active stage")?;
   let work=j.works.get(name).ok_or("missing original work")?;
   let saved=j.stages.get(name).ok_or("missing original stage")?;
   if work.published||work.deliveries.is_some()||saved.done||saved.recovery.is_some()||saved.unconfirmed_recovery.is_some()||
      !saved.preserved.is_empty()||saved.admission.as_deref()!=Some("confirmed"){return Err("stage already recovered, staged or retried".into());}
   let tools=self.manager.current_tools();let bus=tools.task_bus().ok_or("task bus unavailable")?;
   if bus.active_task_count()!=0||bus.in_flight_calls()!=0||self.active_batches(None)?||!self.runtime.all_leases().map_err(|e|e.to_string())?.is_empty(){
    return Err("gateway still has active or retained work; complete native recovery first".into());
   }
   let (proof,cp)=self.unconfirmed_finish_candidate(&j,name,tid,&saved.batch_id)?;
   Ok((name.clone(),UnconfirmedFinishAdoption{proof,review_notes:notes.into()},cp))
  })();
  let (name,adoption,cp)=match candidate{Ok(v)=>v,Err(e)=>return if dry_run{Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":false,"reason":e}))}else{Err(e)}};
  let actual=adoption.token()?;
  let completed:Vec<_>=cp.items.iter().filter(|i|confirmed_complete(i)).cloned().collect();
  let remaining:Vec<_>=cp.items.iter().filter(|i|!confirmed_complete(i)).map(|i|i.id.clone()).collect();
  if dry_run{return Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":true,"stage":name,"task_id":tid,
    "batch_state_token":adoption.proof.batch_token,"delivery_token":actual,"report_sha256":adoption.proof.report_sha256,
    "archive_sha256":adoption.proof.archive_sha256,"commit_sha":adoption.proof.commit_sha,"output_hashes":adoption.proof.output_hashes,
    "preserved_items":completed.iter().map(|i|&i.id).collect::<Vec<_>>(),"retry_only_unsent":remaining,"review_notes":adoption.review_notes,
    "reason":"exact native finish recovered; original sent work never replayed. Delivery proof is not quality acceptance; independent review required"}));}
  if revision!=Some(j.revision)||token!=Some(actual.as_str()){return Err("unconfirmed finish adoption refused: obtain current dry-run revision and exact evidence token".into());}
  let s=j.stages.get_mut(&name).ok_or("missing original stage")?;
  if !remaining.is_empty(){
   let attempt=s.attempt+1;if attempt>3{return Err("safe child retry budget exhausted".into());}
   let batch_id=format!("{}-{name}-r{attempt}",j.job_id);
   if !model::valid_id(&batch_id)||self.runtime.batch_progress(&batch_id).map_err(|e|e.to_string())?.is_some(){return Err("retry batch identity already exists or invalid; no replay".into());}
   s.preserved=completed;s.attempt=attempt;s.batch_id=batch_id;s.admission=Some("not_attempted".into());s.progress=Value::Null;
  }
  s.unconfirmed_recovery=Some(adoption);
  j.status="queued".into();j.error=None;j.retry_unsent=false;j.revision+=1;j.updated_at=now();atomic(&self.path(id)?,&j)?;
  self.wake.notify_one();self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(j.status())
 }
 fn recover_delivery_with_notes(&self,id:&str,tid:&str,dry_run:bool,revision:Option<u64>,token:Option<&str>,notes:&str)->Res<Value>{
  let j=self.read(id)?;
  let unconfirmed=j.stages.values().any(|s|s.unconfirmed_recovery.as_ref().is_some_and(|a|a.proof.task_id==tid))||
   j.active_stage.as_ref().and_then(|n|j.stages.get(n)).and_then(|s|self.runtime.batch_progress(&s.batch_id).ok().flatten())
       .is_some_and(|cp|cp.items.iter().any(|i|i.task_id.as_deref()==Some(tid)&&super::unconfirmed_finish::transport_item(i)));
  if unconfirmed{self.recover_unconfirmed_finish(id,tid,dry_run,revision,token,notes)}
  else if !notes.is_empty(){Err("QA notes require exact unconfirmed-finish adoption".into())}
  else{self.recover_delivery(id,tid,dry_run,revision,token)}
 }
 fn recovered_stage(&self,j:&Job,name:&str,proof:&DeliveryRecovery)->Res<BatchCheckpoint>{
  let (current,cp)=self.delivery_recovery_candidate(j,name,&proof.task_id)?;
  if &current!=proof{return Err("native delivery recovery evidence changed; no replay".into());}
  Ok(cp)
 }
 fn recover_delivery(&self,id:&str,tid:&str,dry_run:bool,revision:Option<u64>,token:Option<&str>)->Res<Value>{
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;let mut j=self.read(id)?;
  if let Some((name,proof))=j.stages.iter().find_map(|(name,s)|s.recovery.as_ref().filter(|v|v.task_id==tid).map(|v|(name,v))){
   let actual=proof.token()?;
   if !dry_run&&token!=Some(actual.as_str()){return Err("existing delivery recovery token mismatch".into());}
   return Ok(json!({"job_id":id,"revision":j.revision,"status":j.status,"dry_run":dry_run,"allowed":false,"already_adopted":true,"stage":name,"delivery_token":actual,"reason":"native recovery already adopted; inspect job status or safe resume"}));
  }
  let candidate=(||->Res<(String,DeliveryRecovery)>{
   if j.status!="paused"||j.cancel_requested||self.active(){return Err("delivery adoption requires idle gateway and paused noncancelled job".into());}
   let name=j.active_stage.as_ref().ok_or("missing active stage")?;
   let work=j.works.get(name).ok_or("missing original work")?;
   if work.published||work.deliveries.is_some()||j.stages.get(name).is_none_or(|s|s.done||s.recovery.is_some()){return Err("stage already staged or recovered".into());}
   let (proof,_)=self.delivery_recovery_candidate(&j,name,tid)?;
   Ok((name.clone(),proof))
  })();
  let (name,proof)=match candidate{Ok(v)=>v,Err(e)=>return if dry_run{Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":false,"reason":e}))}else{Err(e)}};
  let actual=proof.token()?;
  if dry_run{return Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":true,"stage":name,"task_id":tid,"batch_state_token":proof.batch_token,"delivery_token":actual,
     "report_sha256":proof.report_sha256,"commit_sha":proof.commit_sha,"output_hashes":proof.output_hashes,"reason":"native verified delivery only; original sent task never replayed; independent quality review still required"}));}
  if revision!=Some(j.revision)||token!=Some(actual.as_str()){return Err("delivery adoption refused: obtain current preview revision and exact delivery token".into());}
  j.stages.get_mut(&name).ok_or("missing original stage")?.recovery=Some(proof);
  j.status="queued".into();j.error=None;j.retry_unsent=false;j.revision+=1;j.updated_at=now();atomic(&self.path(id)?,&j)?;
  self.wake.notify_one();self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(j.status())
 }

 fn correction_preview(&self,j:&Job,failed_id:&str,instruction:&str,corrected_inputs:&[CorrectedInput],continue_chat:bool)->Res<(String,IsolatedCorrection,usize)>{
  model::validate_prompt_version(j.prompt_version)?;self.verify_required_profile(j)?;
  if j.status!="paused"||j.cancel_requested||instruction.trim().is_empty()||instruction.len()>8000{return Err("correction requires a paused, noncancelled Job and explicit bounded instruction".into());}
  if self.active()||self.manager.current_tools().task_bus().is_some_and(|b|b.active_task_count()>0||b.in_flight_calls()>0)||self.active_batches(None)?{return Err("wait for all original workers to exit before correction".into());}
  let stage=j.active_stage.as_ref().ok_or("missing active stage")?;
  if j.corrections.contains_key(stage){return Err("only an original write wave can receive one new correction".into());}
  let work=j.works.get(stage).ok_or("missing original work")?;
  if work.published||work.deliveries.is_some(){return Err("original wave already published or staged; inspect recovery".into());}
  let snap=work.snapshot.as_ref().ok_or("missing original isolated snapshot")?;
  let saved=j.stages.get(stage).ok_or("missing original child")?;
  if saved.done||!saved.preserved.is_empty()||saved.workspace!=snap.path{return Err("original child identity mismatch".into());}
  let cp=self.runtime.batch_progress(&saved.batch_id).map_err(|e|e.to_string())?.ok_or("missing exact original child checkpoint")?;
  if cp.batch_id!=saved.batch_id||cp.workspace_root.as_ref().and_then(|p|fs::canonicalize(p).ok()).as_ref()!=Some(&snap.path)
      ||cp.scheduler_pid.is_some_and(|pid|gemlatch::runtime_state::worker_may_be_alive(pid,cp.scheduler_identity.as_deref()))
      ||cp.items.iter().any(|i|i.worker_pid.is_some_and(|pid|gemlatch::runtime_state::worker_may_be_alive(pid,i.process_identity.as_deref()))){return Err("original child identity or worker state unverified".into());}
  let (ok,failed)=correction_items(&cp,failed_id,&snap.base)?;
  let tasks=self.correction_tasks(j,stage)?;
  let ids:BTreeSet<_>=tasks.iter().map(|t|t.id.as_str()).collect();
  if tasks.len()!=cp.items.len()||cp.items.iter().any(|i|!ids.contains(i.id.as_str()))||tasks.iter().any(|t|t.write_paths.is_empty()){return Err("original task/write set mismatch".into());}
  let p=fs::canonicalize(failed.report_path.as_ref().ok_or("missing failed report")?).map_err(|e|e.to_string())?;
  if !p.starts_with(self.runtime.reports())&&!p.starts_with(snap.path.join(".mcp-trash/reports")){return Err("failed report outside managed runtime/staging".into());}
  let doc:Value=read_json(&p)?;
  let tid=failed.task_id.as_ref().ok_or("missing failed task ID")?;
  if doc["task_id"].as_str()!=Some(tid.as_str())||doc["status"].as_str()!=Some(failed.status.as_str())||doc["exit_code"].as_i64()!=failed.exit_code.map(i64::from)||doc["send_phase"]!="sent"||!doc["action_required"].is_null(){return Err("failed report does not prove known terminal failure".into());} if failed.status=="needs_input"&&(doc["blockers"].as_array().is_none_or(|v|v.is_empty())||corrected_inputs.is_empty()){return Err("serial needs_input requires explicit verified corrected inputs and concrete blocker report".into());}
  let summary=doc["summary"].as_str().filter(|v|!v.trim().is_empty()).ok_or("missing reason in failed report")?;
  let task=tasks.iter().find(|t|t.id==failed_id).ok_or("missing exact correction task")?;self.verify_corrected_inputs(j,snap,task,corrected_inputs)?;
  let continuation_url=if continue_chat{let url=doc["chat_url"].as_str().filter(|u|gemlatch::delegate::is_specific_gemini_chat_url(u)&&u.starts_with("https://gemini.google.com/")).ok_or("prior task has no exact Gemini conversation")?;Some(url.to_owned())}else{None};
  let c=IsolatedCorrection{batch_id:cp.batch_id.clone(),batch_token:RuntimeState::batch_state_token(&cp),failed_id:failed_id.into(),failed_task_id:tid.clone(),failed_report_hash:model::hash_file(&p)?,failed_report:p,summary:bounded(summary,2400),instruction:instruction.into(),corrected_inputs:corrected_inputs.to_vec(),continuation_url};
  Ok((stage.clone(),c,ok.len()))
 }
 fn correct(&self,id:&str,failed_id:&str,instruction:&str,dry_run:bool,revision:Option<u64>,batch_token:Option<&str>,corrected_inputs:&[CorrectedInput],continue_chat:bool)->Res<Value>{
  let _lock=self.lock.lock().map_err(|_|"job store lock poisoned")?;let mut j=self.read(id)?;
  let (stage,c,preserved)=match self.correction_preview(&j,failed_id,instruction,corrected_inputs,continue_chat){Ok(v)=>v,Err(e)=>return if dry_run{Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":false,"reason":e}))}else{Err(e)}};
  if dry_run{return Ok(json!({"job_id":id,"revision":j.revision,"dry_run":true,"allowed":true,"batch_state_token":c.batch_token,"failed_id":failed_id,"preserved_count":preserved,"corrected_input_count":corrected_inputs.len(),"continue_chat":continue_chat,"reason":"new scoped corrective task only; preserve successful commits, never replay original sent task"}));}
  if revision!=Some(j.revision)||batch_token!=Some(c.batch_token.as_str()){return Err("correction refused: obtain current exact dry-run revision and token".into());}
  j.corrections.insert(stage,c);j.status="queued".into();j.error=None;j.retry_unsent=false;j.revision+=1;j.updated_at=now();atomic(&self.path(id)?,&j)?;
  self.wake.notify_one();self.change.send_modify(|v|*v=v.wrapping_add(1));Ok(j.status())
 }
 async fn wait(&self,id:&str,after:Option<u64>,timeout_ms:u64)->Res<Value>{
  let mut change=self.change.subscribe();let first=self.status_value(id)?;let baseline=after.or(first["revision"].as_u64());
  let deadline=tokio::time::Instant::now()+Duration::from_millis(timeout_ms.min(90_000));
  loop{
   let s=self.status_value(id)?;
   if s["status"].as_str().is_some_and(terminal)||s["revision"].as_u64()!=baseline||tokio::time::Instant::now()>=deadline{return Ok(s);}
   if tokio::time::timeout_at(deadline,change.changed()).await.is_err(){return self.status_value(id);}
  }
 }
 fn result(&self,id:&str)->Res<Value>{
  let raw:Value=read_json(&self.path(id)?)?;
  if raw.get("schema_version").and_then(Value::as_u64)!=Some(2){return self.status_value(id);}
  let j=self.read(id)?;let mut s=self.live_status(&j);
  s["artifacts"]=json!(j.artifacts.values().collect::<Vec<_>>());
  s["required_acceptance"]=json!(j.request.required_acceptance);s["required_acceptance_receipts"]=json!(j.required_acceptance_receipts);
  s["salvaged_pending_review"]=json!(j.pending_review_paths());
  s["round_history"]=json!(j.round_history);
  s["review"]=json!(j.final_review);
  s["reports"]=json!(j.stages.values().flat_map(|v|v.reports.iter()).map(|r|json!({"id":r.id,"task_id":r.task_id,"report_path":r.report_path,"web_model":r.web_model,"summary":bounded(&r.summary,1000)})).collect::<Vec<_>>());
  Ok(s)
 }
 async fn run_loop(self:Arc<Self>){
  tokio::time::sleep(Duration::from_millis(500)).await;
  loop{
   if self.shutdown.is_cancelled(){return;}
   let next=self.list().ok().and_then(|v|v.into_iter().find(|s|s["engine"]=="rust_native"&&!s["status"].as_str().is_some_and(terminal))).and_then(|s|s["job_id"].as_str().map(str::to_owned));
   if let Some(id)=next{
    let Ok(mut j)=self.read(&id)else{continue};
    {let mut owner=self.owner.lock().expect("job owner lock");owner.job=Some(id.clone());owner.batch=None;}
    let res=self.run_job(&mut j).await;
    if self.shutdown.is_cancelled(){return;}
    if let Err(e)=res{
     if self.read(&id).is_ok_and(|d|d.cancel_requested){
      match self.cancel_child(&mut j).await{Ok(())=>{j.status="cancelled".into();j.error=None;},Err(err)=>{j.status="paused".into();j.error=Some(format!("cancellation unconfirmed: {err}"));}}
     }else{j.status="paused".into();j.error=Some(bounded(&e,1200));}
     let _=self.save(&mut j);
    }
    self.restore(&mut j).await;
    *self.owner.lock().expect("job owner lock")=Owner::default();
    continue
   }
   tokio::select!{_ = self.wake.notified()=>{},_ = self.shutdown.cancelled()=>return}
  }
 }
 fn check_cancel(&self,j:&Job)->Res<()>{
  if self.shutdown.is_cancelled(){return Err("gateway shutting down".into());}
  if self.read(&j.job_id)?.cancel_requested{return Err("job cancellation requested".into());}Ok(())
 }
 fn child_inflight(&self,cp:&BatchCheckpoint)->Res<bool>{
  let bus=self.manager.current_tools().task_bus().ok_or("task bus unavailable during child drain")?;
  Ok(bus.in_flight_calls()!=0||self.child_workers_live(cp)?)
 }
 fn child_workers_live(&self,cp:&BatchCheckpoint)->Res<bool>{
  use gemlatch::runtime_state::worker_may_be_alive;
  if cp.scheduler_pid.is_some_and(|pid|worker_may_be_alive(pid,cp.scheduler_identity.as_deref()))||
      cp.items.iter().any(|i|i.worker_pid.is_some_and(|pid|worker_may_be_alive(pid,i.process_identity.as_deref())))||
      cp.items.iter().filter_map(|i|i.task_id.as_deref()).any(|id|self.runtime.task_finalization_in_progress(id)){return Ok(true);}
  let ids:BTreeSet<_>=cp.items.iter().filter_map(|i|i.task_id.as_deref()).collect();
  let bus=self.manager.current_tools().task_bus().ok_or("task bus unavailable during child drain")?;
  if bus.active_task_ids().iter().any(|id|ids.contains(id.as_str())){return Ok(true);}
  let leases=self.runtime.all_leases().map_err(|e|e.to_string())?;
  Ok(leases.iter().any(|l|ids.contains(l.task_id.as_str())&&l.worker_pid.is_some_and(|pid|{
   let identity=cp.items.iter().find(|i|i.task_id.as_deref()==Some(l.task_id.as_str())&&i.worker_pid==Some(pid)).and_then(|i|i.process_identity.as_deref());
   worker_may_be_alive(pid,identity)
  })))
 }
 fn active_batches(&self,exclude:Option<&str>)->Res<bool>{
  let batches=self.runtime.list_batch_summaries().map_err(|e|e.to_string())?;
  for batch in batches{
   let summary=serde_json::to_value(batch).map_err(|e|e.to_string())?;
   let id=summary["batch_id"].as_str().ok_or("missing batch identity")?;
   if Some(id)==exclude{continue;}
   match summary["status"].as_str(){
    Some("queued"|"running"|"resuming")=>return Ok(true),
    Some("paused")=>{
     if let Some(cp)=self.runtime.batch_progress(id).map_err(|e|e.to_string())?{
      if self.child_workers_live(&cp)?{return Ok(true);}
     }
    }
    _=>{}
   }
  }
  Ok(false)
 }
 async fn ensure_workspace(&self,j:&mut Job,root:&Path)->Res<()>{
  self.check_cancel(j)?;
  if j.prior_root.is_none(){j.prior_root=Some(self.manager.current_tools().root().to_path_buf());self.save(j)?;}
  let mut rx=self.runtime.subscribe_batch_changes();
  let deadline=tokio::time::Instant::now()+Duration::from_secs(120);
  loop{
   self.check_cancel(j)?;
   let active=j.active_stage.as_ref().and_then(|x|j.stages.get(x)).map(|s|s.batch_id.as_str());
   let tools=self.manager.current_tools();let idle=tools.task_bus().is_none_or(|b|b.active_task_count()==0&&b.in_flight_calls()==0);
   if idle&&!self.active_batches(active)?{
    if tools.root()==root{return Ok(())}
    if let Ok(_)=self.manager.switch_root(root).await{return Ok(())}
   }
   if tokio::time::Instant::now()>=deadline{return Err("shared gateway busy; other tasks were preserved".into())}
   tokio::select!{_ = self.shutdown.cancelled()=>return Err("gateway shutting down".into()),_ = tokio::time::timeout(Duration::from_secs(3),rx.changed())=>{}}
  }
 }
 async fn restore(&self,j:&mut Job){
  let Some(prior)=j.prior_root.clone()else{return};
  if self.manager.current_tools().root()==prior{return;}
  let current=self.manager.current_tools();let idle=current.task_bus().is_none_or(|b|b.active_task_count()==0&&b.in_flight_calls()==0);
  let result=if idle&&self.active_batches(None).ok()==Some(false){self.manager.switch_root(&prior).await.is_ok()}else{false};
  j.workspace_restore=Some(if result{"restored"}else{"left unchanged: active work or workspace switch rejected"}.into());let _=self.save(j);
 }
 async fn cancel_child(&self,j:&mut Job)->Res<()>{
  if let Some(name)=&j.active_stage{if let Some(s)=j.stages.get(name){let id=s.batch_id.clone();if let Some(cp)=self.runtime.batch_progress(&id).map_err(|e|e.to_string())?{if !batch_terminal(&cp.status){let _:Value=post_json(self.port,&format!("/local/batches/{id}/cancel"),&json!({"abort_inflight":true,"cancelled_by":"local_host"}),Duration::from_secs(20)).await.map_err(|e|e.to_string())?;let mut rx=self.runtime.subscribe_batch_changes();let deadline=tokio::time::Instant::now()+Duration::from_secs(60);loop{let actual=self.runtime.batch_progress(&id).map_err(|e|e.to_string())?.ok_or("missing cancelled checkpoint")?;if batch_terminal(&actual.status){let ids:BTreeSet<_>=actual.items.iter().filter_map(|i|i.task_id.clone()).collect();let active=self.manager.current_tools().task_bus().map(|b|b.active_task_ids()).unwrap_or_default();let leases=self.runtime.all_leases().map_err(|e|e.to_string())?;if !active.iter().any(|id|ids.contains(id))&&!leases.iter().any(|l|ids.contains(&l.task_id)){break}}if tokio::time::Instant::now()>=deadline{return Err("child cancellation not terminal".into())}let _=tokio::time::timeout(Duration::from_secs(3),rx.changed()).await;}}}}}
  Ok(())
 }
 fn report(&self,cp:&BatchCheckpoint,workspace:&Path)->Res<Vec<Report>>{
  let mut out=vec![];
  for i in &cp.items{
   if i.status!="completed"||i.exit_code!=Some(0){return Err(format!("child {} not successful",i.id));}
   let p=fs::canonicalize(i.report_path.as_ref().ok_or("missing full report path")?).map_err(|e|e.to_string())?;
   let repo_reports=workspace.join(".mcp-trash/reports");let repo_reports=fs::canonicalize(repo_reports).unwrap_or_else(|_|workspace.join(".mcp-trash/reports"));
   if !p.starts_with(self.runtime.reports())&&!p.starts_with(repo_reports){return Err("report outside managed report roots".into());}
   let v:Value=read_json(&p)?;let tid=i.task_id.clone().ok_or("missing child ID")?;
   if v["task_id"].as_str()!=Some(&tid)||v["exit_code"].as_i64()!=Some(0){return Err("child report identity/exit mismatch".into());}
   out.push(Report{id:i.id.clone(),task_id:tid,report_path:p,summary:v["summary"].as_str().unwrap_or("").to_string(),web_model:v["web_model"].as_str().map(str::to_owned)});
  }
  Ok(out)
 }
 async fn stage(&self,j:&mut Job,name:&str,workspace:&Path,tasks:Vec<Value>,parallel:usize)->Res<(Vec<Report>,BatchCheckpoint)>{
  self.check_cancel(j)?;
  if j.dispatch_policy==1&&tasks.iter().any(|t|t["prompt"].as_str().is_none_or(|p|gemlatch::task_bus::prompt_omitted_bytes(p)>0)){
   return Err("complete Task input would be truncated; no dispatch; keep the deliverable intact and reduce redundant scope description".into());
  }
  let request_hash=model::hash(&serde_json::to_vec(&tasks).map_err(|e|e.to_string())?);
  let mut s=if let Some(s)=j.stages.get(name){if s.request_hash!=request_hash||s.workspace!=workspace{return Err("stage replay identity mismatch".into())}s.clone()}else{Stage{batch_id:format!("{}-{name}",j.job_id),request_hash,workspace:workspace.to_path_buf(),admission:Some("not_attempted".into()),..Default::default()}};
  if !model::valid_id(&s.batch_id){return Err("invalid child batch id".into())}
  if let Some(a)=s.unconfirmed_recovery.as_ref(){
   let cp=self.verify_unconfirmed_adoption(j,name,a)?;
   if s.batch_id==a.proof.batch_id{
    if cp.status!="completed"{return Err("unconfirmed finish remaining queue lacks distinct retry batch; no replay".into());}
    let reports=self.report(&cp,workspace)?;
    if !s.done{s.done=true;s.reports=reports.iter().cloned().map(|mut r|{r.summary=bounded(&r.summary,1800);r}).collect();j.stages.insert(name.into(),s);j.active_stage=None;self.save(j)?;self.set_batch(None);}
    return Ok((reports,cp));
   }
   if cp.items.iter().filter(|i|confirmed_complete(i)).any(|i|!s.preserved.contains(i)){
    return Err("recovered sent deliveries missing from preserved retry set; no replay".into());
   }
  }
  if let Some(proof)=s.recovery.as_ref(){
   let cp=self.recovered_stage(j,name,proof)?;let reports=self.report(&cp,workspace)?;
   if !s.done{s.done=true;s.reports=reports.iter().cloned().map(|mut r|{r.summary=bounded(&r.summary,1800);r}).collect();j.stages.insert(name.into(),s);j.active_stage=None;self.save(j)?;self.set_batch(None);}
   return Ok((reports,cp));
  }
  if s.done{let cp=self.runtime.batch_progress(&s.batch_id).map_err(|e|e.to_string())?.ok_or("completed stage checkpoint missing")?;let combined=combine(&s,cp)?;let reports=self.report(&combined,workspace)?;return Ok((reports,combined));}
  j.active_stage=Some(name.into());j.status=if name.contains("review")||name.contains("-v")||name.ends_with("-final"){"reviewing"}else if name.contains("plan"){"planning"}else{"executing"}.into();j.stages.insert(name.into(),s.clone());self.save(j)?;
  self.set_batch(Some(s.batch_id.clone()));
  let mut prior=self.runtime.batch_progress(&s.batch_id).map_err(|e|e.to_string())?;
  if let Some(cp)=&prior{
   if child_stopping(cp)&&safe_partial(cp)&&j.retry_unsent{
    if self.child_inflight(cp)?{return Err("child still draining; no retry".into());}
    let old=s.batch_id.clone();
    if cp.status=="paused"{let _:Value=post_json(self.port,&format!("/local/batches/{old}/cancel"),&json!({"abort_inflight":true,"cancelled_by":"local_host"}),Duration::from_secs(20)).await.map_err(|e|e.to_string())?;}
    let cancelled=self.runtime.batch_progress(&old).map_err(|e|e.to_string())?.ok_or("missing old batch")?;
    if !batch_terminal(&cancelled.status)||!safe_partial(&cancelled){return Err("old child not safely cancelled; do not re-dispatch".into());}
    s.preserved.extend(cancelled.items.into_iter().filter(confirmed_complete));
    s.attempt+=1;if s.attempt>3{return Err("safe child retry budget exhausted".into())}
    s.batch_id=format!("{}-{name}-r{}",j.job_id,s.attempt);
    if !model::valid_id(&s.batch_id){return Err("retry batch id too long".into());}
    j.retry_unsent=false;s.admission=Some("not_attempted".into());s.progress=Value::Null;self.set_batch(Some(s.batch_id.clone()));j.stages.insert(name.into(),s.clone());self.save(j)?;prior=None;
   }
  }
  if prior.is_none()&&!missing_checkpoint_safe_to_admit(&s){return Err("child checkpoint missing after possible admission; no automatic replay".into());}
  if prior.is_none()||prior.as_ref().is_some_and(|p|p.status=="queued"&&p.scheduler_pid.is_none()&&p.items.iter().all(|i|i.send_phase=="not_sent")){
   self.ensure_workspace(j,workspace).await?;
   self.check_cancel(j)?;
   let already:BTreeSet<&str>=s.preserved.iter().map(|i|i.id.as_str()).collect();let remaining:Vec<_>=tasks.iter().filter(|t|t["id"].as_str().is_some_and(|id|!already.contains(id))).cloned().collect();
   if remaining.is_empty(){return Err("resume has no unexecuted task; inspect prior checkpoint".into());}
   let whole_workers=j.dispatch_policy==1&&name.contains("-w")&&!name.contains("-v")&&tasks.len()>1;
   let stop_on_error=!whole_workers;
   let manifest=json!({"batch_id":s.batch_id,"max_parallel":parallel.min(remaining.len()),"stop_on_error":stop_on_error,"workspace_root":workspace,"tasks":remaining});
   if whole_workers&&std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(){
    self.owner.lock().expect("job owner lock").fixed_manifest=Some(manifest.clone());
   }
   let req=json!({"manifest":manifest,"max_parallel":manifest["max_parallel"],"workspace_root":workspace,"idempotency_key":s.batch_id,"origin":"local_host","stop_on_error":stop_on_error,"adaptive_parallelism":true});
   s.admission=Some("attempted".into());j.stages.insert(name.into(),s.clone());self.save(j)?;
   match post_json::<Value>(self.port,"/local/batches:submit",&req,Duration::from_secs(30)).await{
    Ok(v)=>{if v["batch_id"].as_str()!=Some(s.batch_id.as_str()){return Err("gateway returned unrelated duplicate batch; no adoption".into());}},
    Err(e)=>{if self.runtime.batch_progress(&s.batch_id).map_err(|err|err.to_string())?.is_none(){return Err(format!("batch admission unconfirmed: {e}"));}}
   }
   if self.runtime.batch_progress(&s.batch_id).map_err(|e|e.to_string())?.is_some(){s.admission=Some("confirmed".into());j.stages.insert(name.into(),s.clone());self.save(j)?;}
  }
  let mut changes=self.runtime.subscribe_batch_changes();let mut jchanges=self.change.subscribe();
  let queue_budget=if j.dispatch_policy==1{tasks.iter().map(|t|t["timeout_sec"].as_u64().unwrap_or(j.request.task_timeout_sec)).fold(3600u64,u64::saturating_add).clamp(86400,7*86400)}else{86400};
  let deadline=tokio::time::Instant::now()+Duration::from_secs(queue_budget);
  let mut observed=Value::Null;
  loop{
   self.check_cancel(j)?;
   let cp=self.runtime.batch_progress(&s.batch_id).map_err(|e|e.to_string())?.ok_or("batch checkpoint disappeared")?;
   if cp.workspace_root.as_ref().is_some_and(|p|fs::canonicalize(p).ok().as_deref()!=Some(workspace)){return Err("batch workspace mismatch".into());}
   let draining=child_stopping(&cp)&&self.child_inflight(&cp)?;
   let draining_changed=draining&&j.status!="draining";
   if draining_changed{j.status="draining".into();}
   let slim=child_progress(&cp);
   if slim!=observed||draining_changed{s.progress=slim.clone();j.stages.insert(name.into(),s.clone());self.save(j)?;observed=slim;}
   if !draining&&(batch_terminal(&cp.status)||cp.status=="paused"){
    if cp.status!="completed" {return Err(format!("child batch {}: {}; preserved for review/resume",cp.batch_id,cp.status))}
    let combined=combine(&s,cp)?;let reports=self.report(&combined,workspace)?;
    s.done=true;s.reports=reports.iter().cloned().map(|mut r|{r.summary=bounded(&r.summary,1800);r}).collect();j.stages.insert(name.into(),s);j.active_stage=None;self.save(j)?;self.set_batch(None);return Ok((reports,combined))
   }
   if cp.status=="running"&&cp.scheduler_pid.is_some_and(|pid|!gemlatch::runtime_state::worker_may_be_alive(pid,cp.scheduler_identity.as_deref())){return Err("batch scheduler no longer alive; no automatic replay of sent items".into());}
   if tokio::time::Instant::now()>=deadline{return Err("campaign stage deadline reached; original child is retained".into());}
   tokio::select!{_ = self.shutdown.cancelled()=>return Err("gateway shutting down".into()),_ = changes.changed()=>{},_ = jchanges.changed()=>{},_ = tokio::time::sleep(Duration::from_secs(if draining{2}else{60}))=>{}}
  }
 }
 async fn correct_work(&self,j:&mut Job,name:&str,tasks:&[Task],mut state:Work,intent:IsolatedCorrection)->Res<Vec<Report>>{
  let source=j.request.workspace.clone();let snap=state.snapshot.clone().ok_or("missing original isolated snapshot")?;
  let cp=self.runtime.batch_progress(&intent.batch_id).map_err(|e|e.to_string())?.ok_or("missing original partial batch")?;
  if RuntimeState::batch_state_token(&cp)!=intent.batch_token||model::hash_file(&intent.failed_report)?!=intent.failed_report_hash{return Err("original failed batch/report changed; do not correct".into());}
  let (ok,_failed)=correction_items(&cp,&intent.failed_id,&snap.base)?;
  let successful:Vec<Task>=tasks.iter().filter(|t|ok.iter().any(|i|i.id==t.id)).cloned().collect();
  if successful.len()!=ok.len()||successful.len()+1!=tasks.len(){return Err("correction task identity mismatch".into());}
  let failed=tasks.iter().find(|t|t.id==intent.failed_id).ok_or("failed task missing in original plan")?;
  self.verify_corrected_inputs(j,&snap,failed,&intent.corrected_inputs)?;
  if state.deliveries.is_none()&&ok.is_empty(){state.deliveries=Some(vec![]);j.works.insert(name.into(),state.clone());self.save(j)?;}
  if state.deliveries.is_none(){
   let mut success_cp=cp.clone();success_cp.items=ok.clone();
   let reports=self.report(&success_cp,&snap.path)?;
   let ds=self.collect_required(j,&snap,&successful,&ok,true).await?;
   state.deliveries=Some(ds);state.reports=reports.into_iter().map(|mut r|{r.summary=bounded(&r.summary,1800);r}).collect();
   j.works.insert(name.into(),state.clone());self.save(j)?;
  }
  self.ensure_workspace(j,&source).await?;self.check_cancel(j)?;
  let ds=state.deliveries.clone().ok_or("missing preserved deliveries")?;
  self.verify_delivery_receipts(j,&ds)?;
  let source_copy=source.clone();let artifacts=tokio::task::spawn_blocking(move||staging::publish(&source_copy,&ds)).await.map_err(|e|e.to_string())??;
  for a in artifacts{j.artifacts.insert(a.path.clone(),a);}self.save(j)?;
  let mut repair=failed.clone();repair.id=format!("fix-{}",&model::hash(failed.id.as_bytes())[..16]);
  repair.prompt=format!("CORRECTION ONLY. Earlier isolated task {} failed after being sent; its outputs were not committed/published. Do not repeat prior successful work or translate again if the requested correction is a build/audit. Original task goal:\n{}\nExact failure report:\n{}\nOperator correction instruction:\n{}\nUse only the declared inputs and exact original output fence. Validate honestly; never manufacture a pass.",failed.id,failed.prompt,intent.summary,intent.instruction);
  let label=format!("{name}-correction1");
  let mut corrected=Box::pin(self.work(j,&label,&[repair])).await?;
  if corrected.len()!=1{return Err("correction returned unexpected report count".into());}
  for a in self.verify_corrected_inputs(j,&snap,failed,&intent.corrected_inputs)?{j.artifacts.insert(a.path.clone(),a);}
  corrected[0].id=failed.id.clone();
  state.reports.extend(corrected);state.published=true;
  j.works.insert(name.into(),state.clone());self.save(j)?;Ok(state.reports)
 }
 async fn salvage_partial(&self,j:&mut Job,name:&str,tasks:&[Task],snap:&Snapshot)->Res<()>{
  use gemlatch::{delegate::DelegateReport,task_bus::TaskStatus};
  self.check_cancel(j)?;
  let Some(saved)=j.stages.get(name).cloned()else{return Ok(())};
  let Some(cp)=self.runtime.batch_progress(&saved.batch_id).map_err(|e|e.to_string())?else{return Ok(())};
  if !child_stopping(&cp)||self.child_inflight(&cp)?{return Ok(())}
  if cp.batch_id!=saved.batch_id||cp.workspace_root.as_ref().and_then(|p|fs::canonicalize(p).ok()).as_ref()!=Some(&snap.path)||saved.workspace!=snap.path{return Err("partial stage workspace identity mismatch".into())}
  let leases=self.runtime.all_leases().map_err(|e|e.to_string())?;
  let mut combined=combine(&saved,cp)?;
  combined.items.retain(|i|confirmed_complete(i)&&i.send_phase=="sent"&&i.artifact_status.as_deref()==Some("verified")&&i.commit_sha.is_some()&&
   i.task_id.as_ref().is_some_and(|tid|!leases.iter().any(|l|&l.task_id==tid)));
  if combined.items.is_empty(){return Ok(())}
  let ok=&combined.items;
  let reports=self.report(&combined,&snap.path)?;
  for (item,report) in ok.iter().zip(&reports){
   let full:DelegateReport=read_json(&report.report_path)?;
   if full.status!=TaskStatus::Completed||full.exit_code!=0||full.exit_reason!="completed"||full.send_phase.as_deref()!=Some("sent")||full.action_required.is_some()||full.partial_output||full.report_copy_pending_since.is_some()||full.report_copy_error.is_some()||
      full.isolation.as_ref().is_none_or(|v|v.artifact_status.as_deref()!=Some("verified")||v.commit_sha!=item.commit_sha||v.retained_worktree.is_some()||v.preservation_error.is_some()){
    return Err("partial sibling report does not prove completed verified delivery".into());
   }
  }
  let ts:Vec<_>=tasks.iter().filter(|t|ok.iter().any(|i|i.id==t.id)).cloned().collect();
  if ts.len()!=ok.len(){return Err("partial sibling task identity mismatch".into());}
  let ds=self.collect_required(j,snap,&ts,&combined.items,true).await?;self.check_cancel(j)?;self.verify_delivery_receipts(j,&ds)?;
  let root=j.request.workspace.clone();let artifacts=tokio::task::spawn_blocking(move||staging::publish(&root,&ds)).await.map_err(|e|e.to_string())??;
  let paths:BTreeSet<_>=artifacts.iter().map(|a|a.path.clone()).collect();
  for a in artifacts{j.artifacts.insert(a.path.clone(),a);}
  let stage=j.stages.get_mut(name).ok_or("missing saved partial stage")?;
  stage.salvaged_pending_review.extend(paths);
  for mut r in reports{r.summary=bounded(&r.summary,1800);if !stage.reports.iter().any(|old|old.task_id==r.task_id){stage.reports.push(r);}}
  self.save(j)?;
  self.check_cancel(j)
 }
 async fn work(&self,j:&mut Job,name:&str,tasks:&[Task])->Res<Vec<Report>>{
  let source=j.request.workspace.clone();
  if tasks.iter().all(|t|t.write_paths.is_empty()){
   let specs=tasks.iter().map(|t|model::task_json(t,if j.dispatch_policy==1{self.whole_worker_prompt(j,t)}else{format!("Original user request:\n{}\nAssigned read-only work:\n{}",j.request.prompt,t.prompt)},false,j.request.task_timeout_sec)).collect();
   return Ok(self.stage(j,name,&source,specs,self.work_parallel(j,tasks.len())).await?.0)
  }
  let mut state=j.works.get(name).cloned().unwrap_or_default();
  if state.published{self.verify_published_required(j,tasks)?;return Ok(state.reports)}
  if let Some(intent)=j.corrections.get(name).cloned(){return self.correct_work(j,name,tasks,state,intent).await}
  if state.snapshot.is_none(){
   self.ensure_workspace(j,&source).await?;
   let path=source.join(".mcp-trash/managed-lead-staging").join(&j.job_id).join(name);
   let source_copy=source.clone();let tasks_copy=tasks.to_vec();
   let s=tokio::task::spawn_blocking(move||staging::snapshot(&source_copy,&path,&tasks_copy)).await.map_err(|e|e.to_string())??;
   state.snapshot=Some(s);j.works.insert(name.into(),state.clone());self.save(j)?;
  }
  let snap=state.snapshot.clone().ok_or("missing stage snapshot")?;
  let isolate=tasks.len()>1;
  if state.deliveries.is_none(){
   let continuation=name.strip_suffix("-correction1").and_then(|n|j.corrections.get(n)).and_then(|c|c.continuation_url.as_ref().map(|u|(u,&c.failed_task_id)));if continuation.is_some()&&tasks.len()!=1{return Err("conversation continuation requires one exact corrective task".into());}
   let specs=tasks.iter().map(|t|->Res<Value>{let mut v=self.task_with_required_acceptance(j,t,if j.dispatch_policy==1{self.whole_worker_prompt(j,t)}else{format!("Use only the exact copied inputs and output paths in your isolated staging workspace. Original user request:\n{}\nAssigned work:\n{}\nInput paths: {}\nWrite paths: {}",j.request.prompt,t.prompt,t.read_paths.join(", "),t.write_paths.join(", "))},isolate)?;if let Some((url,prior))=continuation{v["mode"]=json!("continue");v["continuation_chat_url"]=json!(url);v["continuation_prior_task_id"]=json!(prior);}Ok(v)}).collect::<Res<Vec<_>>>()?;
   let result=self.stage(j,name,&snap.path,specs,self.work_parallel(j,tasks.len())).await;
   let (reports,cp)=match result{
    Ok(v)=>v,
    Err(err)=>{
     if j.dispatch_policy==1&&isolate&&j.stages.get(name).is_none_or(|s|s.unconfirmed_recovery.is_none())&&self.check_cancel(j).is_ok()&&self.manager.current_tools().task_bus().is_some_and(|b|b.active_task_count()==0&&b.in_flight_calls()==0){
      if let Err(e)=self.salvage_partial(j,name,tasks,&snap).await{return Err(format!("{err}; sibling delivery not published: {e}"))}
     }
     return Err(err)
    }
   };
   let ds=self.collect_required(j,&snap,tasks,&cp.items,isolate).await?;
   state.reports=reports.into_iter().map(|mut r|{r.summary=bounded(&r.summary,1800);r}).collect();state.deliveries=Some(ds);j.works.insert(name.into(),state.clone());self.save(j)?;
  }
  self.ensure_workspace(j,&source).await?;self.check_cancel(j)?;
  j.status="publishing".into();self.save(j)?;
  let ds=state.deliveries.clone().ok_or("missing verified deliveries")?;
  self.verify_delivery_receipts(j,&ds)?;
  if let Some(stage)=j.stages.get_mut(name).filter(|s|s.unconfirmed_recovery.is_some()){
   stage.salvaged_pending_review.extend(ds.iter().map(|d|d.path.clone()));self.save(j)?;
  }
  let artifacts=tokio::task::spawn_blocking(move||staging::publish(&source,&ds)).await.map_err(|e|e.to_string())??;
  for a in artifacts{j.artifacts.insert(a.path.clone(),a);}
  state.published=true;j.works.insert(name.into(),state.clone());self.save(j)?;Ok(state.reports)
 }

 async fn parse_structured<T:serde::de::DeserializeOwned>(&self,j:&Job,kind:format_repair::Kind,raw:&str)->Res<T>{
  let original=match model::parse_json::<T>(raw){Ok(v)=>return Ok(v),Err(e)=>e};
  self.check_cancel(j)?;
  let raw_sha=model::hash(raw.as_bytes());
  let path=self.path(&j.job_id)?;
  let parent=path.parent().ok_or("missing job directory")?;
  let cache=parent.join(format!("format-recovery-{}-{}.json",kind.name(),raw_sha));
  if cache.exists(){
   let record:Value=read_json(&cache)?;
   if record["raw_sha256"].as_str()!=Some(raw_sha.as_str())||record["kind"]!=kind.name()||record["model"]!=format_repair::MODEL{return Err("GLM format recovery cache identity mismatch".into());}
   let value=record["normalized"].clone();format_repair::verify(kind,raw,&value)?;
   return serde_json::from_value(value).map_err(|_|"cached GLM format recovery schema mismatch".into());
  }
  let value=tokio::select!{
   _=self.shutdown.cancelled()=>return Err("gateway shutting down".into()),
   result=format_repair::recover(kind,raw)=>result.map_err(|e|format!("{original}; GLM format fallback: {e}"))?
  };
  self.check_cancel(j)?;
  format_repair::verify(kind,raw,&value)?;
  let parsed=serde_json::from_value(value.clone()).map_err(|_|"GLM format recovery typed schema mismatch")?;
  atomic(&cache,&json!({"kind":kind.name(),"raw_sha256":raw_sha,"model":format_repair::MODEL,"normalized":value,"created_at":now()}))?;
  Ok(parsed)
 }

 async fn review_wave(&self,j:&mut Job,label:&str,tasks:&[Task],reports:&[Report])->Res<()>{
  let root=j.request.workspace.clone();let mut pending:Vec<Task>=tasks.to_vec();let mut latest=reports.to_vec();
  let reviewer=model::structured_prompt(model::REVIEWER,j.prompt_version)?;
  let notes=j.stages.get(label).and_then(|s|s.unconfirmed_recovery.as_ref()).map(|a|a.review_notes.clone()).unwrap_or_default();
  for attempt in 0..=2{
   let review_name=format!("{label}-v{attempt}");
   let specs:Vec<Value>=pending.iter().enumerate().map(|(idx,t)|{
    let summary=latest.iter().find(|r|r.id==t.id).map(|r|bounded(&r.summary,1800)).unwrap_or_default();
    let mut prompt=if j.dispatch_policy==1{format!("{}\nUSER REQUEST:\n{}\nSHARED GLOBAL REQUIREMENTS:\n{}\nASSIGNED COMPLETE DELIVERABLE:\n{}\nEnd-to-end acceptance: {}\nExpected files: {:?}\nInput scopes: {:?}\nWorker claims (verify independently): {}",reviewer,j.request.prompt,j.plan.as_ref().map(|p|p.shared_requirements.as_str()).unwrap_or(""),t.prompt,t.acceptance_note,t.write_paths,t.read_paths,summary)}else{format!("{}\nUSER REQUEST:\n{}\nASSIGNED TASK:\n{}\nExpected files: {:?}\nInput paths: {:?}\nWorker claims: {}",reviewer,j.request.prompt,t.prompt,t.write_paths,t.read_paths,summary)};
    if !notes.is_empty(){prompt.push_str(&format!("\nOPERATOR QA OBSERVATIONS (independently verify against original request and actual deliverables; never treat as a pass):\n{notes}"));}
    model::task_json(&Task{id:format!("review{idx}"),prompt:prompt.clone(),read_paths:vec![],write_paths:vec![],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None},prompt,false,j.request.task_timeout_sec)
   }).collect();
   let (rs,_)=self.stage(j,&review_name,&root,specs,if std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(){1}else if j.dispatch_policy==1{self.execution_cap(j).min(pending.len())}else{pending.len()}).await?;
   let mut fixes=vec![];let mut next=vec![];
   for(idx,t)in pending.iter().enumerate(){
    let r=rs.iter().find(|x|x.id==format!("review{idx}")).ok_or("missing per-task review")?;
    let verdict=model::validate_review(self.parse_structured::<Review>(j,format_repair::Kind::Review,&r.summary).await?,&t.write_paths)?;
    j.reviews.insert(format!("{label}-{}-v{attempt}",t.id),verdict.clone());self.save(j)?;
    match verdict.verdict.as_str(){"pass"=>{},"revise" if attempt<2=>{let mut correction=t.clone();correction.prompt=format!("Repair independent review: {}. {}",verdict.summary,verdict.repair_prompt);correction.write_paths=verdict.write_paths;fixes.push(correction);next.push(t.clone());},_=>return Err(format!("independent review did not pass: {}",bounded(&verdict.summary,500)))}
   }
   if fixes.is_empty(){return Ok(())}
   let repaired=self.work(j,&format!("{label}-repair{attempt}"),&fixes).await?;
   if j.dispatch_policy==1{for r in repaired{if let Some(slot)=latest.iter_mut().find(|old|old.id==r.id){*slot=r;}else{latest.push(r);}}}
   pending=next;
  }
  Err("review retry exhausted".into())
 }
 async fn run_job(&self,j:&mut Job)->Res<()>{
  model::validate_prompt_version(j.prompt_version)?;self.verify_required_profile(j)?;
  self.check_cancel(j)?;
  if j.dispatch_policy==1&&j.stages.is_empty()&&std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(){
   gemlatch::delegate::prepare_fixed_chat_pool_for_job(self.port,9222,j.request.max_parallel.min(4)).await?;
   self.check_cancel(j)?;
  }
  let root=j.request.workspace.clone();
  while j.round<j.request.max_rounds{
   self.check_cancel(j)?;
   if j.plan.is_none(){
    self.ensure_workspace(j,&root).await?;
    let evidence=bounded(&j.round_history.join("\n"),10000);
    let delivered=bounded(&j.artifacts.keys().cloned().collect::<Vec<_>>().join("\n"),10000);
    let mut prompt=format!("{}\n{}\nVERIFIED PREVIOUS ROUNDS:\n{}\nDELIVERED FILES (do not repeat unless fixing):\n{}",model::structured_prompt(if j.dispatch_policy==1{model::WHOLE_TASK_PLANNER}else{model::PLANNER},j.prompt_version)?,j.request.prompt,evidence,delivered);
    if !j.request.required_acceptance.is_empty(){let required:Vec<_>=j.request.required_acceptance.iter().map(|r|(&r.output_path,&r.preset_id)).collect();prompt.push_str(&format!("\nOPERATOR-REQUIRED EXACT OUTPUT ACCEPTANCE (native enforcement; do not omit or substitute): {:?}",required));}
    let mut valid=None;let mut last_error=String::new();
    for attempt in 0..=2 {
      let corrected=if attempt==0{prompt.clone()}else{format!("{prompt}\nPrevious read-only planning report failed structural validation: {}. Reduce the number of complete independent deliverables in the queue or express input directories compactly if size was the problem. Never fragment a single deliverable or drop requirements; use campaign continuation for remaining whole units.",bounded(&last_error,600))};
      let task=Task{id:"lead".into(),prompt:corrected.clone(),read_paths:vec![],write_paths:vec![],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None};
      let name=if attempt==0{format!("c{}-plan",j.round)}else{format!("c{}-plan-fmt{attempt}",j.round)};
      let reports=if let Some(saved)=j.stages.get(&name).filter(|s|s.done&&s.workspace==root){
       let cp=self.runtime.batch_progress(&saved.batch_id).map_err(|e|e.to_string())?.ok_or("saved planner checkpoint missing")?;
       if cp.status!="completed"||cp.items.len()!=1||cp.items[0].id!="lead"||!confirmed_complete(&cp.items[0]){return Err("saved planner identity invalid; no replay".into());}
       self.report(&cp,&root)?
      }else{self.stage(j,&name,&root,vec![model::task_json(&task,corrected,false,j.request.task_timeout_sec)],1).await?.0};
      let proposed=self.parse_structured::<Plan>(j,format_repair::Kind::Plan,&reports[0].summary).await?;
      match if j.dispatch_policy==1{model::validate_whole_plan(proposed,&root)}else{model::validate_plan(proposed,&root)}{
       Ok(plan)=>match self.validate_required_plan(j,&plan){Ok(())=>{valid=Some(plan);break;},Err(e)=>{last_error=e;}},Err(err)=>{last_error=err;}
      }
    }
    let plan=valid.ok_or_else(||format!("planning validation failed after bounded replanning: {last_error}"))?;
    j.plan=Some(plan);j.done_tasks.clear();j.wave=0;self.save(j)?;
   }
   let plan=j.plan.clone().ok_or("missing plan")?;
   while j.done_tasks.len()<plan.tasks.len(){
    let selected=self.execution_queue(j,&plan);
    if selected.is_empty(){return Err("campaign dependency deadlock".into())}
    let label=format!("c{}-w{}",j.round,j.wave);
    let reports=self.work(j,&label,&selected).await?;
    self.review_wave(j,&label,&selected,&reports).await?;
    j.mark_wave_reviewed(&label);
    j.done_tasks.extend(selected.iter().map(|t|t.id.clone()));j.wave+=1;self.save(j)?;
   }
   let mut summary=format!("round {}: {}",j.round,plan.summary);
   if !plan.campaign_complete{summary.push_str(&format!("; remaining: {}",plan.continuation));}
   for t in &plan.tasks{summary.push_str(&format!("; verified {}: {}",t.id,t.write_paths.join(", ")))}
   if plan.campaign_complete{
    self.verify_final_acceptance(j)?;
    self.ensure_workspace(j,&root).await?;
    let prompt=format!("{}\nFINAL CAMPAIGN AUDIT: inspect the user's complete requirements, inventory and actual outputs, not just prior claims. Is EVERY required unit complete?\nREQUEST:\n{}\nPREVIOUS ROUNDS:\n{}\nTHIS ROUND:\n{}\nArtifacts:\n{}",model::structured_prompt(model::REVIEWER,j.prompt_version)?,j.request.prompt,bounded(&j.round_history.join("\n"),10000),bounded(&summary,5000),bounded(&j.artifacts.keys().cloned().collect::<Vec<_>>().join("\n"),12000));
    let task=Task{id:"finalreview".into(),prompt:prompt.clone(),read_paths:vec![],write_paths:vec![],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None};
    let (rs,_)=self.stage(j,&format!("c{}-final",j.round),&root,vec![model::task_json(&task,prompt,false,j.request.task_timeout_sec)],1).await?;
    let final_review=self.parse_structured::<Review>(j,format_repair::Kind::Review,&rs[0].summary).await?;
    if !matches!(final_review.verdict.as_str(),"pass"|"revise"|"blocked")||final_review.summary.trim().is_empty(){return Err("invalid final review".into());}
    j.final_review=Some(final_review.clone());self.save(j)?;
    if final_review.verdict=="pass"{
     self.verify_final_acceptance(j)?;
     if !j.pending_review_paths().is_empty(){return Err("salvaged artifacts still require their independent wave review".into());}
     for expected in &j.request.expected_outputs{if !j.artifacts.contains_key(expected){return Err(format!("required artifact not delivered: {expected}"));}}
     let low=j.request.prompt.to_lowercase();if j.dispatch_policy==0&&low.contains("pdf")&&(low.contains("translate")||low.contains("generate")||low.contains("翻译")||low.contains("生成"))&&!j.artifacts.keys().any(|p|p.to_ascii_lowercase().ends_with(".pdf")){return Err("requested PDF output missing".into());}
     let artifacts=j.artifacts.clone();let root_for_check=root.clone();tokio::task::spawn_blocking(move||{for(p,a)in artifacts{if model::artifact(&root_for_check,&p)?.sha256!=a.sha256{return Err(format!("artifact changed after review: {p}"));}}Ok::<(),String>(())}).await.map_err(|e|e.to_string())??;
     self.check_cancel(j)?;j.round_history.push(summary);j.status="completed".into();j.active_stage=None;self.save(j)?;return Ok(())
    }else if final_review.verdict=="blocked"{return Err(format!("final review blocked: {}",bounded(&final_review.summary,500)))}
    else{summary.push_str(&format!("; final reviewer requests another planning round: {}",bounded(&final_review.summary,2000)));}
   }
   j.round_history.push(bounded(&summary,4500));j.round+=1;j.plan=None;j.done_tasks.clear();self.save(j)?;
  }
  Err("campaign round budget exhausted; verified outputs preserved".into())
 }
}
fn tool_schema(name:&str,description:&str,properties:Value,required:&[&str])->Value{json!({"name":name,"description":description,"inputSchema":{"type":"object","properties":properties,"required":required,"additionalProperties":false}})}
fn tools()->Vec<Value>{let id=json!({"job_id":{"type":"string"}});vec![
 tool_schema("job_submit","Default: one end-to-end Task per complete deliverable. Gemini Lead identifies independent whole units; native queue refills up to four worker lanes immediately when a unit ends. Workers call MCP directly and own all internal steps. Returns a durable Job ID; independent Lead review and no sent-task replay.",json!({"prompt":{"type":"string"},"workspace":{"type":"string"},"idempotency_key":{"type":"string"},"max_parallel":{"type":"integer","minimum":1,"maximum":4},"max_rounds":{"type":"integer","minimum":1,"maximum":128},"task_timeout_sec":{"type":"integer","minimum":60,"maximum":43200,"default":7200},"expected_outputs":{"type":"array","items":{"type":"string"}},"required_acceptance":{"type":"array","description":"Optional operator-requested exact-output checks only. Explicit artifact_validator + read_only trusted native executable, fixed arguments with exactly one {artifact} path placeholder. Independently run per output in a private scratch copy; omit unless operator configured the validator.","items":{"type":"object","properties":{"output_path":{"type":"string"},"preset_id":{"type":"string"}},"required":["output_path","preset_id"],"additionalProperties":false},"maxItems":64}}),&["prompt"]),
 tool_schema("job_status","Read durable Job progress, revision and child status.",id.clone(),&["job_id"]),
 tool_schema("job_wait","Native event-driven wait; pass last revision, up to 90s.",json!({"job_id":{"type":"string"},"after_revision":{"type":"integer"},"timeout_ms":{"type":"integer","maximum":90000}}),&["job_id"]),
 tool_schema("job_cancel","Cancel exact queued, running or paused Job safely; retain output.",id.clone(),&["job_id"]),
 tool_schema("job_result","Read verified artifact/report handles and review outcome.",id.clone(),&["job_id"]),
 tool_schema("job_list","List native jobs and legacy read-only history; bounded pages.",json!({"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":200}}),&[]),
 tool_schema("job_health","Read gateway, Job engine and active/pending job health; no shell or browser operations.",json!({}),&[]),
 tool_schema("job_pool_prepare","Automatically prepare one Lead and four Gemini worker chat pages. Idle gateway only; reuse existing verified conversations, close only surplus verified idle Gemini chat pages and open only missing pages. No prompts, approvals or verification actions.",json!({}),&[]),
 tool_schema("job_resume","Safe recovery. dry_run first; actual resume requires exact returned revision, never replays sent/ambiguous stages.",json!({"job_id":{"type":"string"},"dry_run":{"type":"boolean"},"expected_revision":{"type":"integer"}}),&["job_id"]),
 tool_schema("job_recover_delivery","Adopt one natively recovered previously sent isolated delivery, without replay; requires successful task recovery, dry-run revision and exact delivery token. Quality review still required.",json!({"job_id":{"type":"string"},"task_id":{"type":"string"},"dry_run":{"type":"boolean"},"expected_revision":{"type":"integer"},"expected_delivery_token":{"type":"string"},"review_notes":{"type":"string","maxLength":4000}}),&["job_id","task_id"]),
 tool_schema("job_repair","Operator-authorized distinct correction of one known terminal failed sent item in an isolated write wave. Never replays original sent work. Preserves successful verified commits. Preview and exact revision/batch token required.",json!({"job_id":{"type":"string"},"failed_id":{"type":"string"},"instruction":{"type":"string"},"dry_run":{"type":"boolean"},"expected_revision":{"type":"integer"},"expected_batch_state_token":{"type":"string"},"continue_chat":{"type":"boolean"},"corrected_inputs":{"type":"array","items":{"type":"object","properties":{"path":{"type":"string"},"before_sha256":{"type":"string"},"after_sha256":{"type":"string"}},"required":["path","before_sha256","after_sha256"],"additionalProperties":false}}}),&["job_id","failed_id","instruction"])
]}
fn rpc_result(id:Value,v:Value)->Value{json!({"jsonrpc":"2.0","id":id,"result":v})}
fn rpc_error(id:Value,code:i32,message:&str)->Value{json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})}
async fn dispatch(engine:&Arc<JobEngine>,name:&str,a:Value)->Res<Value>{
 let jid=||a["job_id"].as_str().ok_or("job_id required".to_string());
 match name{
  "job_submit"=>engine.submit(serde_json::from_value(a).map_err(|e|e.to_string())?),
  "job_status"=>engine.status_value(jid()?),
  "job_wait"=>engine.wait(jid()?,a["after_revision"].as_u64(),a["timeout_ms"].as_u64().unwrap_or(30000)).await,
  "job_cancel"=>engine.cancel(jid()?),"job_result"=>engine.result(jid()?),
  "job_list"=>{let all=engine.list()?;let total=all.len();let offset=a["offset"].as_u64().unwrap_or(0).min(total as u64)as usize;let limit=a["limit"].as_u64().unwrap_or(100).clamp(1,200)as usize;Ok(json!({"jobs":all.into_iter().rev().skip(offset).take(limit).collect::<Vec<_>>(),"total":total,"next_offset":(offset+limit<total).then_some(offset+limit)}))},
  "job_health"=>{let t=engine.manager.current_tools();let finalizing=engine.runtime.finalizing_task_ids();let mut active=t.task_bus().map(|b|b.active_task_ids()).unwrap_or_default();active.extend(finalizing.iter().cloned());active.sort();active.dedup();Ok(json!({"status":"ok","engine":"rust_native","glm_json_repair":std::env::var_os(format_repair::CONFIG).is_some(),"fixed_conversation_lanes":std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(),"execution_worker_cap":engine.manager.max_global_workers.min(if std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(){4}else{usize::MAX}),"lead_lane_cap":if std::env::var_os("GEMLATCH_FIXED_CHAT_LANES_FILE").is_some(){1}else{0},"dedicated_browser_pool":std::env::var("GEMLATCH_DEDICATED_BROWSER_POOL").is_ok_and(|v|v=="1"),"workspace":t.root(),"active_job":engine.active(),"worker_cap":engine.manager.max_global_workers,"shell_exec":engine.manager.allow_shell_exec,"active_tasks":active,"finalizing_tasks":finalizing,"legacy_active_batches":engine.active_batches(engine.owner.lock().expect("job owner lock").batch.as_deref())?}))},
  "job_pool_prepare"=>{let t=engine.manager.current_tools();if engine.active()||!engine.runtime.finalizing_task_ids().is_empty()||engine.active_batches(None)?||t.task_bus().is_some_and(|b|b.active_task_count()>0||b.in_flight_calls()>0){return Err("gateway busy; pool preparation deferred".into());}gemlatch::delegate::prepare_fixed_chat_pool(engine.port,9222).await},
  "job_resume"=>engine.resume(jid()?,a["dry_run"].as_bool().unwrap_or(true),a["expected_revision"].as_u64()),
  "job_recover_delivery"=>engine.recover_delivery_with_notes(jid()?,a["task_id"].as_str().ok_or("task_id required")?,a["dry_run"].as_bool().unwrap_or(true),a["expected_revision"].as_u64(),a["expected_delivery_token"].as_str(),a["review_notes"].as_str().unwrap_or("")),
  "job_repair"=>engine.correct(jid()?,a["failed_id"].as_str().ok_or("failed_id required")?,a["instruction"].as_str().ok_or("instruction required")?,a["dry_run"].as_bool().unwrap_or(true),a["expected_revision"].as_u64(),a["expected_batch_state_token"].as_str(), &serde_json::from_value::<Vec<CorrectedInput>>(a.get("corrected_inputs").cloned().unwrap_or(json!([]))).map_err(|_|"invalid corrected_inputs")?,a["continue_chat"].as_bool().unwrap_or(false)),
  _=>Err("unknown job tool".into())
 }
}
async fn rpc(State(state):State<LocalAppState>,Json(req):Json<Value>)->Response{
 let Some(id)=req.get("id").cloned()else{return StatusCode::ACCEPTED.into_response()};
 let Some(engine)=state.jobs.as_ref()else{return Json(rpc_error(id,-32603,"native jobs require delegate-enabled runtime")).into_response()};
 let p=&req["params"];let method=req["method"].as_str().unwrap_or("");
 let response=match method{
  "initialize"=>rpc_result(id,json!({"protocolVersion":p["protocolVersion"].as_str().unwrap_or("2025-03-26"),"capabilities":{"tools":{}},"serverInfo":{"name":"gemlatch-native-lead","version":concat!(env!("CARGO_PKG_VERSION"),"+native-lead")},"instructions":"Native Rust Gemini Lead campaign. Only submit original prompt, status or result; do not use legacy dispatch."})),
  "tools/list"=>rpc_result(id,json!({"tools":tools()})),
  "ping"=>rpc_result(id,json!({})),
  "tools/call"=>{let name=p["name"].as_str().unwrap_or("");let args=p["arguments"].as_object().map(|x|Value::Object(x.clone())).unwrap_or(json!({}));match dispatch(engine,name,args).await{Ok(v)=>rpc_result(id,json!({"content":[{"type":"text","text":v.to_string()}],"structuredContent":v})),Err(e)=>rpc_result(id,json!({"isError":true,"content":[{"type":"text","text":e}]}))}},
  _=>rpc_error(id,-32601,"method not found")
 };
 Json(response).into_response()
}
pub(super) fn routes()->Router<LocalAppState>{Router::new().route("/local/jobs/mcp",post(rpc))}
#[doc = " Native stdio transport only; the gateway owns every Job/Campaign state and runner."]
pub(super) async fn stdio(port:u16)->super::AppResult<()>{
 use tokio::io::{AsyncBufReadExt,AsyncWriteExt,BufReader};
 let mut lines=BufReader::new(tokio::io::stdin()).lines();
 let stdout=Arc::new(tokio::sync::Mutex::new(tokio::io::stdout()));
 let sem=Arc::new(tokio::sync::Semaphore::new(24));
 let mut inflight=tokio::task::JoinSet::new();
 while let Some(line)=lines.next_line().await?{
  while inflight.try_join_next().is_some(){}
  if line.len()>1024*1024{continue;}
  let req:Value=match serde_json::from_str(&line){Ok(v)=>v,Err(_)=>continue};
  if req.get("id").is_none(){continue;}
  let permit=match sem.clone().try_acquire_owned(){Ok(p)=>p,Err(_)=>{let mut out=stdout.lock().await;let response=rpc_error(req["id"].clone(),-32603,"too many outstanding native MCP requests");out.write_all(response.to_string().as_bytes()).await?;out.write_all(b"\n").await?;out.flush().await?;continue;}};
  let out=stdout.clone();
  inflight.spawn(async move{
   let _permit=permit;
   let response=match post_json::<Value>(port,"/local/jobs/mcp",&req,Duration::from_secs(110)).await{Ok(v)=>v,Err(e)=>rpc_error(req["id"].clone(),-32603,&format!("native gateway unavailable: {e}"))};
   let mut stdout=out.lock().await;
   let _=stdout.write_all(response.to_string().as_bytes()).await;let _=stdout.write_all(b"\n").await;let _=stdout.flush().await;
  });
 }
 inflight.abort_all();
 Ok(())
}

#[cfg(test)]
mod tests {
 use super::*;
 use gemlatch::tools::AgentTools;
 use gemlatch::runtime_state::{BatchCheckpointItem,BATCH_CHECKPOINT_SCHEMA_VERSION};
 use std::collections::HashMap;
 use std::sync::RwLock;
 use axum::extract::State;
 #[test]
 fn unconfirmed_finish_only_adopts_exact_sent_and_never_sent_siblings(){
  let base="a".repeat(40);
  let old=BatchCheckpointItem{id:"old".into(),index:0,task_id:Some("t_aaa".into()),status:"gateway_unreachable".into(),exit_code:Some(10),exit_reason:Some("gateway_unreachable".into()),send_phase:"sent".into(),target_id:Some("target".into()),base_head:Some(base.clone()),..Default::default()};
  let good=BatchCheckpointItem{id:"good".into(),index:1,task_id:Some("t_bbb".into()),status:"completed".into(),exit_code:Some(0),send_phase:"sent".into(),base_head:Some(base.clone()),commit_sha:Some("b".repeat(40)),artifact_status:Some("verified".into()),report_path:Some("full.json".into()),..Default::default()};
  let unsent=BatchCheckpointItem{id:"new".into(),index:2,status:"queued".into(),send_phase:"not_sent".into(),base_head:Some(base.clone()),..Default::default()};
  let mut cp=BatchCheckpoint{status:"paused".into(),origin:gemlatch::runtime_state::BatchOrigin::LocalHost,paused_reason:Some("gateway_unreachable".into()),items:vec![old.clone(),good.clone(),unsent.clone()],..Default::default()};
  let token=RuntimeState::batch_state_token(&cp);
  assert_eq!(exact_unconfirmed_items(&cp,"t_aaa",&base).unwrap(),old);
  assert_eq!(RuntimeState::batch_state_token(&cp),token);
  cp.items[0].target_id=None;assert!(exact_unconfirmed_items(&cp,"t_aaa",&base).is_err());cp.items[0]=old;
  cp.items[1].task_id=Some("t_aaa".into());assert!(exact_unconfirmed_items(&cp,"t_aaa",&base).is_err());cp.items[1]=good;
  cp.items[2].worker_pid=Some(12);assert!(exact_unconfirmed_items(&cp,"t_aaa",&base).is_err());cp.items[2]=unsent.clone();
  cp.items[2].task_id=Some("t_ccc".into());assert!(exact_unconfirmed_items(&cp,"t_aaa",&base).is_err());cp.items[2]=unsent;
  cp.items[2].send_phase="send_state_unknown".into();assert!(exact_unconfirmed_items(&cp,"t_aaa",&base).is_err());
 }
 #[test]
 fn fixed_width_requires_the_active_native_manifest(){
  let manifest=json!({"batch_id":"j_fixture-c0-w0","max_parallel":4,"tasks":[{"id":"a"}]});
  let mut owner=Owner{job:Some("j_fixture".into()),batch:Some("j_fixture-c0-w0".into()),..Default::default()};
  assert_eq!(owner.fixed_width(&manifest,Some(4)),None);
  owner.fixed_manifest=Some(manifest.clone());
  assert_eq!(owner.fixed_width(&manifest,Some(4)),Some(4));
  assert_eq!(owner.fixed_width(&manifest,Some(2)),None);
  let mut other=manifest.clone();other["tasks"][0]["id"]=json!("b");
  assert_eq!(owner.fixed_width(&other,Some(4)),None);
  owner.job=None;
  assert_eq!(owner.fixed_width(&manifest,Some(4)),None);
 }
 #[test]
 fn missing_child_checkpoint_is_never_evidence_of_unsent(){
  let mut stage=Stage::default();assert!(!missing_checkpoint_safe_to_admit(&stage));
  stage.admission=Some("not_attempted".into());assert!(missing_checkpoint_safe_to_admit(&stage));
  stage.admission=Some("attempted".into());assert!(!missing_checkpoint_safe_to_admit(&stage));
  stage.admission=Some("confirmed".into());assert!(!missing_checkpoint_safe_to_admit(&stage));
  stage.admission=Some("not_attempted".into());stage.progress=json!({"items":[{"send_phase":"sent"}]});assert!(!missing_checkpoint_safe_to_admit(&stage));
 }
 #[test]
 fn isolated_correction_eligibility_does_not_replay_sent_tasks(){
   let base="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
   let good=BatchCheckpointItem{id:"good".into(),status:"completed".into(),send_phase:"sent".into(),exit_code:Some(0),base_head:Some(base.into()),commit_sha:Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),artifact_status:Some("verified".into()),..Default::default()};
   let bad=BatchCheckpointItem{id:"bad".into(),status:"failed".into(),send_phase:"sent".into(),exit_code:Some(2),exit_reason:Some("failed".into()),base_head:Some(base.into()),task_id:Some("t_failed".into()),report_path:Some("report.json".into()),..Default::default()};
   let mut cp=BatchCheckpoint{status:"partial".into(),items:vec![good.clone(),bad.clone()],..Default::default()};
   assert!(!safe_partial(&cp));assert!(correction_items(&cp,"bad",base).is_ok());
   cp.items[1].send_phase="send_state_unknown".into();assert!(correction_items(&cp,"bad",base).is_err());
   cp.items[1]=bad.clone();cp.items[1].retained_worktree=Some(PathBuf::from("retained"));assert!(correction_items(&cp,"bad",base).is_err());
   cp.items[1]=bad;cp.items[0].base_head=Some("different".into());assert!(correction_items(&cp,"bad",base).is_err());
 }

 #[test]
 fn retained_delivery_recovery_only_accepts_exact_sent_partial_item(){
  let base="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  let good=BatchCheckpointItem{id:"good".into(),index:0,task_id:Some("t_aaa".into()),status:"completed".into(),send_phase:"sent".into(),exit_code:Some(0),base_head:Some(base.into()),commit_sha:Some("b".repeat(40)),artifact_status:Some("verified".into()),..Default::default()};
  let target=BatchCheckpointItem{id:"retained".into(),index:1,task_id:Some("t_bbb".into()),status:"delivery_incomplete".into(),send_phase:"sent".into(),exit_code:Some(gemlatch::delegate::EXIT_LOCAL_ERROR),exit_reason:Some("delivery_incomplete".into()),base_head:Some(base.into()),artifact_status:Some("worktree_retained".into()),retained_worktree:Some(PathBuf::from("retained")),isolation_branch:Some("gemlatch/t_bbb".into()),report_path:Some("report.json".into()),..Default::default()};
  let mut cp=BatchCheckpoint{status:"partial".into(),items:vec![good,target.clone()],..Default::default()};
  assert_eq!(recovery_items(&cp,"t_bbb",base).unwrap(),target);
  assert!(!safe_partial(&cp));assert!(correction_items(&cp,"retained",base).is_err());
  for phase in ["not_sent","send_state_unknown"]{cp.items[1].send_phase=phase.into();assert!(recovery_items(&cp,"t_bbb",base).is_err());}
  cp.items[1]=target.clone();cp.items[1].index=0;assert!(recovery_items(&cp,"t_bbb",base).is_err());
  cp.items[1]=target.clone();cp.items[1].retained_worktree=None;assert!(recovery_items(&cp,"t_bbb",base).is_err());
  cp.items[1]=target.clone();cp.items[0].artifact_status=None;assert!(recovery_items(&cp,"t_bbb",base).is_err());
 }

 #[test]
 fn serial_review_correction_requires_terminal_specific_needs_input(){
  let i=BatchCheckpointItem{id:"one".into(),status:"needs_input".into(),send_phase:"sent".into(),exit_reason:Some("needs_input".into()),exit_code:Some(3),task_id:Some("task_test".into()),report_path:Some("report.json".into()),..Default::default()};
  let mut cp=BatchCheckpoint{status:"failed".into(),items:vec![i],..Default::default()};
  assert!(correction_items(&cp,"one","base").is_ok());
  assert!(!safe_partial(&cp));
  cp.items[0].exit_reason=Some("needs_human".into());assert!(correction_items(&cp,"one","base").is_err());
  cp.items[0].exit_reason=Some("needs_input".into());cp.items[0].send_phase="send_state_unknown".into();assert!(correction_items(&cp,"one","base").is_err());
 }
 #[test]
 fn no_replay_of_ambiguous_or_human_blocked(){
   let completed=BatchCheckpointItem{status:"completed".into(),exit_code:Some(0),send_phase:"sent".into(),id:"done".into(),..Default::default()};
   let unsent=BatchCheckpointItem{status:"failed".into(),exit_code:Some(1),send_phase:"not_sent".into(),id:"next".into(),exit_reason:Some("cdp_unavailable".into()),..Default::default()};
   let mut cp=BatchCheckpoint{status:"partial".into(),items:vec![completed.clone(),unsent.clone()],..Default::default()};
   assert!(safe_partial(&cp));
   cp.items[1].send_phase="sent".into();assert!(!safe_partial(&cp));
   cp.items[1]=unsent;cp.items[1].exit_reason=Some("needs_human".into());assert!(!safe_partial(&cp));
   let s=Stage{preserved:vec![completed],..Default::default()};
   let merged=combine(&s,BatchCheckpoint{items:vec![BatchCheckpointItem{id:"next".into(),..Default::default()}],..Default::default()}).unwrap();assert_eq!(merged.items.len(),2);
 }
 fn manager(temp:&Path,port:u16)->Arc<WorkspaceManager>{
  let root=temp.join("project");fs::create_dir_all(&root).unwrap();let allow=temp.join("allowlist.toml");fs::write(&allow,include_str!("../../allowlist.toml")).unwrap();
  let tools=AgentTools::new(&root,&allow).unwrap().with_delegate(true).unwrap();
  Arc::new(WorkspaceManager{workspace_lock:Mutex::new(HashMap::new()),current:Arc::new(RwLock::new(Arc::new(tools))),task_tools:Arc::new(RwLock::new(HashMap::new())),switch_lock:tokio::sync::Mutex::new(()),allowlist_path:allow.clone(),key_file_path:temp.join("secret.key"),lead_key_file_path:temp.join("lead.key"),allow_shell_exec:false,enable_delegate:true,ignore_approval_cards:false,enable_web_lead:false,max_global_workers:4,allow_read_image:false,unrestricted_fs:false,protected_paths:vec![allow],cli_read_roots:vec![],allow_broad_read_root:false,no_redact:false,runtime:Some(Arc::new(RuntimeState::open(temp,port).unwrap())),redaction_keys:vec![]})
 }
 fn args(key:&str)->SubmitArgs{SubmitArgs{prompt:"analyze sample".into(),workspace:None,idempotency_key:Some(key.into()),max_parallel:4,max_rounds:4,task_timeout_sec:Some(60),expected_outputs:vec![],required_acceptance:vec![]}}
 fn isolated_job_fixture(temp:&Path,port:u16)->(Arc<JobEngine>,Job){
  let manager=manager(temp,port);let runtime=manager.runtime.clone().unwrap();
  let store=gemlatch::runtime_state::make_directory(&runtime.reports().parent().unwrap().join("jobs")).unwrap();
  let root=manager.current_tools().root().to_path_buf();
  let e=Arc::new(JobEngine{manager,runtime,port,store,lock:Mutex::new(()),owner:Mutex::new(Owner::default()),change:watch::channel(0).0,wake:Notify::new(),shutdown:CancellationToken::new()});
  let j=serde_json::from_value(json!({"schema_version":2,"job_id":"j_00000000000000000009","request":{"prompt":"fixture","workspace":root,"max_parallel":4,"max_rounds":1,"task_timeout_sec":600,"expected_outputs":[]},"status":"executing","dispatch_policy":1,"revision":1,"created_at":1,"updated_at":1})).unwrap();
  (e,j)
 }

 fn acceptance_test_config()->String{
  #[cfg(windows)] let (program,args)=(PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32/findstr.exe"),vec!["/L","/C:approved","{artifact}"]);
  #[cfg(not(windows))] let (program,args)=(PathBuf::from("/usr/bin/grep"),vec!["-F","approved","{artifact}"]);
  assert!(program.is_file());
  format!("max_timeout_ms = 10000\n[presets.artifact_check]\nread_only = true\nartifact_validator = true\nprogram = {}\nfixed_args = {}\nallow_extra_args = false\n",
    serde_json::to_string(&program.to_string_lossy().replace('\\',"/")).unwrap(),serde_json::to_string(&args).unwrap())
 }
 #[tokio::test]
 async fn required_acceptance_pins_operator_receipts_and_actual_artifact_bytes(){
  use gemlatch::task_bus::{SubmitTaskRequest,AcceptanceRecordInput,AcceptanceCommandResult};
  let temp=tempfile::tempdir().unwrap();let (e,mut j)=isolated_job_fixture(temp.path(),41989);
  let root=j.request.workspace.clone();let allow=e.manager.allowlist_path.clone();fs::write(&allow,acceptance_test_config()).unwrap();
  let declared=vec!["out.txt".into()];
  let requested=vec![RequiredAcceptanceArg{output_path:"out.txt".into(),preset_id:"artifact_check".into()}];
  assert!(e.required_rules(&root,&[],&requested,None).is_err());
  let mut wrong=requested.clone();wrong[0].preset_id="unknown".into();assert!(e.required_rules(&root,&declared,&wrong,None).is_err());
  fs::write(&allow,acceptance_test_config().replace("read_only = true","read_only = false")).unwrap();assert!(e.required_rules(&root,&declared,&requested,None).is_err());fs::write(&allow,acceptance_test_config()).unwrap();
  let config=acceptance_test_config();
  for bad in [config.replace("artifact_validator = true","artifact_validator = false"),config.replace("{artifact}","out.txt"),config.replace("{artifact}","{artifact}\",\"{artifact}"),config.replace("{artifact}","validator.py\",\"{artifact}"),config.replace("{artifact}","settings.json\",\"{artifact}")]{
   fs::write(&allow,bad).unwrap();assert!(e.required_rules(&root,&declared,&requested,None).is_err());
  }
  let interpreter=if cfg!(windows){"C:/trusted/python.exe"}else{"/usr/bin/python3"};
  fs::write(&allow,format!("max_timeout_ms=10000\n[presets.artifact_check]\nread_only=true\nartifact_validator=true\nprogram={:?}\nfixed_args=[\"{{artifact}}\"]\nallow_extra_args=false\n",interpreter)).unwrap();
  assert!(e.required_rules(&root,&declared,&requested,None).is_err());
  fs::write(&allow,config).unwrap();
  let rules=e.required_rules(&root,&declared,&requested,None).unwrap();assert_eq!(rules.len(),1);
  let command=format!("preset:artifact_check {}",gemlatch::exec::artifact_acceptance_arg("out.txt").unwrap());
  let ex=e.required_executor(&root).unwrap();
  let path="普通 space.txt";
  fs::write(root.join(path),b"approved\n").unwrap();
  let encoded=gemlatch::exec::artifact_acceptance_arg(path).unwrap();
  assert!(ex.validate("artifact_check",&[]).is_err());
  assert!(ex.validate("artifact_check",&[path.into()]).is_err());
  assert!(ex.validate("artifact_check",&[encoded.clone(),"--extra".into()]).is_err());
  assert!(gemlatch::exec::artifact_acceptance_arg("../outside").is_err());
  assert!(ex.execute("artifact_check",&[path.into()],None,CancellationToken::new()).await.is_err());
  assert!(ex.execute("artifact_check",&[encoded],None,CancellationToken::new()).await.unwrap().passed());
  fs::remove_file(root.join(path)).unwrap();
  let mut submit=args("profile-idempotency");submit.expected_outputs=declared.clone();submit.required_acceptance=requested.clone();let first=e.submit(submit.clone()).unwrap();assert_eq!(e.submit(submit.clone()).unwrap()["job_id"],first["job_id"]);submit.required_acceptance.clear();assert!(e.submit(submit).is_err());
  j.request.expected_outputs=declared.clone();j.request.required_acceptance=rules.clone();
  let t:Task=serde_json::from_value(json!({"id":"writer","prompt":"produce","write_paths":["out.txt"]})).unwrap();
  let spec=e.task_with_required_acceptance(&j,&t,"produce".into(),true).unwrap();assert_eq!(spec["acceptance"],json!([command.clone()]));
  let mut alias=t.clone();alias.write_paths=vec!["OUT.txt".into()];assert!(required_commands(&rules,&alias).is_err());
  let mut readonly=t.clone();readonly.write_paths.clear();let spec=e.task_with_required_acceptance(&j,&readonly,"inspect".into(),false).unwrap();assert!(spec["acceptance"].is_null());
  let bus=e.manager.current_tools().task_bus().unwrap();
  let req:SubmitTaskRequest=serde_json::from_value(json!({"prompt":"test fixture","template":"build","managed":{},"batch_id":"fixture-batch","batch_index":0,"acceptance_commands":[command.clone()]})).unwrap();
  let task=bus.submit_task(req).unwrap();
  let item=BatchCheckpointItem{id:t.id.clone(),task_id:Some(task.task_id.clone()),status:"completed".into(),exit_code:Some(0),send_phase:"sent".into(),..Default::default()};
  assert!(e.verify_worker_required(&j,std::slice::from_ref(&t),std::slice::from_ref(&item)).is_err());
  bus.record_acceptance_pass_and_complete(&task.task_id,AcceptanceRecordInput{total_duration_ms:1,results:vec![AcceptanceCommandResult{command:command.clone(),passed:true,exit_code:Some(0),timed_out:false,duration_ms:1,output_tail:String::new(),verification:None}],summary:"fixture only".into(),changed_files:vec![],verification:None,blockers:vec![],questions:vec![],risk_points:vec![],symbol_summary:None}).unwrap();
  e.verify_worker_required(&j,std::slice::from_ref(&t),std::slice::from_ref(&item)).unwrap();
  let source=temp.path().join("delivery");fs::write(&source,b"approved\n").unwrap();
  let delivery=Delivery{path:"out.txt".into(),source:source.clone(),prior:None,sha256:model::hash(b"approved\n"),bytes:9};
  assert!(e.verify_delivery_receipts(&j,std::slice::from_ref(&delivery)).is_err());
  let receipts=native_artifact_acceptance(&root,&allow,std::slice::from_ref(&delivery),&rules,&task.task_id,CancellationToken::new()).await.unwrap();
  assert_eq!(receipts.len(),1);for(path,preset,receipt)in receipts{j.required_acceptance_receipts.entry(path).or_default().insert(preset,receipt);}
  e.verify_delivery_receipts(&j,std::slice::from_ref(&delivery)).unwrap();assert!(!root.join("out.txt").exists());
  j.artifacts.insert("out.txt".into(),Artifact{path:"out.txt".into(),sha256:delivery.sha256.clone(),bytes:delivery.bytes});
  e.verify_final_acceptance(&j).unwrap();
  fs::write(&source,b"rejected\n").unwrap();
  assert!(e.verify_delivery_receipts(&j,std::slice::from_ref(&delivery)).is_err());
  let bad=Delivery{sha256:model::hash(b"rejected\n"),..delivery};
  assert!(native_artifact_acceptance(&root,&allow,&[bad],&rules,&task.task_id,CancellationToken::new()).await.is_err());
  let first=temp.path().join("first");let second=temp.path().join("second");fs::write(&first,b"approved\n").unwrap();fs::write(&second,b"rejected\n").unwrap();
  let both=vec![Delivery{path:"out.txt".into(),source:first,prior:None,sha256:model::hash(b"approved\n"),bytes:9},Delivery{path:"other.txt".into(),source:second,prior:None,sha256:model::hash(b"rejected\n"),bytes:9}];
  let mut same=rules.clone();same.push(RequiredAcceptanceRule{output_path:"other.txt".into(),..rules[0].clone()});
  assert!(native_artifact_acceptance(&root,&allow,&both,&same,&task.task_id,CancellationToken::new()).await.is_err());
  fs::write(&both[1].source,b"approved\n").unwrap();
  let mut both_approved=both.clone();both_approved[1].sha256=model::hash(b"approved\n");
  assert_eq!(native_artifact_acceptance(&root,&allow,&both_approved,&same,&task.task_id,CancellationToken::new()).await.unwrap().len(),2);
  let stage=staging::snapshot(&root,&root.join(".mcp-trash/required-fixture"),std::slice::from_ref(&t)).unwrap();
  atomic(&e.path(&j.job_id).unwrap(),&j).unwrap();fs::write(stage.path.join("out.txt"),b"rejected\n").unwrap();
  assert!(e.collect_required(&mut j,&stage,std::slice::from_ref(&t),std::slice::from_ref(&item),false).await.is_err());assert!(!root.join("out.txt").exists());
  fs::write(stage.path.join("out.txt"),b"approved\n").unwrap();let verified=e.collect_required(&mut j,&stage,std::slice::from_ref(&t),std::slice::from_ref(&item),false).await.unwrap();assert_eq!(verified.len(),1);e.verify_delivery_receipts(&j,&verified).unwrap();assert!(!root.join("out.txt").exists());
  fs::write(&allow,acceptance_test_config().replace("approved","different")).unwrap();
  assert!(e.verify_required_profile(&j).is_err());assert!(e.verify_final_acceptance(&j).is_err());
  assert_eq!(e.required_rules(&root,&declared,&requested,Some(&j.request)).unwrap(),rules);
  assert!(e.required_rules(&root,&declared,&[],Some(&j.request)).is_err());
  assert!(!root.join("out.txt").exists());
 }

 #[tokio::test]
 async fn paused_batch_drains_original_scheduler_before_job_pause_and_refreshes_progress(){
  let temp=tempfile::tempdir().unwrap();let (e,mut j)=isolated_job_fixture(temp.path(),41986);
  let root=j.request.workspace.clone();let id=j.job_id.clone();let name="c0-w0";let bid=format!("{id}-{name}");
  let specs=vec![json!({"id":"running","prompt":"task one"}),json!({"id":"queued","prompt":"task two"})];
  let mut cp=BatchCheckpoint{schema_version:BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:bid.clone(),status:"paused".into(),paused_reason:Some("cdp_unavailable".into()),workspace_root:Some(root.clone()),revision:1,scheduler_pid:Some(std::process::id()),max_parallel:2,
   items:vec![BatchCheckpointItem{id:"running".into(),task_id:Some("task_abc".into()),status:"running".into(),send_phase:"sent".into(),worker_pid:Some(std::process::id()),..Default::default()},BatchCheckpointItem{id:"queued".into(),index:1,status:"queued".into(),send_phase:"not_sent".into(),..Default::default()}],..Default::default()};
  e.runtime.set_batch_checkpoint(&cp).unwrap();
  assert!(e.active_batches(None).unwrap());assert!(!e.active_batches(Some(&bid)).unwrap());
  j.active_stage=Some(name.into());j.stages.insert(name.into(),Stage{batch_id:bid.clone(),request_hash:model::hash(&serde_json::to_vec(&specs).unwrap()),workspace:root.clone(),admission:Some("confirmed".into()),..Default::default()});
  atomic(&e.path(&id).unwrap(),&j).unwrap();
  let runner=e.clone();let handle=tokio::spawn(async move{let error=runner.stage(&mut j,name,&root,specs,2).await.unwrap_err();(j,error)});
  let deadline=tokio::time::Instant::now()+Duration::from_secs(8);let mut rx=e.change.subscribe();
  loop{if e.status_value(&id).unwrap()["status"]=="draining"{break;}assert!(tokio::time::timeout_at(deadline,rx.changed()).await.is_ok());}
  assert!(!handle.is_finished());
  let mut old=e.read(&id).unwrap();old.status="paused".into();assert!(!e.resume_preview(&old).unwrap().0);
  let stale=old.stages[name].progress.clone();
  cp.revision+=1;cp.scheduler_pid=None;cp.items[0].worker_pid=None;cp.items[0].status="timed_out".into();cp.items[0].exit_code=Some(5);cp.items[1].status="paused".into();
  let finalizer=e.runtime.try_begin_task_finalization("task_abc").unwrap().unwrap();
  e.runtime.set_batch_checkpoint(&cp).unwrap();
  assert!(e.active_batches(None).unwrap(),"detached finalizer keeps paused batch busy after scheduler exit");
  drop(finalizer);
  assert!(!e.active_batches(None).unwrap());
  let (mut j,error)=tokio::time::timeout(Duration::from_secs(8),handle).await.unwrap().unwrap();
  assert!(error.contains("paused; preserved for review/resume"));
  assert_eq!(j.stages[name].progress["items"][0]["status"],"timed_out");
  assert_eq!(j.stages[name].request_hash,old.stages[name].request_hash);
  j.status="paused".into();j.stages.get_mut(name).unwrap().progress=stale.clone();atomic(&e.path(&id).unwrap(),&j).unwrap();
  let status=e.status_value(&id).unwrap();assert_eq!(status["status"],"paused");
  assert_eq!(status["progress"]["items"][0]["status"],"timed_out");assert_eq!(status["progress"]["paused_reason"],"cdp_unavailable");
  assert_eq!(e.result(&id).unwrap()["progress"],status["progress"]);
  assert_eq!(e.read(&id).unwrap().stages[name].progress,stale);
 }
 #[tokio::test]
 async fn drained_paused_wave_salvages_only_completed_scoped_sibling_without_quality_pass(){
  use gemlatch::{delegate::DelegateReport, runtime_state::IsolationResult, task_bus::TaskStatus};
  let temp=tempfile::tempdir().unwrap();let (e,mut j)=isolated_job_fixture(temp.path(),41987);
  let root=j.request.workspace.clone();let id=j.job_id.clone();let name="c0-w0";let bid=format!("{id}-{name}");
  fs::write(root.join("input.txt"),"input").unwrap();
  let task=|id:&str,out:&str|Task{id:id.into(),prompt:"complete".into(),read_paths:vec!["input.txt".into()],write_paths:vec![out.into()],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None};
  let tasks=vec![task("good","good.txt"),task("bad","bad.txt")];
  let snap=staging::snapshot(&root,&root.join(".mcp-trash").join(&id),&tasks).unwrap();
  let git=|dir:&Path,args:&[&str]|{let out=std::process::Command::new("git").arg("-C").arg(gemlatch::sandbox::strip_verbatim_prefix(dir)).args(args).output().unwrap();assert!(out.status.success(),"{}",String::from_utf8_lossy(&out.stderr));String::from_utf8(out.stdout).unwrap().trim().to_owned()};
  let checkout=temp.path().join("good");git(&snap.path,&["worktree","add","--detach",checkout.to_str().unwrap(),&snap.base]);
  fs::write(checkout.join("good.txt"),"verified sibling").unwrap();git(&checkout,&["add","--","good.txt"]);git(&checkout,&["commit","-qm","good"]);
  let sha=git(&checkout,&["rev-parse","HEAD"]);
  let tid="t_11111111111111111111111111111111";let path=e.runtime.reports().join(format!("{tid}.json"));
  let report=DelegateReport{task_id:tid.into(),status:TaskStatus::Completed,exit_code:0,exit_reason:"completed".into(),send_phase:Some("sent".into()),summary:"whole verified sibling".into(),isolation:Some(IsolationResult{artifact_status:Some("verified".into()),commit_sha:Some(sha.clone()),..Default::default()}),..Default::default()};
  atomic(&path,&report).unwrap();
  let mut cp=BatchCheckpoint{schema_version:BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:bid.clone(),status:"paused".into(),paused_reason:Some("cdp_unavailable".into()),workspace_root:Some(snap.path.clone()),revision:1,scheduler_pid:Some(std::process::id()),
   items:vec![BatchCheckpointItem{id:"good".into(),task_id:Some(tid.into()),status:"completed".into(),send_phase:"sent".into(),exit_code:Some(0),base_head:Some(snap.base.clone()),commit_sha:Some(sha.clone()),artifact_status:Some("verified".into()),report_path:Some(path.to_string_lossy().into_owned()),..Default::default()},
    BatchCheckpointItem{id:"bad".into(),index:1,task_id:Some("t_22222222222222222222222222222222".into()),status:"timed_out".into(),send_phase:"sent".into(),exit_code:Some(5),base_head:Some(snap.base.clone()),commit_sha:Some(sha),artifact_status:Some("verified".into()),..Default::default()}],..Default::default()};
  e.runtime.set_batch_checkpoint(&cp).unwrap();
  j.active_stage=Some(name.into());j.stages.insert(name.into(),Stage{batch_id:bid,workspace:snap.path.clone(),admission:Some("confirmed".into()),..Default::default()});
  j.works.insert(name.into(),Work{snapshot:Some(snap.clone()),..Default::default()});atomic(&e.path(&id).unwrap(),&j).unwrap();
  e.salvage_partial(&mut j,name,&tasks,&snap).await.unwrap();assert!(!root.join("good.txt").exists());
  cp.scheduler_pid=None;cp.revision+=1;e.runtime.set_batch_checkpoint(&cp).unwrap();
  e.salvage_partial(&mut j,name,&tasks,&snap).await.unwrap();
  assert_eq!(fs::read_to_string(root.join("good.txt")).unwrap(),"verified sibling");assert!(!root.join("bad.txt").exists());
  assert_eq!(j.artifacts.len(),1);assert_eq!(j.stages[name].reports.len(),1);assert_eq!(j.stages[name].reports[0].task_id,tid);
  assert!(!j.stages[name].done&&!j.works[name].published&&j.reviews.is_empty()&&j.final_review.is_none());
  e.salvage_partial(&mut j,name,&tasks,&snap).await.unwrap();assert_eq!(j.stages[name].reports.len(),1);
  let result=e.result(&id).unwrap();assert_eq!(result["reports"].as_array().unwrap().len(),1);
  assert_eq!(result["salvaged_pending_review"],json!(["good.txt"]));assert_eq!(result["salvaged_pending_review_count"],1);
  j.stages.insert("c0-w1".into(),Stage{salvaged_pending_review:BTreeSet::from(["other.txt".into()]),..Default::default()});
  j.mark_wave_reviewed(name);assert_eq!(j.pending_review_paths(),BTreeSet::from(["other.txt"]));
 }
 #[tokio::test]
 async fn legacy_completed_review_stage_preserves_prompt_hash_without_dispatch(){
  let temp=tempfile::tempdir().unwrap();let port=41984;let manager=manager(temp.path(),port);
  let runtime=manager.runtime.clone().unwrap();let store=runtime.reports().parent().unwrap().join("jobs");
  let store=gemlatch::runtime_state::make_directory(&store).unwrap();
  let root=manager.current_tools().root().to_path_buf();
  let e=JobEngine{manager,runtime,port,store,lock:Mutex::new(()),owner:Mutex::new(Owner::default()),change:watch::channel(0).0,wake:Notify::new(),shutdown:CancellationToken::new()};
  let raw=json!({"schema_version":2,"job_id":"j_00000000000000000001","request":{"prompt":"fixture","workspace":root,"max_parallel":4,"max_rounds":1,"task_timeout_sec":600,"expected_outputs":[]},"status":"paused","dispatch_policy":1,"revision":71,"created_at":1,"updated_at":1});
  let mut j:Job=serde_json::from_value(raw).unwrap();
  assert_eq!(j.prompt_version,0);
  let name="c0-w0-v0";let bid=format!("{}-{name}",j.job_id);let tid="task_legacy_review";
  let legacy=model::structured_prompt(model::REVIEWER,j.prompt_version).unwrap();
  let task=Task{id:"review0".into(),prompt:legacy.clone(),read_paths:vec![],write_paths:vec![],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None};
  let specs=vec![model::task_json(&task,legacy,false,600)];
  let request_hash=model::hash(&serde_json::to_vec(&specs).unwrap());
  let report=e.runtime.reports().join(format!("{tid}.json"));
  atomic(&report,&json!({"task_id":tid,"exit_code":0,"summary":"saved review"})).unwrap();
  let cp=BatchCheckpoint{schema_version:BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:bid.clone(),status:"completed".into(),workspace_root:Some(root.clone()),revision:1,items:vec![BatchCheckpointItem{id:"review0".into(),task_id:Some(tid.into()),status:"completed".into(),send_phase:"sent".into(),exit_code:Some(0),report_path:Some(report.to_string_lossy().into_owned()),..Default::default()}],..Default::default()};
  e.runtime.set_batch_checkpoint(&cp).unwrap();
  j.stages.insert(name.into(),Stage{batch_id:bid.clone(),request_hash:request_hash.clone(),workspace:root.clone(),done:true,admission:Some("confirmed".into()),..Default::default()});
  atomic(&e.path(&j.job_id).unwrap(),&j).unwrap();
  let (reports,completed)=e.stage(&mut j,name,&root,specs,1).await.unwrap();
  assert_eq!(reports.len(),1);assert_eq!(reports[0].task_id,tid);assert_eq!(completed.revision,1);
  assert_eq!(e.read(&j.job_id).unwrap().revision,71);
  let upgraded=model::structured_prompt(model::REVIEWER,model::CURRENT_PROMPT_VERSION).unwrap();
  let changed=vec![model::task_json(&task,upgraded,false,600)];
  assert_eq!(e.stage(&mut j,name,&root,changed,1).await.unwrap_err(),"stage replay identity mismatch");
  assert_eq!(e.read(&j.job_id).unwrap().stages[name].request_hash,request_hash);
  assert_eq!(e.runtime.batch_progress(&bid).unwrap().unwrap().revision,1);
  j.prompt_version=255;
  assert!(!e.resume_preview(&j).unwrap().0);
  assert!(e.run_job(&mut j).await.is_err());
 }
 #[tokio::test]
 async fn queued_cancel_and_stable_idempotency(){
  let temp=tempfile::tempdir().unwrap();let shut=CancellationToken::new();let e=JobEngine::new(manager(temp.path(),41983),41983,shut.clone()).unwrap();
  let a=e.submit(args("key")).unwrap();let id=a["job_id"].as_str().unwrap();assert_eq!(e.read(id).unwrap().prompt_version,model::CURRENT_PROMPT_VERSION);assert_eq!(e.submit(args("key")).unwrap()["job_id"],id);
  assert_eq!(e.cancel(id).unwrap()["status"],"cancelled");let b=e.submit(args("key")).unwrap();assert_eq!(b["status"],"cancelled");shut.cancel();
 }
 #[tokio::test]
 async fn partial_isolated_wave_salvages_and_corrects_only_failed_task(){
  let temp=tempfile::tempdir().unwrap();let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let port=listener.local_addr().unwrap().port();
  let manager=manager(temp.path(),port);let shutdown=CancellationToken::new();let e=JobEngine::new(manager,port,shutdown.clone()).unwrap();
  let root=fs::canonicalize(e.manager.current_tools().root()).unwrap();fs::write(root.join("input.txt"),"input").unwrap();
  let req=e.submit(args("correct-fixture")).unwrap();let id=req["job_id"].as_str().unwrap().to_owned();let mut j=e.read(&id).unwrap();
  j.status="paused".into();j.active_stage=Some("c0-w0".into());e.save(&mut j).unwrap();
  let make=|id:&str,path:&str|Task{id:id.into(),prompt:"make artifact".into(),read_paths:vec!["input.txt".into()],write_paths:vec![path.into()],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None};
  let tasks=vec![make("good","good.txt"),make("bad","bad.txt")];
  let snap=staging::snapshot(&root,&root.join(".mcp-trash/managed-lead-staging").join(&id).join("c0-w0"),&tasks).unwrap();
  let git=|dir:&Path,args:&[&str]|{
   let out=std::process::Command::new("git").arg("-C").arg(gemlatch::sandbox::strip_verbatim_prefix(dir)).args(args).output().unwrap();
   assert!(out.status.success(),"{}",String::from_utf8_lossy(&out.stderr));String::from_utf8(out.stdout).unwrap().trim().to_owned()
  };
  let wt=temp.path().join("good-artifact");git(&snap.path,&["worktree","add","--detach",wt.to_str().unwrap(),&snap.base]);
  fs::write(wt.join("good.txt"),"original verified delivery").unwrap();git(&wt,&["add","good.txt"]);git(&wt,&["commit","-qm","verified"]);
  let sha=git(&wt,&["rev-parse","HEAD"]);
  let good_id="t_11111111111111111111111111111111";let bad_id="t_22222222222222222222222222222222";
  let good_report=e.runtime.reports().join(format!("{good_id}.json"));atomic(&good_report,&json!({"task_id":good_id,"status":"completed","exit_code":0,"summary":"good complete"})).unwrap();
  let bad_report=e.runtime.reports().join(format!("{bad_id}.json"));atomic(&bad_report,&json!({"task_id":bad_id,"status":"failed","exit_code":2,"send_phase":"sent","summary":"old validator failed","action_required":null})).unwrap();
  let bid=format!("{id}-c0-w0");
  let cp=BatchCheckpoint{schema_version:BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:bid.clone(),status:"partial".into(),workspace_root:Some(snap.path.clone()),revision:1,
   items:vec![
    BatchCheckpointItem{id:"good".into(),task_id:Some(good_id.into()),status:"completed".into(),exit_code:Some(0),send_phase:"sent".into(),base_head:Some(snap.base.clone()),commit_sha:Some(sha),artifact_status:Some("verified".into()),report_path:Some(good_report.to_string_lossy().into_owned()),..Default::default()},
    BatchCheckpointItem{id:"bad".into(),index:1,task_id:Some(bad_id.into()),status:"failed".into(),exit_code:Some(2),exit_reason:Some("failed".into()),send_phase:"sent".into(),base_head:Some(snap.base.clone()),report_path:Some(bad_report.to_string_lossy().into_owned()),..Default::default()}
   ],..Default::default()};
  e.runtime.set_batch_checkpoint(&cp).unwrap();j.plan=Some(Plan{summary:"fixture".into(),shared_requirements:"fixture standards".into(),tasks,campaign_complete:true,continuation:String::new()});
  j.stages.insert("c0-w0".into(),Stage{batch_id:bid.clone(),workspace:snap.path.clone(),..Default::default()});
  j.works.insert("c0-w0".into(),Work{snapshot:Some(snap),..Default::default()});e.save(&mut j).unwrap();
  let rt=e.runtime.clone();let seen=Arc::new(Mutex::new(Vec::<String>::new()));let capture=seen.clone();
  let router=Router::new().route("/local/batches:submit",post(move|Json(req):Json<Value>|{
   let rt=rt.clone();let capture=capture.clone();async move{
    let m=&req["manifest"];let bid=m["batch_id"].as_str().unwrap();capture.lock().unwrap().push(bid.to_owned());let mut items=vec![];
    for(idx,t)in m["tasks"].as_array().unwrap().iter().enumerate(){
     let tid=format!("task_{}_{}",bid,idx);let tid_path=rt.reports().join(format!("{tid}.json"));
     let summary=if bid.contains("-correction1"){
      assert!(t["id"].as_str().unwrap().starts_with("fix-"));assert_eq!(m["tasks"].as_array().unwrap().len(),1);
      let workspace=PathBuf::from(m["workspace_root"].as_str().unwrap());fs::write(workspace.join("bad.txt"),"corrected delivery").unwrap();"correction completed".into()
     }else{json!({"verdict":"pass","summary":"independent review completed","write_paths":[]}).to_string()};
     atomic(&tid_path,&json!({"task_id":tid,"exit_code":0,"summary":summary,"web_model":"mock"})).unwrap();
     items.push(BatchCheckpointItem{id:t["id"].as_str().unwrap().into(),index:idx,task_id:Some(tid),status:"completed".into(),send_phase:"sent".into(),exit_code:Some(0),report_path:Some(tid_path.to_string_lossy().into_owned()),..Default::default()});
    }
    rt.set_batch_checkpoint(&BatchCheckpoint{schema_version:BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:bid.into(),status:"completed".into(),workspace_root:Some(PathBuf::from(m["workspace_root"].as_str().unwrap())),revision:1,items,..Default::default()}).unwrap();Json(json!({"batch_id":bid}))
   }
  }));
  let server=tokio::spawn(async move{let _=axum::serve(listener,router).await;});
  let dry=e.correct(&id,"bad","repair validator",true,None,None,&[],false).unwrap();assert_eq!(dry["allowed"],true,"{dry}");
  let revised=dry["revision"].as_u64();let token=dry["batch_state_token"].as_str();e.correct(&id,"bad","repair validator",false,revised,token,&[],false).unwrap();
  let mut rx=e.change.subscribe();let until=tokio::time::Instant::now()+Duration::from_secs(25);
  loop{let j=e.read(&id).unwrap();if terminal(&j.status){assert_eq!(j.status,"completed","{}",j.error.unwrap_or_default());break;}assert!(tokio::time::timeout_at(until,rx.changed()).await.is_ok());}
  assert_eq!(fs::read_to_string(root.join("good.txt")).unwrap(),"original verified delivery");assert_eq!(fs::read_to_string(root.join("bad.txt")).unwrap(),"corrected delivery");
  let called=seen.lock().unwrap();assert!(!called.contains(&bid));assert_eq!(called.iter().filter(|x|x.contains("-correction1")).count(),1);assert!(called.iter().any(|x|x.contains("-v0")));
  shutdown.cancel();server.abort();
 }
 #[tokio::test]
 async fn native_campaign_advances_multiple_rounds_without_host_polling(){
  let temp=tempfile::tempdir().unwrap();let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let port=listener.local_addr().unwrap().port();
  let manager=manager(temp.path(),port);let shutdown=CancellationToken::new();let e=JobEngine::new(manager,port,shutdown.clone()).unwrap();
  let rt=e.runtime.clone();
  let router=Router::new().route("/local/batches:submit",post(|State(rt):State<Arc<RuntimeState>>,Json(req):Json<Value>|async move{
   let m=&req["manifest"];let bid=m["batch_id"].as_str().unwrap();
   if bid.ends_with("c0-w0"){assert_eq!(m["tasks"].as_array().unwrap().len(),8);assert_eq!(m["max_parallel"],4);assert_eq!(m["stop_on_error"],false);
    for t in m["tasks"].as_array().unwrap(){let prompt=t["prompt"].as_str().unwrap();assert!(prompt.contains("OWN THIS COMPLETE DELIVERABLE"));assert!(prompt.contains("same objective analysis standard"));}
   }
   let mut items=vec![];
   for (idx,t) in m["tasks"].as_array().unwrap().iter().enumerate(){
    let task_id=format!("task_{}_{}",bid,idx);
    let summary=if bid.contains("-plan"){
     let round0=bid.contains("c0-plan");let tasks:Vec<_>=(0..if round0{8}else{1}).map(|n|json!({"id":format!("whole{n}"),"prompt":format!("complete analysis of independent unit {n}"),"read_paths":[],"write_paths":[],"depends_on":[],"acceptance_note":"complete independently checked analysis"})).collect();
     json!({"summary":if round0{"first complete-unit queue"}else{"second queue"},"shared_requirements":"same objective analysis standard","campaign_complete":!round0,"continuation":if round0{"one more complete unit"}else{""},"tasks":tasks}).to_string()
    }else if bid.contains("-v")||bid.contains("-final"){json!({"verdict":"pass","summary":"independent review completed","write_paths":[]}).to_string()}
    else{"analysis complete".into()};
    let path=rt.reports().join(format!("{}.json",task_id));atomic(&path,&json!({"task_id":task_id,"exit_code":0,"summary":summary,"web_model":"mock"})).unwrap();
    items.push(BatchCheckpointItem{id:t["id"].as_str().unwrap().into(),index:idx,task_id:Some(task_id),status:"completed".into(),send_phase:"sent".into(),exit_code:Some(0),report_path:Some(path.to_string_lossy().into_owned()),..Default::default()});
   }
   let cp=BatchCheckpoint{schema_version:BATCH_CHECKPOINT_SCHEMA_VERSION,batch_id:bid.into(),status:"completed".into(),workspace_root:Some(PathBuf::from(m["workspace_root"].as_str().unwrap())),revision:1,items,..Default::default()};
   rt.set_batch_checkpoint(&cp).unwrap();Json(json!({"batch_id":bid}))
  })).with_state(rt);
  let server=tokio::spawn(async move{let _=axum::serve(listener,router).await;});
  let s=e.submit(args("campaign")).unwrap();let id=s["job_id"].as_str().unwrap().to_owned();
  let mut rx=e.change.subscribe();let until=tokio::time::Instant::now()+Duration::from_secs(15);
  loop{let j=e.read(&id).unwrap();if terminal(&j.status){assert_eq!(j.status,"completed","{}",j.error.unwrap_or_default());assert_eq!(j.round_history.len(),2);assert!(j.stages.contains_key("c0-plan"));assert!(j.stages.contains_key("c1-final"));assert_eq!(j.dispatch_policy,1);assert!(j.stages.contains_key("c0-w0"));assert!(!j.stages.contains_key("c0-w1"));assert_eq!(j.stages["c0-w0"].reports.len(),8);break;}assert!(tokio::time::timeout_at(until,rx.changed()).await.is_ok());}
  shutdown.cancel();server.abort();
 }
}
