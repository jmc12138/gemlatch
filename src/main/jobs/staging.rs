#![doc = " Per-wave Git snapshots independent of the user's repository and working tree."]
#![doc = " Only explicitly declared inputs are cloned; only verified exact output files are published."]
use super::model::{self, Artifact, Res, Task};
use gemlatch::runtime_state::BatchCheckpointItem;
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap,BTreeSet}, fs, io::{Read,Write}, path::{Path,PathBuf}, process::{Command,Stdio}};
use tempfile::NamedTempFile;

#[derive(Debug,Clone,Serialize,Deserialize)] pub(super) struct Snapshot{
    pub path:PathBuf, pub base:String,
    pub before:BTreeMap<String,Option<String>>,
}
#[derive(Debug,Clone,Serialize,Deserialize)] pub(super) struct Delivery{
    pub path:String,pub source:PathBuf,pub prior:Option<String>,pub sha256:String,pub bytes:u64,
}
fn git_cmd(root:&Path)->Command{
    let mut c=gemlatch::process::background_git();c.arg("-C").arg(gemlatch::sandbox::strip_verbatim_prefix(root))
        .env("GIT_CONFIG_NOSYSTEM","1")
        .env("GIT_CONFIG_GLOBAL",if cfg!(windows){"NUL"}else{"/dev/null"})
        .env("GIT_TERMINAL_PROMPT","0")
        .env_remove("GIT_DIR").env_remove("GIT_WORK_TREE").env_remove("GIT_INDEX_FILE")
        .arg("-c").arg("core.autocrlf=false")
        .arg("-c").arg("core.quotepath=false");
    c
}
fn git(root:&Path,args:&[&str])->Res<Vec<u8>>{
    let out=git_cmd(root).args(args).output().map_err(|e|format!("git start: {e}"))?;
    if !out.status.success(){return Err(format!("git {} failed: {}",args.first().unwrap_or(&""),String::from_utf8_lossy(&out.stderr).chars().take(500).collect::<String>()));}
    Ok(out.stdout)
}
fn text(root:&Path,args:&[&str])->Res<String>{String::from_utf8(git(root,args)?).map(|v|v.trim().to_owned()).map_err(|e|e.to_string())}
fn protected_tree_component(name:&str)->bool{
    let lower=name.to_ascii_lowercase();
    matches!(lower.as_str(),".git"|".mcp-trash"|".runtime"|".ssh"|".aws"|".cache"|".venv"|"node_modules"|"target"|"__pycache__"|"secret.key"|"lead.key"|"allowlist.toml"|"current-mcp-url.txt"|"current-lead-mcp-url.txt")||gemlatch::sandbox::is_sensitive_filename(Path::new(name))
}
fn validate_protected_scope(relative:&str)->Res<()>{
    let rel=model::rel(relative)?;
    if rel.components().any(|c|protected_tree_component(&c.as_os_str().to_string_lossy())){return Err("explicit protected staging scope refused".into());}
    Ok(())
}
fn expand_input_tree(root:&Path,relative:&str,out:&mut BTreeSet<String>)->Res<()>{
    validate_protected_scope(relative)?;
    let path=model::target(root,relative)?;
    let meta=fs::symlink_metadata(&path).map_err(|_|format!("declared input missing: {relative}"))?;
    if meta.file_type().is_symlink(){return Err("input tree symlink refused".into());}
    if meta.is_file(){out.insert(relative.to_owned());if out.len()>4096{return Err("declared input tree exceeds 4096 files; preserve the complete task but narrow its read scope".into());}return Ok(());}
    if !meta.is_dir(){return Err(format!("snapshot input is not a regular file or directory: {relative}"));}
    let mut entries:Vec<_>=fs::read_dir(&path).map_err(|e|e.to_string())?.collect::<Result<_,_>>().map_err(|e|e.to_string())?;
    entries.sort_by_key(|e|e.file_name());
    for e in entries{
        let name=e.file_name().into_string().map_err(|_|"input tree contains non-UTF8 filename")?;
        if protected_tree_component(&name){continue;}
        let child=format!("{relative}/{name}");
        expand_input_tree(root,&child,out)?;
    }
    Ok(())
}
pub(super) fn snapshot(root:&Path,stage:&Path,tasks:&[Task])->Res<Snapshot>{
    for path in tasks.iter().flat_map(|t|t.read_paths.iter().chain(t.write_paths.iter())){validate_protected_scope(path)?;}
    if stage.exists(){return Err("staging directory already exists without a confirmed snapshot; preserve it for recovery".into());}
    if !stage.starts_with(root){return Err("stage outside authorized root".into());}
    let mut parent=stage.parent().ok_or("invalid stage directory")?.to_owned();
    while !parent.exists(){parent=parent.parent().ok_or("invalid stage ancestor")?.to_owned();}
    if !fs::canonicalize(&parent).map_err(|e|e.to_string())?.starts_with(root){return Err("stage ancestor escapes root".into());}
    fs::create_dir_all(stage).map_err(|e|e.to_string())?;
    let stage=fs::canonicalize(stage).map_err(|e|e.to_string())?;
    let writes:BTreeSet<String>=tasks.iter().flat_map(|t|t.write_paths.iter().cloned()).collect();
    let mut reads=BTreeSet::new();for path in tasks.iter().flat_map(|t|t.read_paths.iter()){expand_input_tree(root,path,&mut reads)?;}
    let files:BTreeSet<String>=writes.union(&reads).cloned().collect();
    let mut before=BTreeMap::new();let mut total=0u64;let mut copied=vec![];
    for path in files{
        let from=model::target(root,&path)?;
        let to=model::target(&stage,&path)?;
        if from.exists(){
            if !from.is_file(){return Err(format!("snapshot input not a regular file: {path}"));}
            let meta=fs::metadata(&from).map_err(|e|e.to_string())?;
            total=total.checked_add(meta.len()).ok_or("snapshot size overflow")?;
            if meta.len()>model::MAX_FILE_BYTES||total>2*1024*1024*1024 {return Err("wave snapshot exceeds bounded storage budget".into());}
            let hash=model::hash_file(&from)?;
            fs::create_dir_all(to.parent().ok_or("missing parent")?).map_err(|e|e.to_string())?;
            fs::copy(&from,&to).map_err(|e|e.to_string())?;
            if model::hash_file(&to)?!=hash||model::hash_file(&from)?!=hash{return Err(format!("input changed during snapshot: {path}"));}
            if writes.contains(&path){before.insert(path.clone(),Some(hash));}
            copied.push(path);
        }else if reads.contains(&path){return Err(format!("declared input missing: {path}"));}
        else{before.insert(path,None);}
    }
    git(&stage,&["init","-q"])?;
    let hook=stage.join(".git").join("empty-hooks");fs::create_dir_all(&hook).map_err(|e|e.to_string())?;
    let hook=gemlatch::sandbox::strip_verbatim_prefix(hook);
    git(&stage,&["config","core.hooksPath",hook.to_str().ok_or("non UTF8 stage")?])?;
    git(&stage,&["config","user.name","GemLatch Managed Stage"])?;
    git(&stage,&["config","user.email","gemlatch-stage@local.invalid"])?;
    fs::write(stage.join(".git/info/exclude"),b".mcp-trash/\n.runtime/\n").map_err(|e|e.to_string())?;
    fs::write(stage.join(".git/info/attributes"),b"*.pdf binary\n*.PDF binary\n*.png binary\n*.jpg binary\n*.jpeg binary\n*.webp binary\n*.zip binary\n").map_err(|e|e.to_string())?;
    for chunk in copied.chunks(64){
        let mut args=Vec::with_capacity(chunk.len()+3);
        args.extend(["add","-f","--"]);
        args.extend(chunk.iter().map(String::as_str));
        git(&stage,&args)?;
    }
    git(&stage,&["commit","-q","--allow-empty","-m","Managed Lead wave snapshot"])?;
    let base=text(&stage,&["rev-parse","HEAD"])?;
    Ok(Snapshot{path:stage,base,before})
}
fn safe_files(bytes:Vec<u8>)->Res<BTreeSet<String>>{
    let s=String::from_utf8(bytes).map_err(|e|e.to_string())?;
    let mut out=BTreeSet::new();for f in s.split('\0').filter(|x|!x.is_empty()){
        model::rel(f)?;out.insert(f.to_owned());
    }Ok(out)
}
fn blob(root:&Path,sha:&str,path:&str,dest:&Path)->Res<()>{
    let spec=format!("{sha}:{path}");
    let mode=text(root,&["ls-tree",sha,"--",path])?;
    if !(mode.starts_with("100644 blob ")||mode.starts_with("100755 blob ")){return Err(format!("delivery must be a regular blob: {path}"));}
    let count=text(root,&["cat-file","-s",&spec])?.parse::<u64>().map_err(|e|e.to_string())?;
    if count>model::MAX_FILE_BYTES{return Err("blob exceeds 512 MiB".into());}
    let mut child=git_cmd(root).args(["cat-file","blob",&spec]).stdout(Stdio::piped()).stderr(Stdio::null()).spawn().map_err(|e|e.to_string())?;
    let mut file=fs::File::create(dest).map_err(|e|e.to_string())?;
    let mut stdout=child.stdout.take().ok_or("missing git output")?.take(count+1);
    let n=std::io::copy(&mut stdout,&mut file).map_err(|e|e.to_string())?;
    if n!=count{let _=child.kill();let _=child.wait();return Err("git blob size mismatch".into());}
    if !child.wait().map_err(|e|e.to_string())?.success(){return Err("git blob retrieval failed".into());}
    file.sync_all().map_err(|e|e.to_string())
}
pub(super) fn collect(s:&Snapshot,tasks:&[Task],items:&[BatchCheckpointItem],isolated:bool)->Res<Vec<Delivery>>{
    let delivery_root=s.path.join(".git/managed-deliveries");fs::create_dir_all(&delivery_root).map_err(|e|e.to_string())?;
    let delivery_root=fs::canonicalize(delivery_root).map_err(|e|e.to_string())?;
    let mut deliveries=vec![];
    let all_allowed:BTreeSet<String>=tasks.iter().flat_map(|t|t.write_paths.iter().cloned()).collect();
    if !isolated{
        let mut changed=safe_files(git(&s.path,&["diff","--name-only","-z","HEAD"])?)?;
        changed.extend(safe_files(git(&s.path,&["ls-files","--others","--exclude-standard","-z"])?)?);
        if !changed.is_subset(&all_allowed){return Err(format!("out-of-scope files in stage: {:?}",changed.difference(&all_allowed).collect::<Vec<_>>()));}
    }
    for t in tasks{
        let item=items.iter().find(|x|x.id==t.id).ok_or("missing delivery item")?;
        let permitted:BTreeSet<String>=t.write_paths.iter().cloned().collect();
        let sha=if isolated{
            let sha=item.commit_sha.as_deref().ok_or("missing isolated delivery commit")?;
            if !sha.bytes().all(|x|x.is_ascii_hexdigit())||sha.len()!=40||item.base_head.as_deref()!=Some(&s.base)||item.artifact_status.as_deref()!=Some("verified")||text(&s.path,&["rev-parse",&format!("{sha}^")])?!=s.base{return Err("unverified delivery commit or ancestry".into());}
            let changed=safe_files(git(&s.path,&["diff","--name-only","-z",&s.base,sha])?)?;
            if !changed.is_subset(&permitted){return Err("worker changed paths outside its fence".into());}
            Some(sha)
        }else{None};
        for p in &t.write_paths{
            let dest=model::target(&delivery_root,p)?;
            fs::create_dir_all(dest.parent().ok_or("missing delivery parent")?).map_err(|e|e.to_string())?;
            if let Some(sha)=sha{blob(&s.path,sha,p,&dest)?;}else{
                let orig=model::target(&s.path,p)?;
                if !orig.is_file(){return Err(format!("missing stage output {p}"));}
                if fs::metadata(&orig).map_err(|e|e.to_string())?.len()>model::MAX_FILE_BYTES{return Err("output too large".into());}
                fs::copy(&orig,&dest).map_err(|e|e.to_string())?;
            }
            let verified=model::artifact(&delivery_root,p)?;
            deliveries.push(Delivery{path:p.clone(),source:dest,prior:s.before.get(p).ok_or("missing output precondition")?.clone(),sha256:verified.sha256,bytes:verified.bytes});
        }
    }
    Ok(deliveries)
}

pub(super) fn verify_recovered_commit(s:&Snapshot,t:&Task,tid:&str,sha:&str,tree:&str,source:&Path)->Res<BTreeMap<String,String>>{
    use sha2::{Digest,Sha256};
    let hash_id=|v:&str|v.len()==40&&v.bytes().all(|b|b.is_ascii_hexdigit());
    gemlatch::runtime_state::validate_task_id(tid).map_err(|e|e.to_string())?;
    if !hash_id(sha)||!hash_id(tree)||t.write_paths.is_empty()||
       text(&s.path,&["rev-parse",&format!("refs/gemlatch/deliveries/{tid}")])?!=sha||
       text(&s.path,&["rev-parse",&format!("{sha}^")])?!=s.base||
       text(&s.path,&["rev-parse",&format!("{sha}^{{tree}}")])?!=tree{
        return Err("recovered delivery commit, tree or ancestry mismatch".into());
    }
    let changed=safe_files(git(&s.path,&["diff","--name-only","-z",&s.base,sha])?)?;
    let permitted: BTreeSet<_>=t.write_paths.iter().cloned().collect();
    if !changed.is_subset(&permitted){return Err("recovered worker changed paths outside its fence".into());}
    let mut out=BTreeMap::new();
    for p in &t.write_paths{
        model::rel(p)?;
        let spec=format!("{sha}:{p}");
        let mode=text(&s.path,&["ls-tree",sha,"--",p])?;
        if !(mode.starts_with("100644 blob ")||mode.starts_with("100755 blob ")){return Err("recovered delivery is not a regular blob".into());}
        let count=text(&s.path,&["cat-file","-s",&spec])?.parse::<u64>().map_err(|e|e.to_string())?;
        if count>model::MAX_FILE_BYTES{return Err("recovered blob exceeds 512 MiB".into());}
        let mut child=git_cmd(&s.path).args(["cat-file","blob",&spec]).stdout(Stdio::piped()).stderr(Stdio::null()).spawn().map_err(|e|e.to_string())?;
        let mut stdout=child.stdout.take().ok_or("missing git output")?.take(count+1);
        let mut h=Sha256::new();let mut n=0u64;let mut buf=[0u8;128*1024];
        let read=(||->std::io::Result<()>{loop{let k=stdout.read(&mut buf)?;if k==0{break;}n+=k as u64;h.update(&buf[..k]);}Ok(())})();
        if read.is_err()||n!=count{let _=child.kill();let _=child.wait();return Err("recovered blob size/read mismatch".into());}
        if !child.wait().map_err(|e|e.to_string())?.success(){return Err("recovered blob retrieval failed".into());}
        let hash=h.finalize().iter().map(|b|format!("{b:02x}")).collect::<String>();
        let dest=model::target(source,p)?;
        let prior=s.before.get(p).ok_or("missing original output precondition")?;
        let actual=existing(&dest)?;
        if &actual!=prior&&actual.as_deref()!=Some(hash.as_str()){return Err(format!("concurrent user edit preserved: {p}"));}
        if out.insert(p.clone(),hash).is_some(){return Err("duplicate recovered output path".into());}
    }
    Ok(out)
}

fn existing(path:&Path)->Res<Option<String>>{
    if path.exists(){if !path.is_file(){return Err("output conflicts with non-file".into());}Ok(Some(model::hash_file(path)?))}else{Ok(None)}
}
#[doc = " Replay-safe: a crash halfway through a publication can be resumed only if each"]
#[doc = " destination is exactly its preimage or exactly the verified delivery bytes."]
pub(super) fn publish(root:&Path,files:&[Delivery])->Res<Vec<Artifact>>{
    let mut names=BTreeSet::new();
    for d in files{
        if !names.insert(d.path.to_lowercase()){return Err("duplicate delivery path".into());}
        let dest=model::target(root,&d.path)?;
        let actual=existing(&dest)?;
        if actual!=d.prior&&actual.as_deref()!=Some(d.sha256.as_str()){return Err(format!("concurrent user edit preserved: {}",d.path));}
        if model::hash_file(&d.source)?!=d.sha256{return Err("delivery blob changed after verification".into());}
    }
    for d in files{
        let dest=model::target(root,&d.path)?;
        if existing(&dest)?.as_deref()==Some(d.sha256.as_str()){continue;}
        if existing(&dest)?!=d.prior{return Err(format!("concurrent user edit preserved: {}",d.path));}
        let parent=dest.parent().ok_or("missing output parent")?;
        fs::create_dir_all(parent).map_err(|e|e.to_string())?;
        let mut temp=NamedTempFile::new_in(parent).map_err(|e|e.to_string())?;
        let mut src=fs::File::open(&d.source).map_err(|e|e.to_string())?;
        std::io::copy(&mut src,&mut temp).map_err(|e|e.to_string())?;
        temp.flush().map_err(|e|e.to_string())?;temp.as_file().sync_all().map_err(|e|e.to_string())?;
        if model::hash_file(temp.path())?!=d.sha256{return Err("file copy checksum mismatch".into());}
        if existing(&dest)?!=d.prior{return Err(format!("concurrent user edit preserved: {}",d.path));}
        temp.persist(&dest).map_err(|e|e.error.to_string())?;
    }
    files.iter().map(|d|model::artifact(root,&d.path)).collect()
}
#[cfg(test)]
mod tests{
 use super::*;
 #[test]fn staging_uses_shared_sensitive_filename_policy(){
    let d=tempfile::tempdir().unwrap();let root=fs::canonicalize(d.path()).unwrap();fs::create_dir(root.join("docs")).unwrap();
    for name in ["id_rsa","identity.pem","private.key",".netrc",".git-credentials",".environment","id_ed25519.pub","bundle.p12"]{
        fs::write(root.join("docs").join(name),b"synthetic").unwrap();
        let p=format!("docs/{name}");let mut out=BTreeSet::new();assert!(expand_input_tree(&root,&p,&mut out).is_err(),"{p}");
        let mut t=task();t.read_paths.clear();t.write_paths=vec![p];assert!(snapshot(&root,&root.join("rejected"),&[t]).is_err());assert!(!root.join("rejected").exists());
    }
    fs::write(root.join("docs/thesis.pdf"),b"ordinary synthetic file").unwrap();
    let mut out=BTreeSet::new();expand_input_tree(&root,"docs",&mut out).unwrap();assert_eq!(out,BTreeSet::from(["docs/thesis.pdf".to_owned()]));
 }
 #[test]fn explicitly_rooted_protected_inputs_rejected(){let dir=tempfile::tempdir().unwrap();let canonical=fs::canonicalize(dir.path()).unwrap();let root=canonical.as_path();fs::create_dir_all(root.join("project/.aws")).unwrap();fs::write(root.join("project/.aws/ordinary"),"synthetic").unwrap();fs::write(root.join("project/.env"),"synthetic").unwrap();let mut out=BTreeSet::new();assert!(expand_input_tree(root,"project/.aws",&mut out).is_err());assert!(expand_input_tree(root,"project/.aws/ordinary",&mut out).is_err());assert!(expand_input_tree(root,"project/.env",&mut out).is_err());assert!(expand_input_tree(root,"project",&mut out).is_ok());assert!(out.is_empty());}
 #[test]fn existing_protected_output_cannot_enter_snapshot(){
    let d=tempfile::tempdir().unwrap();let root=fs::canonicalize(d.path()).unwrap();
    let protected=root.join("project/.aws/ordinary");fs::create_dir_all(protected.parent().unwrap()).unwrap();fs::write(&protected,"synthetic protected data").unwrap();
    let mut t=task();t.read_paths.clear();t.write_paths=vec!["project/.aws/ordinary".into()];
    let stage=root.join("candidate");assert!(snapshot(&root,&stage,&[t]).is_err());assert!(!stage.exists());
    assert_eq!(fs::read_to_string(protected).unwrap(),"synthetic protected data");
 }
 fn task()->Task{Task{id:"x".into(),prompt:"write".into(),read_paths:vec!["input.txt".into()],write_paths:vec!["out.txt".into()],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None}}
 #[cfg(windows)]
 #[tokio::test]
 async fn snapshot_and_managed_worktree_preserve_long_nested_input() {
    use gemlatch::delegate::worktree;
    use gemlatch::runtime_state::{Isolation, ManagedTaskRequest, RuntimeState};
    use gemlatch::sandbox::strip_verbatim_prefix;
    use std::os::windows::ffi::OsStrExt;

    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let relative = format!("source/{}input.txt", "nested-directory/".repeat(16));
    let input = root.join(&relative);
    fs::create_dir_all(input.parent().unwrap()).unwrap();
    fs::write(&input, b"synthetic").unwrap();
    let mut t = task();
    t.read_paths = vec!["source".into()];
    let snap = snapshot(&root, &root.join(".mcp-trash/wave"), &[t]).unwrap();
    let checkout = root.join("checkout");
    for base in [&snap.path, &checkout] {
        assert!(strip_verbatim_prefix(base.join(&relative)).as_os_str().encode_wide().count() > 260);
    }
    assert_eq!(git(&snap.path, &["show", &format!("HEAD:{relative}")]).unwrap(), b"synthetic");

    let runtime = RuntimeState::open(&root, 0).unwrap();
    let mut lease = worktree::prepare(&snap.path, "t_abc", &ManagedTaskRequest::default()).await.unwrap();
    lease.active_root = checkout.clone();
    lease.isolation = Some(Isolation {
        repo_root: snap.path,
        worktree_path: checkout.clone(),
        branch: "gemlatch/t_abc".into(),
        base: snap.base,
        export_patch_only: false,
        cargo_target_dir: None,
        private_cargo_target: false,
        pooled_cargo_target: false,
        cargo_target_lock: None,
        worktree_prepare_ms: 0,
    });
    worktree::create(&lease, &runtime).await.unwrap();
    worktree::validate_checkout(&lease).unwrap();
    assert_eq!(fs::read(checkout.join(relative)).unwrap(), b"synthetic");
    worktree::remove(&lease, &runtime).await.unwrap();
    assert!(!checkout.exists());
 }
 #[test]
 fn snapshot_declared_tree_context_without_credentials_or_build_cache(){
  let d=tempfile::tempdir().unwrap();let r=fs::canonicalize(d.path()).unwrap();
  fs::create_dir_all(r.join("source/sub")).unwrap();fs::create_dir_all(r.join("source/.git")).unwrap();fs::create_dir_all(r.join("source/target")).unwrap();
  fs::write(r.join("source/sub/input.txt"),"context").unwrap();fs::write(r.join("source/.git/config"),"secret").unwrap();fs::write(r.join("source/.env"),"secret").unwrap();fs::write(r.join("source/target/cache"),"generated").unwrap();
  let mut t=task();t.read_paths=vec!["source".into()];let snap=snapshot(&r,&r.join(".mcp-trash/tree"),&[t]).unwrap();
  assert!(snap.path.join("source/sub/input.txt").exists());assert!(!snap.path.join("source/.env").exists());assert!(!snap.path.join("source/.git").exists());assert!(!snap.path.join("source/target").exists());
  let attrs=fs::read_to_string(snap.path.join(".git/info/attributes")).unwrap();
  assert!(attrs.contains("*.pdf binary"));
 }
 #[test]
 fn snapshot_non_git_and_dirty_workspace_independent(){let d=tempfile::tempdir().unwrap();let r=fs::canonicalize(d.path()).unwrap();fs::write(r.join("input.txt"),"one").unwrap();fs::write(r.join("unrelated.txt"),"leave me").unwrap();let s=snapshot(&r,&r.join(".mcp-trash/w1"),&[task()]).unwrap();assert!(s.path.join(".git").exists());assert!(!s.path.join("unrelated.txt").exists());assert!(!r.join(".git").exists());fs::write(s.path.join("out.txt"),"done").unwrap();let i=BatchCheckpointItem{id:"x".into(),..Default::default()};let ds=collect(&s,&[task()],&[i],false).unwrap();assert_eq!(publish(&r,&ds).unwrap().len(),1);assert_eq!(fs::read_to_string(r.join("out.txt")).unwrap(),"done");assert!(snapshot(&r,&r.join(".mcp-trash/w2"),&[task()]).is_ok());assert_eq!(fs::read_to_string(r.join("unrelated.txt")).unwrap(),"leave me");}
 #[test]
 fn two_parallel_commits_publish_without_changing_dirty_user_head(){
  let d=tempfile::tempdir().unwrap();let r=d.path().join("project");fs::create_dir(&r).unwrap();let r=fs::canonicalize(r).unwrap();
  git(&r,&["init","-q"]).unwrap();git(&r,&["config","user.name","fixture"]).unwrap();git(&r,&["config","user.email","fixture@invalid"]).unwrap();fs::write(r.join("input.txt"),"original").unwrap();git(&r,&["add","input.txt"]).unwrap();git(&r,&["commit","-qm","base"]).unwrap();let before=text(&r,&["rev-parse","HEAD"]).unwrap();fs::write(r.join("input.txt"),"dirty change").unwrap();
  let mut a=task();a.id="one".into();a.write_paths=vec!["one.txt".into()];let mut b=task();b.id="two".into();b.write_paths=vec!["two.txt".into()];let tasks=vec![a,b];
  let snap=snapshot(&r,&r.join(".mcp-trash/parallel"),&tasks).unwrap();let mut items=vec![];
  for t in &tasks{
   let wd=d.path().join(&t.id);let wds=wd.to_str().unwrap();
   git(&snap.path,&["worktree","add","--detach",wds,&snap.base]).unwrap();
   fs::write(wd.join(&t.write_paths[0]),format!("{} output",t.id)).unwrap();git(&wd,&["add","--",&t.write_paths[0]]).unwrap();git(&wd,&["commit","-qm","delivery"]).unwrap();
   let sha=text(&wd,&["rev-parse","HEAD"]).unwrap();
   items.push(BatchCheckpointItem{id:t.id.clone(),commit_sha:Some(sha),base_head:Some(snap.base.clone()),artifact_status:Some("verified".into()),..Default::default()});
  }
  let ds=collect(&snap,&tasks,&items,true).unwrap();assert_eq!(publish(&r,&ds).unwrap().len(),2);
  assert_eq!(text(&r,&["rev-parse","HEAD"]).unwrap(),before);assert_eq!(fs::read_to_string(r.join("input.txt")).unwrap(),"dirty change");
  assert!(snapshot(&r,&r.join(".mcp-trash/next-wave"),&tasks).is_ok());
 }

 #[test]
 fn recovered_commit_hashes_exact_fence_and_preimage(){
  let d=tempfile::tempdir().unwrap();let r=fs::canonicalize(d.path()).unwrap();fs::write(r.join("input.txt"),"input").unwrap();
  let t=task();let s=snapshot(&r,&r.join(".mcp-trash/recovery-test"),std::slice::from_ref(&t)).unwrap();
  fs::write(s.path.join("out.txt"),"recovered bytes").unwrap();git(&s.path,&["add","--","out.txt"]).unwrap();git(&s.path,&["commit","-qm","delivery"]).unwrap();
  let sha=text(&s.path,&["rev-parse","HEAD"]).unwrap();let tree=text(&s.path,&["rev-parse","HEAD^{tree}"]).unwrap();
  git(&s.path,&["update-ref","refs/gemlatch/deliveries/t_abc123",&sha]).unwrap();
  let h=verify_recovered_commit(&s,&t,"t_abc123",&sha,&tree,&r).unwrap();
  assert_eq!(h.get("out.txt"),Some(&model::hash(b"recovered bytes")));assert!(!r.join("out.txt").exists());
  assert!(verify_recovered_commit(&s,&t,"t_def456",&sha,&tree,&r).is_err());
  assert!(verify_recovered_commit(&s,&t,"t_abc123",&sha,&"0".repeat(40),&r).is_err());
  let mut wrong=t.clone();wrong.write_paths=vec!["input.txt".into()];assert!(verify_recovered_commit(&s,&wrong,"t_abc123",&sha,&tree,&r).is_err());
  fs::write(r.join("out.txt"),"user edit").unwrap();assert!(verify_recovered_commit(&s,&t,"t_abc123",&sha,&tree,&r).is_err());
  assert_eq!(fs::read_to_string(r.join("out.txt")).unwrap(),"user edit");
 }

 #[test]
 fn publish_conflict_and_replay(){let d=tempfile::tempdir().unwrap();let r=fs::canonicalize(d.path()).unwrap();let src=r.join("deliver");fs::write(&src,"new").unwrap();let ds=[Delivery{path:"out.txt".into(),source:src,prior:None,sha256:model::hash(b"new"),bytes:3}];assert!(publish(&r,&ds).is_ok());assert!(publish(&r,&ds).is_ok());fs::write(r.join("out.txt"),"user edit").unwrap();assert!(publish(&r,&ds).is_err());}
}
