#![doc = " Validated Managed Lead plans and immutable output metadata."]
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::{Path, PathBuf}, fs, io::{Read, Seek, SeekFrom}};
use sha2::{Digest, Sha256};

pub(super) type Res<T> = Result<T, String>;
pub(super) const MAX_ROUNDS: u32 = 128;
pub(super) const MAX_TASK_TIMEOUT_SEC:u64=43_200;
pub(super) const WHOLE_QUEUE_LIMIT:usize=12;
pub(super) const MAX_FILE_BYTES: u64 = 512 * 1024 * 1024;
pub(super) const MAX_PLAN_BYTES: usize = 256 * 1024;
pub(super) const MAX_PROMPT_BYTES: usize = 24 * 1024;

pub(super) fn hash(bytes: &[u8]) -> String { Sha256::digest(bytes).iter().map(|b|format!("{b:02x}")).collect() }
pub(super) fn hash_file(path: &Path) -> Res<String> {
    let mut file = fs::File::open(path).map_err(|e| e.to_string())?;
    if file.metadata().map_err(|e|e.to_string())?.len() > MAX_FILE_BYTES { return Err("artifact exceeds 512 MiB".into()); }
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 128 * 1024]; let mut bytes = 0u64;
    loop {
        let n = file.read(&mut buf).map_err(|e|e.to_string())?;
        if n == 0 { break; }
        bytes += n as u64;
        if bytes > MAX_FILE_BYTES { return Err("artifact exceeds 512 MiB".into()); }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize().iter().map(|b|format!("{b:02x}")).collect())
}
pub(super) fn valid_id(s:&str)->bool { !s.is_empty() && s.len()<=64 && s.bytes().all(|c| c.is_ascii_alphanumeric()||c==b'_'||c==b'-') }
pub(super) fn rel(path:&str)->Res<PathBuf>{
    if path.is_empty()||path.len()>512||path.starts_with('/')||path.contains('\\')||path.contains(':')||
        path.chars().any(|c|c.is_control()||"*?[]{}<>|\"".contains(c)) { return Err(format!("invalid exact relative file path: {path}")); }
    for piece in path.split('/') {
        let lower=piece.to_ascii_lowercase();
        let base=lower.split('.').next().unwrap_or("");
        if piece.is_empty()||piece=="."||piece==".."||piece.ends_with(['.',' '])||
          matches!(lower.as_str(),".git"|".mcp-trash"|".runtime"|"secret.key"|"lead.key"|"allowlist.toml"|"current-mcp-url.txt"|"current-lead-mcp-url.txt")||
          matches!(base,"con"|"prn"|"aux"|"nul"|"com1"|"com2"|"com3"|"com4"|"com5"|"com6"|"com7"|"com8"|"com9"|"lpt1"|"lpt2"|"lpt3"|"lpt4"|"lpt5"|"lpt6"|"lpt7"|"lpt8"|"lpt9") {return Err(format!("protected or invalid component in {path}"));}
    }
    Ok(PathBuf::from(path))
}
pub(super) fn target(root:&Path, path:&str)->Res<PathBuf>{
    let relative=rel(path)?;
    let mut cur=root.to_owned();
    for part in relative.components(){
        cur.push(part);
        match fs::symlink_metadata(&cur){
            Ok(m)=>{
                if m.file_type().is_symlink(){return Err("symlink path refused".into());}
                let c=fs::canonicalize(&cur).map_err(|e|e.to_string())?;
                if !c.starts_with(root){return Err("path escapes workspace".into());}
            },
            Err(e) if e.kind()==std::io::ErrorKind::NotFound=>{},
            Err(e)=>return Err(e.to_string())
        }
    }
    Ok(cur)
}
pub(super) fn parse_json<T:serde::de::DeserializeOwned>(text:&str)->Res<T>{
    let trimmed=text.trim();
    let inner=if let Some(s)=trimmed.strip_prefix("\x60\x60\x60json").or_else(||trimmed.strip_prefix("\x60\x60\x60")){
        s.strip_suffix("\x60\x60\x60").ok_or("unterminated JSON fence")?.trim()
    }else{trimmed};
    match serde_json::from_str(inner) {
        Ok(v) => Ok(v),
        Err(original) => {
            let (normalized, changed) = normalize_literal_json_string_escapes(inner);
            if changed {
                if let Ok(v) = serde_json::from_str(&normalized) { return Ok(v); }
            }
            Err(format!("invalid structured Gemini response: {original}"))
        }
    }
}

fn normalize_literal_json_string_escapes(input: &str) -> (String, bool) {
    let mut out = String::with_capacity(input.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut changed = false;
    for ch in input.chars() {
        if !in_string {
            if ch == '"' { in_string = true; }
            out.push(ch);
            continue;
        }
        if escaped {
            escaped = false;
            if !matches!(ch, '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' | 'u') {
                out.push('\\');
                changed = true;
            }
            out.push(ch);
            continue;
        }
        match ch {
            '\\' => { escaped = true; out.push(ch); }
            '"' => { in_string = false; out.push(ch); }
            '\n' => { out.push_str("\\n"); changed = true; }
            '\r' => { out.push_str("\\r"); changed = true; }
            '\t' => { out.push_str("\\t"); changed = true; }
            _ => out.push(ch),
        }
    }
    (out, changed)
}

#[cfg(test)]
mod literal_json_whitespace_tests {
    use super::*;
    #[test]
    fn preserves_literal_windows_paths_and_rejects_malformed_structure() {
        let raw = r#"{"verdict":"pass","summary":"canonical PDF D:\jmc\大论文\05_参考文献原文库\PhD2005_谢文川_zh.pdf; valid \n and \\ and \u4e2d","write_paths":[]}"#;
        let r = parse_json::<Review>(raw).unwrap();
        assert_eq!(r.verdict, "pass");
        assert_eq!(r.summary, "canonical PDF D:\\jmc\\大论文\\05_参考文献原文库\\PhD2005_谢文川_zh.pdf; valid \n and \\ and 中");
        assert!(validate_review(r, &[]).is_ok());
        let bad = r#"{"verdict":"pass","summary":"D:\jmc\file.pdf""#;
        assert!(parse_json::<Review>(bad).is_err());
        let bad_unicode = r#"{"verdict":"pass","summary":"D:\jmc \uZZZZ"}"#;
        assert!(parse_json::<Review>(bad_unicode).is_err());
        let wrong = r#"{"verdict":"revise","summary":"observed D:\jmc","repair_prompt":"fix","write_paths":["D:\jmc\file.pdf"]}"#;
        assert!(validate_review(parse_json::<Review>(wrong).unwrap(), &["allowed.pdf".into()]).is_err());
        let correct = r#"{"verdict":"pass","summary":"D:\\jmc\\file.pdf","write_paths":[]}"#;
        assert_eq!(parse_json::<Review>(correct).unwrap().summary, r"D:\jmc\file.pdf");
    }
    #[test]
    fn preserves_review_text_and_verdict_without_repairing_structure() {
        let raw = "{\"verdict\":\"pass\",\"summary\":\"line1\nline2\tcell\",\"write_paths\":[]}";
        let original = parse_json::<Review>(raw).unwrap();
        assert_eq!(original.verdict, "pass");
        assert_eq!(original.summary, "line1\nline2\tcell");
        assert!(validate_review(original, &[]).is_ok());
        let bad = "{\"verdict\":\"pass\",\"summary\":\"line1\nline2\"";
        assert!(parse_json::<Review>(bad).is_err());
        let nul = "{\"verdict\":\"pass\",\"summary\":\"x\u{0}y\"}";
        assert!(parse_json::<Review>(nul).is_err());
        let revise = "{\"verdict\":\"revise\",\"summary\":\"x\ny\",\"repair_prompt\":\"fix\",\"write_paths\":[\"bad\npath\"]}";
        let verdict = parse_json::<Review>(revise).unwrap();
        assert!(validate_review(verdict, &["allowed".into()]).is_err());
    }
}
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Task {
    pub id:String,
    pub prompt:String,
    #[serde(default)] pub read_paths:Vec<String>,
    #[serde(default)] pub write_paths:Vec<String>,
    #[serde(default)] pub depends_on:Vec<String>,
    #[serde(default)] pub acceptance_note:String,
    #[serde(default)] pub acceptance_presets:Vec<String>,
    #[serde(default)] pub timeout_sec:Option<u64>,
}
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    pub summary:String,
    #[serde(default,skip_serializing_if="String::is_empty")] pub shared_requirements:String,
    pub tasks:Vec<Task>,
    pub campaign_complete:bool,
    #[serde(default)] pub continuation:String,
}
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Review{
    pub verdict:String,
    pub summary:String,
    #[serde(default)] pub repair_prompt:String,
    #[serde(default)] pub write_paths:Vec<String>,
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
pub(super) struct Artifact { pub path:String, pub sha256:String, pub bytes:u64 }
pub(super) fn validate_plan(p:Plan,root:&Path)->Res<Plan>{
    if serde_json::to_vec(&p).map_err(|e|e.to_string())?.len()>MAX_PLAN_BYTES{return Err("plan exceeds 256 KiB; reduce the next planning round".into());}
    if p.tasks.len()>12 || (p.tasks.is_empty()&&!p.campaign_complete) {return Err("a planning wave must have 1..12 tasks, or explicitly finish the campaign".into());}
    if !p.campaign_complete&&p.continuation.trim().is_empty(){return Err("unfinished campaign requires a continuation".into());}
    let mut ids=BTreeSet::new();
    for t in &p.tasks{
        if !valid_id(&t.id)||!ids.insert(t.id.clone())||t.prompt.trim().is_empty()||t.prompt.len()>12000||t.read_paths.len()>256||t.write_paths.len()>64{return Err("invalid task id, prompt, or file count".into());}
        if t.timeout_sec.is_some_and(|v|!(60..=MAX_TASK_TIMEOUT_SEC).contains(&v)){return Err("task timeout must be 60..43200 seconds".into());}
        for paths in [&t.read_paths,&t.write_paths]{
            let mut names=BTreeSet::new();
            for path in paths{
                target(root,path)?;
                if !names.insert(path.to_lowercase()){return Err("duplicate exact paths".into());}
            }
        }
        if t.acceptance_presets.len()>4||t.acceptance_presets.iter().any(|s|!s.strip_prefix("preset:").is_some_and(valid_id)) {return Err("only existing named operator presets are allowed".into());}
    }
    let mut done=BTreeSet::new();
    while done.len()<p.tasks.len(){
        let before=done.len();
        for t in &p.tasks {if t.depends_on.iter().all(|d|done.contains(d)){done.insert(t.id.clone());}}
        if done.len()==before{return Err("plan dependency cycle or missing dependency".into());}
    }
    Ok(p)
}
pub(super) fn wave(p:&Plan,done:&BTreeSet<String>,cap:usize)->Vec<Task>{
    let mut out:Vec<Task>=vec![];let mut used=BTreeSet::new();
    for t in &p.tasks{
        if done.contains(&t.id)||!t.depends_on.iter().all(|d|done.contains(d)){continue;}
        if let Some(first)=out.first(){if first.write_paths.is_empty()!=t.write_paths.is_empty(){continue;}}
        let paths:BTreeSet<String>=t.write_paths.iter().map(|p|p.to_lowercase()).collect();
        let reads:BTreeSet<String>=t.read_paths.iter().map(|p|p.to_lowercase()).collect();
        if !paths.is_disjoint(&used) || !reads.is_disjoint(&used) || out.iter().any(|a| a.read_paths.iter().any(|r|paths.contains(&r.to_lowercase()))) {continue;}
        used.extend(paths);out.push(t.clone());if out.len()==cap{break;}
    }
    out
}
#[doc = " Whole-task policy keeps a ready backlog, not batches of exactly four."]
 #[doc = " Parent/child path conflicts (including read-only directory contexts) are"]
 #[doc = " real dependencies; only independently publishable units share a queue."]
 fn overlaps(a:&str,b:&str)->bool{
    let a=a.to_lowercase();let b=b.to_lowercase();
    a==b||a.strip_prefix(&b).is_some_and(|s|s.starts_with('/'))||b.strip_prefix(&a).is_some_and(|s|s.starts_with('/'))
 }
 pub(super) fn whole_task_queue(p:&Plan,done:&BTreeSet<String>)->Vec<Task>{
    let mut out:Vec<Task>=vec![];
    for t in &p.tasks{
        if done.contains(&t.id)||!t.depends_on.iter().all(|d|done.contains(d)){continue;}
        if out.first().is_some_and(|a|a.write_paths.is_empty()!=t.write_paths.is_empty()){continue;}
        if out.iter().any(|a|a.write_paths.iter().any(|w|t.write_paths.iter().chain(t.read_paths.iter()).any(|x|overlaps(w,x)))
            ||t.write_paths.iter().any(|w|a.read_paths.iter().any(|x|overlaps(w,x)))){continue;}
        out.push(t.clone());if out.len()>=WHOLE_QUEUE_LIMIT{break;}
    }
    out
 }
 pub(super) fn validate_whole_plan(p:Plan,root:&Path)->Res<Plan>{
    let p=validate_plan(p,root)?;
    if !p.tasks.is_empty()&&(p.shared_requirements.trim().is_empty()||p.shared_requirements.len()>12_000){
        return Err("whole-task plan requires concise explicit shared quality and context requirements".into());
    }
    if p.tasks.iter().any(|t|t.acceptance_note.trim().is_empty()){
        return Err("each whole Task requires an end-to-end deliverable acceptance note".into());
    }
    Ok(p)
 }
 pub(super) fn is_input_scope(path:&str,scope:&str)->bool{
    let p=path.to_lowercase();let s=scope.to_lowercase();
    p==s||p.strip_prefix(&s).is_some_and(|tail|tail.starts_with('/'))
 }
 pub(super) fn validate_review(r:Review,allowed:&[String])->Res<Review>{
    if !matches!(r.verdict.as_str(),"pass"|"revise"|"blocked")||r.summary.trim().is_empty(){return Err("invalid independent review verdict".into());}
    if r.verdict=="revise"&&(r.repair_prompt.trim().is_empty()||r.write_paths.is_empty()||r.write_paths.iter().any(|p|!allowed.contains(p))){return Err("repair exceeds task's original file scope or lacks clear instruction".into());}
    Ok(r)
}
pub(super) fn artifact(root:&Path,path:&str)->Res<Artifact>{
    let f=target(root,path)?;
    let m=fs::metadata(&f).map_err(|e|e.to_string())?;
    if !m.is_file(){return Err(format!("missing output {path}"))}
    if f.extension().is_some_and(|e| e.eq_ignore_ascii_case("pdf")){
        let mut reader=fs::File::open(&f).map_err(|e|e.to_string())?;
        let mut head=[0u8;5];reader.read_exact(&mut head).map_err(|_|"invalid PDF header".to_string())?;
        if &head!=b"%PDF-"{return Err(format!("not a valid PDF: {path}"));}
        let tail_len=m.len().min(4096);reader.seek(SeekFrom::End(-(tail_len as i64))).map_err(|e|e.to_string())?;
        let mut tail=vec![];reader.read_to_end(&mut tail).map_err(|e|e.to_string())?;
        if !tail.windows(5).any(|w|w==b"%%EOF"){return Err(format!("PDF EOF missing: {path}"));}
        let mut output=tempfile::tempfile().map_err(|e|e.to_string())?;
        let mut cmd=std::process::Command::new("pdfinfo");
        cmd.arg(gemlatch::sandbox::strip_verbatim_prefix(&f)).stdout(output.try_clone().map_err(|e|e.to_string())?).stderr(std::process::Stdio::null());
        #[cfg(windows)] {use std::os::windows::process::CommandExt;cmd.creation_flags(0x08000000);}
        let mut child=cmd.spawn().map_err(|_|"PDF parser pdfinfo not available; cannot certify PDF output".to_string())?;
        let start=std::time::Instant::now();let status=loop{
          if let Some(st)=child.try_wait().map_err(|e|e.to_string())?{break st;}
          if start.elapsed()>std::time::Duration::from_secs(20){let _=child.kill();let _=child.wait();return Err("PDF parser timed out".into());}
          std::thread::sleep(std::time::Duration::from_millis(50));
        };
        output.seek(SeekFrom::Start(0)).map_err(|e|e.to_string())?;let mut bytes=vec![];output.take(65536).read_to_end(&mut bytes).map_err(|e|e.to_string())?;
        if !status.success()||!String::from_utf8_lossy(&bytes).lines().any(|l|l.starts_with("Pages:")&&l.split(':').nth(1).and_then(|v|v.trim().parse::<u64>().ok()).is_some_and(|n|n>0)) {return Err(format!("PDF parser rejected {path}"));}
    }
    Ok(Artifact{path:path.into(),sha256:hash_file(&f)?,bytes:m.len()})
}
pub(super) const PLANNER:&str="You are Gemini Lead. Inspect ORIGINAL workspace using read-only MCP. The host merely forwards the user request. Plan up to 12 concise, coarse-grained tasks for the NEXT campaign round; use shorter next rounds if you need many file paths. A campaign may have many rounds. Return ONLY JSON inside the required nonce: {\"summary\":\"round goal\",\"tasks\":[{\"id\":\"unique\",\"prompt\":\"worker instruction\",\"read_paths\":[\"exact existing input file\"],\"write_paths\":[\"exact output file\"],\"depends_on\":[],\"acceptance_note\":\"objective verification\",\"timeout_sec\":1800}],\"campaign_complete\":false,\"continuation\":\"remaining scope, follow-up next round\"}. Mark campaign_complete true only if this round will finish the ENTIRE user request; if no remaining work, tasks may be empty. Include all EXACT existing input files a writer requires: its isolated snapshot contains ONLY those files and existing declared output files. No absolute paths/globs, no protected files. Independent tasks use disjoint write scopes; dependent tasks explicitly list dependencies. Use document/chapters, never page-at-a-time. Large binary rendering can be a separate task; do not fabricate PDFs. Respect previous verified deliveries; do not redo them. User request:";
pub(super) const WHOLE_TASK_PLANNER:&str="You are the read-only Lead dispatcher of general-purpose long-running Gemini Task-mode agents. Read the complete user goal and actual workspace before planning. DEFAULT: allocate ONE end-to-end Task for ONE complete deliverable. Only split into multiple Tasks when their complete deliverables are genuinely independent or have necessary real data dependencies. Do not distribute sequential internal thinking, reading, designing, translating, editing, rendering, building, testing, or fixing of one deliverable across workers. A worker owns that deliverable from understanding the full source, planning its internal steps, directly invoking MCP, creating/modifying files, testing and correcting, through final checked delivery. A long or complex goal is not itself a reason to fragment it. For multiple independent deliverables, queue up to 12 whole Tasks; the native executor refills its four available execution lanes as each Task finishes. Provide a shared_requirements string covering global format, terminology, style, interfaces, constraints, quality and user-specific standards that every worker must apply. Preserve original user requirements; discover actual dependencies and enough context for each worker to understand its complete deliverable. read_paths may name exact existing files or exact relative input directories, not absolute paths, globs or protected paths. write_paths lists exact final deliverable and necessary output files, not unrestricted directories. Never invent a completed artifact. Set realistic task_timeout_sec budgets; workers may continue in Task mode for a substantial complete job. A Task may internally work in stages within its same session, without a new dispatch. Each Task must have a concrete end-to-end acceptance_note with objective output and quality checks, not merely a step done. Return ONLY JSON inside the required nonce: {\"summary\":\"round goal\",\"shared_requirements\":\"global quality, format, terminology and context\",\"tasks\":[{\"id\":\"whole-unit-id\",\"prompt\":\"complete deliverable goal, full source context and constraints\",\"read_paths\":[\"exact input file or directory\"],\"write_paths\":[\"exact deliverable output file\"],\"depends_on\":[],\"acceptance_note\":\"complete deliverable and quality checks\",\"timeout_sec\":7200}],\"campaign_complete\":false,\"continuation\":\"remaining full deliverables\"}. Mark campaign_complete true only when every required complete deliverable is accounted for; no remaining work may use an empty task list. If more units remain, continue another queue of complete deliverables. User request:";

pub(super) const REVIEWER:&str="You are an independent Gemini Reviewer. Inspect actual delivered files in original workspace and compare the input, assigned task, and user requirements. Do not edit. Return ONLY JSON inside required nonce: {\"verdict\":\"pass|revise|blocked\",\"summary\":\"specific verified facts\",\"repair_prompt\":\"if revise, exact correction\",\"write_paths\":[\"original exact paths only\"]}. Do not pass based solely on worker claims.";
pub(super) const CURRENT_PROMPT_VERSION:u8=2;
const STRUCTURED_JSON_HINT:&str="Emit valid JSON, not Markdown or pseudo-JSON. Keep summary in plain prose without embedded double quotes (use single quotes for quoted labels). Encode any exact text in JSON strings with escapes for double quotes, backslashes and control characters; never insert literal newlines in a JSON string. Before returning, verify the JSON parses and all fields match the schema. ";
const PDF_INSPECTION_HINT:&str="For PDF tasks, use read-only MCP inspect_pdf: info for actual page count and metadata, text for page text (first_page and last_page, up to 10 pages per call), and page for one rendered page (first_page) when read_image is enabled. When reviewing, compare source and output content, figures, tables, equations and layout as required. Do not use shell or bypass read_image. State any unavailable inspection explicitly; do not claim a pass for unverified required evidence. ";
pub(super) fn validate_prompt_version(version:u8)->Res<()>{
 match version{0|1|2=>Ok(()),_=>Err("unsupported persisted prompt version; no dispatch".into())}
}
pub(super) fn structured_prompt(base:&str,version:u8)->Res<String>{
 validate_prompt_version(version)?;
 if version==0{return Ok(base.to_owned())}
 let (before,after)=base.split_once("Return ONLY JSON").ok_or("structured prompt marker missing")?;
 let pdf_hint=if version==2{PDF_INSPECTION_HINT}else{""};
 Ok(format!("{before}{STRUCTURED_JSON_HINT}{pdf_hint}Return ONLY JSON{after}"))
}
pub(super) fn task_json(t:&Task,prompt:String,isolate:bool,default_timeout:u64)->Value{
    let write=!t.write_paths.is_empty();
    let mut v=json!({"id":t.id,"prompt":prompt,"template":if write{"build"}else{"recon"},"access":if write{"write"}else{"read_only"},"isolate":isolate&&write,"timeout_sec":t.timeout_sec.unwrap_or(default_timeout),"acceptance_note":if t.acceptance_note.is_empty(){vec![]}else{vec![t.acceptance_note.clone()]}});
    if write {v["allow_write"]=json!(t.write_paths);if !t.acceptance_presets.is_empty(){v["acceptance"]=json!(t.acceptance_presets);}}
    v
}
#[cfg(test)]
mod tests{
 use super::*;
 #[test]
 fn structured_prompts_require_valid_json_and_preserve_schema() {
     for (base,legacy_hash,v1_hash) in [
         (PLANNER,"6c3268dc44ff6f3caae285f28eab09aca349f96ebe5a32a1d17de61b3b1208f8","075e632c6372b61ab3f71e71e563a894cda1e428c3fff7cad9abbfe56e1ed2eb"),
         (WHOLE_TASK_PLANNER,"105bcbec75d9abca5f2241cabacfb9285364ff0930ceb3746ec2cef04d66a065","23001dddd04b2d1f7784842e46da98836a7c3929c7ef6f933e8cc21144daaaab"),
         (REVIEWER,"5db8a3b56a7ed7a7da4b226a1fba1031a7bce1e38d4236f4f31c8841b7b4b201","8b4d2a79d704818240cdff8554efd39ef16b1875e4e2a4b4f52e8ee61a99077d"),
     ] {
         let legacy=structured_prompt(base,0).unwrap();
         assert_eq!(hash(legacy.as_bytes()),legacy_hash);
         let prompt=structured_prompt(base,1).unwrap();
         assert_eq!(hash(prompt.as_bytes()),v1_hash);
         assert!(!legacy.contains("inspect_pdf"));
         assert!(!prompt.contains("inspect_pdf"));
         let pdf=structured_prompt(base,CURRENT_PROMPT_VERSION).unwrap();
         assert_eq!(pdf,prompt.replacen("Return ONLY JSON",&format!("{PDF_INSPECTION_HINT}Return ONLY JSON"),1));
         for required in ["inspect_pdf", "info for actual page count", "text for page text", "page for one rendered page", "when read_image is enabled", "compare source and output", "Do not use shell", "do not claim a pass for unverified required evidence"] {
             assert!(pdf.contains(required),"missing PDF inspection guidance: {required}");
         }
         assert!(prompt.contains("without embedded double quotes"));
         assert!(prompt.contains("verify the JSON parses"));
         assert!(prompt.contains("Return ONLY JSON"));
         assert!(structured_prompt(base,255).is_err());
     }
     let schema = |prompt: &str| -> Value {
         let example = prompt.split_once("nonce: ").unwrap().1;
         serde_json::Deserializer::from_str(example).into_iter::<Value>().next().unwrap().unwrap()
     };
     for version in [0,1,CURRENT_PROMPT_VERSION] {
         for base in [PLANNER,WHOLE_TASK_PLANNER] {
             let prompt=structured_prompt(base,version).unwrap();
             let plan: Plan = serde_json::from_value(schema(&prompt)).unwrap();
             assert_eq!(plan.tasks.len(), 1);
             assert!(!plan.tasks[0].prompt.is_empty());
             assert!(!plan.tasks[0].acceptance_note.is_empty());
             assert!(!plan.campaign_complete);
         }
         let prompt=structured_prompt(REVIEWER,version).unwrap();
         let review: Review = serde_json::from_value(schema(&prompt)).unwrap();
         assert_eq!(review.verdict, "pass|revise|blocked");
         assert!(!review.repair_prompt.is_empty());
         assert_eq!(review.write_paths.len(), 1);
     }
 }
 #[test]fn paths_and_invalid_pdf(){let d=tempfile::tempdir().unwrap();let r=fs::canonicalize(d.path()).unwrap();assert!(target(&r,"../x").is_err());assert!(rel("C:/x").is_err());assert!(rel("x/.git/y").is_err());fs::write(r.join("x.pdf"),"not a pdf").unwrap();assert!(artifact(&r,"x.pdf").is_err());}
 #[test]fn large_path_rich_plan_is_not_limited_by_the_prompt_budget(){
   let d=tempfile::tempdir().unwrap();let root=fs::canonicalize(d.path()).unwrap();
   let mut tasks=vec![];
   for i in 0..12 {
    tasks.push(Task{id:format!("t{i}"),prompt:"context ".repeat(220),read_paths:(0..6).map(|j|format!("source/{}/{}/chapter-{j}.txt","long-file-path-".repeat(6),i)).collect(),write_paths:(0..5).map(|j|format!("output/{}/{}/chapter-{j}.zh.md","long-file-path-".repeat(6),i)).collect(),depends_on:vec![],acceptance_note:"complete".into(),acceptance_presets:vec![],timeout_sec:None});
   }
   let plan=Plan{summary:"plan".into(),shared_requirements:String::new(),tasks,campaign_complete:false,continuation:"next round".into()};
   let bytes=serde_json::to_vec(&plan).unwrap().len();
   assert!(bytes>24*1024 && bytes<MAX_PLAN_BYTES);
   assert!(validate_plan(plan,&root).is_ok());
 }
 #[test]fn whole_queue_keeps_more_than_four_independent_complete_units_ready(){
   let mk=|n:usize|Task{id:format!("whole{n}"),prompt:"complete entire deliverable using own tools and checks".into(),read_paths:vec![format!("source/unit{n}")],write_paths:vec![format!("out/unit{n}.pdf")],depends_on:vec![],acceptance_note:"complete checked result".into(),acceptance_presets:vec![],timeout_sec:Some(10800)};
   let p=Plan{summary:"batch".into(),shared_requirements:"same format, full deliverable".into(),tasks:(0..8).map(mk).collect(),campaign_complete:true,continuation:String::new()};
   assert_eq!(wave(&p,&BTreeSet::new(),4).len(),4);
   assert_eq!(whole_task_queue(&p,&BTreeSet::new()).len(),8);
   let mut done=BTreeSet::new();done.insert("whole0".into());assert_eq!(whole_task_queue(&p,&done).len(),7);
   let mut q=p.clone();q.tasks[1].read_paths=vec!["out".into()];assert_eq!(whole_task_queue(&q,&BTreeSet::new()).len(),7);
   q.tasks[1].read_paths=vec!["out/unit0.pdf".into()];assert_eq!(whole_task_queue(&q,&BTreeSet::new()).len(),7);
   q.tasks[1].depends_on=vec!["whole0".into()];assert_eq!(whole_task_queue(&q,&BTreeSet::new()).len(),7);
   let d=tempfile::tempdir().unwrap();let root=fs::canonicalize(d.path()).unwrap();assert!(validate_whole_plan(p.clone(),&root).is_ok());let mut invalid=p;invalid.shared_requirements.clear();assert!(validate_whole_plan(invalid,&root).is_err());
 }
 #[test]fn invalid_review_scope(){let r=Review{verdict:"revise".into(),summary:"bad".into(),repair_prompt:"fix".into(),write_paths:vec!["secret".into()]};assert!(validate_review(r,&["output".into()]).is_err());}
 #[test]fn wave_respects_write_read_conflicts(){let t=|id:&str,r:&str,w:&str|Task{id:id.into(),prompt:"x".into(),read_paths:vec![r.into()],write_paths:vec![w.into()],depends_on:vec![],acceptance_note:String::new(),acceptance_presets:vec![],timeout_sec:None};let p=Plan{summary:"p".into(),shared_requirements:String::new(),tasks:vec![t("a","r","a"),t("b","a","b"),t("c","r","c")],campaign_complete:true,continuation:String::new()};assert_eq!(wave(&p,&BTreeSet::new(),4).iter().map(|x|x.id.as_str()).collect::<Vec<_>>(),vec!["a","c"]);}
}
