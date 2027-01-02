use std::{fs::File, io::{Read, Write}, path::{Path, PathBuf}};
use base64::{Engine, engine::general_purpose::STANDARD};
use rmcp::model::ContentBlock;
use schemars::JsonSchema;
use serde::Deserialize;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use super::{AgentTools, ToolResult, helpers::problem};
use crate::{process::{CaptureMode, run_with_capture}, redact::TextKind};

const MAX_PDF: u64 = 512 * 1024 * 1024;
const MAX_PNG: usize = 2 * 1024 * 1024;
const PAGE_SCALE: u32 = 1400;
const PDF_TOOL_DIR: &str = "GEMLATCH_PDF_TOOLS_DIR";

#[derive(Debug, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum PdfMode { Info, Text, Page }

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct InspectPdfArgs {
    path: String,
    mode: PdfMode,
    first_page: Option<u32>,
    last_page: Option<u32>,
}

impl InspectPdfArgs {
    fn range(&self) -> ToolResult<(u32,u32)> {
        let first = self.first_page.unwrap_or(1);
        let last = self.last_page.unwrap_or(first);
        if first == 0 || last < first || last - first >= 10
            || (self.mode == PdfMode::Page && first != last)
            || (self.mode == PdfMode::Info && (self.first_page.is_some() || self.last_page.is_some())) {
            return Err(problem("invalid PDF page range: 1-based, at most ten pages for text, one for page, none for info"));
        }
        Ok((first,last))
    }
}

fn pdf_program(root: &Path, name: &str) -> ToolResult<PathBuf> {
    let dir = std::env::var_os(PDF_TOOL_DIR).map(PathBuf::from).unwrap_or_else(|| {
        #[cfg(windows)] { PathBuf::from(r"C:\texlive\2026\bin\windows") }
        #[cfg(not(windows))] { PathBuf::from("/usr/bin") }
    });
    if !dir.is_absolute() { return Err(problem("PDF tools require a trusted absolute installation directory")); }
    let dir = dir.canonicalize().map_err(|_| problem("trusted PDF tools not installed"))?;
    let path = dir.join(if cfg!(windows) { format!("{name}.exe") } else { name.into() });
    let program = path.canonicalize().map_err(|_| problem(format!("trusted PDF parser {name} unavailable")))?;
    if !program.starts_with(&dir) || program.starts_with(root) || !program.is_file() {
        return Err(problem("PDF parser is not a trusted installation outside the workspace"));
    }
    Ok(crate::sandbox::strip_verbatim_prefix(program))
}

async fn run_pdf(root: &Path, cwd: &Path, name: &str, args: &[&str], cap: usize, cancel: CancellationToken) -> ToolResult<String> {
    let mut command = Command::new(pdf_program(root,name)?);
    command.current_dir(cwd).args(args).env_clear().env("LC_ALL","C").env("LANG","C");
    if cfg!(windows) {
        for key in ["SystemRoot","WINDIR"] {
            if let Some(value) = std::env::var_os(key) { command.env(key,value); }
        }
        command.env("TEMP",cwd).env("TMP",cwd);
    } else {
        command.env("TMPDIR",cwd);
    }
    let result = run_with_capture(command, 8_000, cap, CaptureMode::Prefix, cancel).await
        .map_err(|_| problem("PDF parser could not be started or supervised"))?;
    if result.cancelled || result.timed_out || result.exit_code != Some(0) {
        return Err(problem(format!("PDF {name} failed, timed out, or was cancelled")));
    }
    if result.stdout_truncated || result.stderr_truncated {
        return Err(problem("PDF parser output exceeded byte limit; request a smaller page range"));
    }
    Ok(result.stdout)
}

fn checked_pages(info: &str) -> ToolResult<u32> {
    let mut pages = info.lines().filter_map(|l| l.strip_prefix("Pages:"));
    let n = pages.next().and_then(|v| v.trim().parse::<u32>().ok()).filter(|n| *n > 0)
        .ok_or_else(|| problem("PDF parser did not report a valid page count"))?;
    if pages.next().is_some() || info.lines().any(|l| l.strip_prefix("Encrypted:").is_some_and(|s| !s.trim_start().starts_with("no"))) {
        return Err(problem("ambiguous or encrypted PDF metadata"));
    }
    Ok(n)
}


fn capture_pdf(root:&Path,path:&Path,cancel:&CancellationToken)->ToolResult<(tempfile::TempDir,PathBuf,u64,String)>{
    use sha2::{Digest,Sha256};
    let mut file=File::open(path)?;
    let meta=file.metadata()?;
    if !meta.is_file()||meta.len()>MAX_PDF{return Err(problem("PDF must be a regular file no larger than 512 MiB"));}
    let mut head=[0u8;5];file.read_exact(&mut head)?;
    if &head!=b"%PDF-"{return Err(problem("not a valid PDF header"));}
    let temp_base=std::env::temp_dir().canonicalize()?;
    if temp_base.starts_with(root){return Err(problem("PDF parser scratch directory is within the workspace"));}
    let temp=tempfile::tempdir_in(&temp_base)?;
    let cwd=crate::sandbox::strip_verbatim_prefix(temp.path().canonicalize()?);
    let mut copy=File::create(temp.path().join("input.pdf"))?;
    copy.write_all(&head)?;
    let mut hash=Sha256::new();hash.update(head);
    let mut total=5u64;let mut buf=vec![0u8;128*1024];
    loop{
        if cancel.is_cancelled(){return Err(problem("execution was cancelled"));}
        let n=file.read(&mut buf)?;if n==0{break;}total+=n as u64;
        if total>MAX_PDF{return Err(problem("PDF input exceeded size limit while reading"));}
        copy.write_all(&buf[..n])?;hash.update(&buf[..n]);
    }
    drop(copy);
    if total!=meta.len()||file.metadata()?.len()!=total{return Err(problem("PDF changed while reading"));}
    Ok((temp,cwd,total,hash.finalize().iter().map(|b|format!("{b:02x}")).collect()))
}

pub fn validate_pdf_artifact(root:&Path,path:&Path)->Result<String,String>{
    // This synchronous validator is called from both ordinary and async gateway code.
    // Isolate the runtime so the shared supervised process runner is always used.
    std::thread::scope(|scope|scope.spawn(||->ToolResult<String>{
        let root=root.canonicalize()?;
        if !std::fs::symlink_metadata(path)?.file_type().is_file(){return Err(problem("PDF artifact is not a regular file"));}
        let path=path.canonicalize()?;
        if !path.starts_with(&root){return Err(problem("PDF artifact is outside workspace"));}
        let cancel=CancellationToken::new();
        let (_temp,cwd,_,hash)=capture_pdf(&root,&path,&cancel)?;
        let input=cwd.join("input.pdf");let input=input.to_str().ok_or_else(||problem("PDF scratch path is not Unicode"))?;
        let runtime=tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        let info=runtime.block_on(run_pdf(&root,&cwd,"pdfinfo",&[input],32*1024,cancel))?;
        checked_pages(&info)?;
        Ok(hash)
    }).join()).map_err(|_|"PDF artifact validator worker failed".to_owned())?.map_err(|e|e.to_string())
}

impl AgentTools {
    pub(super) async fn inspect_pdf_inner(&self,args: InspectPdfArgs,cancel: CancellationToken) -> ToolResult<Vec<ContentBlock>> {
        let (first,last) = args.range()?;
        if args.mode == PdfMode::Page && !self.allow_read_image() { return Err(problem("PDF page preview requires read_image enabled")); }
        if cancel.is_cancelled() { return Err(problem("execution was cancelled")); }
        let resolved = self.resolve_read_path(&args.path)?;
        let (temp,cwd,total,_)=capture_pdf(self.root(),&resolved.path,&cancel)?;
        let input = cwd.join("input.pdf");
        let input = input.to_str().ok_or_else(|| problem("PDF scratch path is not Unicode"))?;
        let info = run_pdf(self.root(),&cwd,"pdfinfo",&[input],32*1024,cancel.clone()).await?;
        let pages = checked_pages(&info)?;
        let metadata = format!("PDF: {}\nPages: {pages}\nBytes: {total}",resolved.display_path);
        if args.mode == PdfMode::Info {
            let text = self.redactor.redact(TextKind::Source,&format!("{metadata}\n{info}"));
            if text.len()>self.response_bytes { return Err(problem("PDF info exceeds response limit")); }
            return Ok(vec![ContentBlock::text(text)]);
        }
        if last>pages { return Err(problem(format!("PDF has only {pages} pages"))); }
        let a=first.to_string();let b=last.to_string();
        if args.mode==PdfMode::Text {
            let text=run_pdf(self.root(),&cwd,"pdftotext",&["-f",&a,"-l",&b,"-layout","-enc","UTF-8",input,"-"],self.response_bytes,cancel).await?;
            let text=self.redactor.redact(TextKind::Source,&format!("{metadata}\nExtracted pages {first}-{last} (empty text may require visual inspection):\n{text}"));
            if text.len()>self.response_bytes { return Err(problem("PDF text exceeds response limit; request fewer pages")); }
            return Ok(vec![ContentBlock::text(text)]);
        }
        let scale=PAGE_SCALE.to_string();
        let prefix=cwd.join("page");
        let prefix=prefix.to_str().ok_or_else(||problem("PDF scratch path is not Unicode"))?;
        run_pdf(self.root(),&cwd,"pdftoppm",&["-f",&a,"-l",&b,"-singlefile","-scale-to",&scale,"-png",input,prefix],16*1024,cancel).await?;
        let mut bytes=Vec::new();
        File::open(temp.path().join("page.png"))?.take(MAX_PNG as u64+1).read_to_end(&mut bytes)?;
        if bytes.len()>MAX_PNG { return Err(problem("rendered page exceeds 2 MiB")); }
        let (mime,w,h)=super::read::parse_image_header(&bytes).map_err(problem)?;
        if mime!="image/png" || w>PAGE_SCALE || h>PAGE_SCALE { return Err(problem("PDF renderer returned invalid or oversized page")); }
        let text=self.redactor.redact(TextKind::Source,&format!("{metadata}\nPage {first}, preview {w}x{h}"));
        Ok(vec![ContentBlock::text(text),ContentBlock::image(STANDARD.encode(bytes),mime)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(mode: PdfMode, first_page: Option<u32>, last_page: Option<u32>) -> InspectPdfArgs {
        InspectPdfArgs {path:"test.pdf".into(),mode,first_page,last_page}
    }
    #[test] fn rejects_invalid_ranges_and_metadata() {
        for a in [args(PdfMode::Info,Some(1),None),args(PdfMode::Page,Some(1),Some(2)),args(PdfMode::Text,Some(0),None),args(PdfMode::Text,Some(2),Some(1)),args(PdfMode::Text,Some(1),Some(11))] {
            assert!(a.range().is_err());
        }
        assert_eq!(args(PdfMode::Text,Some(20),Some(29)).range().unwrap(),(20,29));
        assert_eq!(checked_pages("Pages: 2\nEncrypted: no\n").unwrap(),2);
        assert!(checked_pages("Pages: 0\n").is_err());
        assert!(checked_pages("Pages: 2\nPages: 2\n").is_err());
        assert!(checked_pages("Pages: 2\nEncrypted: yes\n").is_err());
        assert!(serde_json::from_value::<InspectPdfArgs>(serde_json::json!({"path":"a.pdf","mode":"page","command":"cmd"})).is_err());
    }
    #[test]
    fn artifact_validation_uses_same_bounded_parser_and_exact_snapshot_hash(){
        use sha2::{Digest,Sha256};
        let d=tempfile::tempdir().unwrap();let root=d.path().join("root");std::fs::create_dir(&root).unwrap();
        let pdf=test_pdf();let p=root.join("-actual.pdf");std::fs::write(&p,&pdf).unwrap();
        let outside=d.path().join("outside.pdf");std::fs::write(&outside,&pdf).unwrap();
        assert!(validate_pdf_artifact(&root,&outside).is_err());
        let invalid=root.join("invalid.pdf");std::fs::write(&invalid,b"not a PDF").unwrap();
        assert!(validate_pdf_artifact(&root,&invalid).is_err());
        if pdf_program(&root,"pdfinfo").is_ok(){
            let expected=Sha256::digest(&pdf).iter().map(|b|format!("{b:02x}")).collect::<String>();
            assert_eq!(validate_pdf_artifact(&root,&p).unwrap(),expected);
            assert_eq!(std::fs::read(&p).unwrap(),pdf);
        }
    }
    fn test_pdf() -> Vec<u8> {
        let text="BT /F1 18 Tf 20 100 Td (Independent PDF evidence) Tj ET\n";
        let objects=vec![
            "<< /Type /Catalog /Pages 2 0 R >>".to_string(),
            "<< /Type /Pages /Kids [3 0 R] /Count 1 >>".into(),
            "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 400 200] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>".into(),
            "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".into(),
            format!("<< /Length {} >>\nstream\n{text}endstream",text.len()),
        ];
        let mut pdf=b"%PDF-1.4\n".to_vec();
        let mut offsets=vec![0];
        for (i,obj) in objects.iter().enumerate() {
            offsets.push(pdf.len());
            pdf.extend_from_slice(format!("{} 0 obj\n{obj}\nendobj\n",i+1).as_bytes());
        }
        let xref=pdf.len();
        pdf.extend_from_slice(format!("xref\n0 {}\n0000000000 65535 f \n",offsets.len()).as_bytes());
        for off in &offsets[1..] { pdf.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes()); }
        pdf.extend_from_slice(format!("trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n",offsets.len()).as_bytes());
        pdf
    }

    #[tokio::test]
    async fn read_only_pdf_mcp_preserves_scope_and_source() {
        use super::super::{McpServer,ToolOptions,tool_definitions_with_options};
        use crate::{guard::ExecutionGuard,local_request::RequestRole,task_bus::{TaskBus,SubmitTaskRequest}};
        use rmcp::model::{CallToolRequestParams,ServerResult};
        use std::{fs,sync::Arc};
        use serde_json::{Value,json};
        let d=tempfile::tempdir().unwrap();
        let root=d.path().join("root");
        fs::create_dir(&root).unwrap();
        let allow=d.path().join("allow.toml");
        fs::write(&allow,include_str!("../../allowlist.toml")).unwrap();
        let pdf=test_pdf();
        fs::write(root.join("-test.pdf"),&pdf).unwrap();
        fs::write(d.path().join("outside.pdf"),&pdf).unwrap();
        fs::write(root.join("fake.pdf"),b"not a PDF").unwrap();
        fs::write(root.join("secret.key"),&pdf).unwrap();
        let bus=Arc::new(TaskBus::load(&root).unwrap());
        let req:SubmitTaskRequest=serde_json::from_value(json!({"prompt":"Inspect only","template":"review","require_task_id":true})).unwrap();
        let task=bus.submit_task(req).unwrap();
        let tools=AgentTools::new(&root,&allow).unwrap().with_shell_exec(true).with_task_bus(bus);
        let can_parse=pdf_program(tools.root(),"pdfinfo").is_ok()&&pdf_program(tools.root(),"pdftotext").is_ok()&&pdf_program(tools.root(),"pdftoppm").is_ok();
        let server=McpServer::new(tools,ExecutionGuard::new());
        let defs=tool_definitions_with_options(ToolOptions::default());
        let wire=serde_json::to_value(defs.iter().find(|t|t.name=="inspect_pdf").unwrap()).unwrap();
        assert_eq!(wire["annotations"]["readOnlyHint"],true);
        let request=|name:&str,args:Value| CallToolRequestParams::new(name.to_string()).with_arguments(args.as_object().unwrap().clone());
        for path in ["../outside.pdf","fake.pdf","secret.key","http://example.invalid/test.pdf"] {
            let wire=serde_json::to_value(ServerResult::from(server.guarded_call_as(request("inspect_pdf",json!({"path":path,"mode":"info","task_id":task.task_id})),CancellationToken::new(),RequestRole::Worker).await.unwrap())).unwrap();
            assert_eq!(wire["isError"],true,"{path}: {wire}");
        }
        for payload in [json!({"path":"-test.pdf","mode":"page","task_id":task.task_id}),json!({"path":"-test.pdf","mode":"text","task_id":"unknown"})] {
            let wire=serde_json::to_value(ServerResult::from(server.guarded_call_as(request("inspect_pdf",payload),CancellationToken::new(),RequestRole::Worker).await.unwrap())).unwrap();
            assert_eq!(wire["isError"],true,"{wire}");
        }
        let wire=serde_json::to_value(ServerResult::from(server.guarded_call_as(request("safe_patch",json!({"task_id":task.task_id,"edits":[{"path":"unexpected","old_str":"","new_str":"bad","create":true}]})),CancellationToken::new(),RequestRole::Worker).await.unwrap())).unwrap();
        assert_eq!(wire["isError"],true,"{wire}");
        assert!(!root.join("unexpected").exists());
        if can_parse {
            for mode in ["info","text"]{
                let wire=serde_json::to_value(ServerResult::from(server.guarded_call_as(request("inspect_pdf",json!({"path":"-test.pdf","mode":mode,"task_id":task.task_id})),CancellationToken::new(),RequestRole::Worker).await.unwrap())).unwrap();
                assert_ne!(wire["isError"],true,"{wire}");
                assert!(wire["content"][0]["text"].as_str().unwrap().contains(if mode=="info"{"Pages: 1"}else{"Independent PDF evidence"}),"{wire}");
            }
            let tools=AgentTools::new(&root,&allow).unwrap().with_read_image(true);
            let output=tools.inspect_pdf_inner(InspectPdfArgs{path:"-test.pdf".into(),mode:PdfMode::Page,first_page:Some(1),last_page:None},CancellationToken::new()).await.unwrap();
            assert_eq!(serde_json::to_value(&output[1]).unwrap()["mimeType"],"image/png");
        }
        assert_eq!(fs::read(root.join("-test.pdf")).unwrap(),pdf);
    }
}
