#[cfg(target_os = "linux")]
use crate::pty;
use crate::KtdService;
use kt_protocol::{
    format_rfc3339_utc, generate_span_id, ExecRequest, FileWriteRequest, FreezeRequest,
    InitPayload, RecordedSpan, TraceContext, HEADER_BOOTSTRAP_TOKEN, HEADER_KONTINUE_TOKEN,
    HEADER_TRACEPARENT, HEADER_TRACE_ID,
};
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

impl KtdService {
    pub fn stream_process_logs(&self, pid: u32, stream: &mut TcpStream) -> std::io::Result<()> {
        let mut stdout_offset = 0usize;
        let mut stderr_offset = 0usize;
        loop {
            let (info, stdout, stderr) = {
                let g = self
                    .state
                    .lock()
                    .map_err(|_| std::io::Error::other("poisoned state lock"))?;
                let Some(info) = g.procs.get(&pid).cloned() else {
                    write_chunked_json(
                        stream,
                        serde_json::json!({"type":"error","error": format!("process {} not found", pid)}),
                    )?;
                    stream.write_all(b"0\r\n\r\n")?;
                    stream.flush()?;
                    return Ok(());
                };
                let output = g.process_outputs.get(&pid);
                (
                    info,
                    output.map(|v| v.stdout.clone()).unwrap_or_default(),
                    output.map(|v| v.stderr.clone()).unwrap_or_default(),
                )
            };
            if stdout_offset < stdout.len() {
                let data = String::from_utf8_lossy(&stdout[stdout_offset..]).into_owned();
                write_chunked_json(stream, serde_json::json!({"type":"stdout","data":data}))?;
                stdout_offset = stdout.len();
            }
            if stderr_offset < stderr.len() {
                let data = String::from_utf8_lossy(&stderr[stderr_offset..]).into_owned();
                write_chunked_json(stream, serde_json::json!({"type":"stderr","data":data}))?;
                stderr_offset = stderr.len();
            }
            if !info.running && stdout_offset >= stdout.len() && stderr_offset >= stderr.len() {
                write_chunked_json(
                    stream,
                    serde_json::json!({"type":"exit","exitCode":info.exit_code,"timedOut":info.timed_out}),
                )?;
                stream.write_all(b"0\r\n\r\n")?;
                stream.flush()?;
                return Ok(());
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn stream_file_watch(&self, path: &str, stream: &mut TcpStream) -> std::io::Result<()> {
        let mut previous = Vec::new();
        loop {
            let current = self
                .file_operation("stat", path, None, None)
                .map_err(|(_, message)| std::io::Error::other(message))?;
            if current != previous {
                let value: serde_json::Value = serde_json::from_slice(&current)
                    .unwrap_or_else(|_| serde_json::json!({"path": path}));
                write_chunked_json(stream, serde_json::json!({"type":"change","file":value}))?;
                previous = current;
            }
            thread::sleep(Duration::from_millis(250));
        }
    }
}

/// Starts `ktd`'s multithreaded HTTP/1.1 server on the bound `TcpListener`.
pub fn serve_http(listener: TcpListener, svc: Arc<KtdService>) {
    for incoming in listener.incoming() {
        let Ok(stream) = incoming else {
            continue;
        };
        let svc_clone = Arc::clone(&svc);
        std::thread::spawn(move || {
            let _ = handle_connection(stream, svc_clone);
        });
    }
}

fn handle_connection(mut stream: TcpStream, svc: Arc<KtdService>) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_nodelay(true);

    loop {
        let mut reader = BufReader::new(&stream);
        let mut req_line = String::new();
        let n = reader.read_line(&mut req_line)?;
        if n == 0 {
            return Ok(());
        }
        let req_trimmed = req_line.trim();
        if req_trimmed.is_empty() {
            continue;
        }
        let parts: Vec<&str> = req_trimmed.split_whitespace().collect();
        if parts.len() < 2 {
            return write_json_resp(
                &mut stream,
                400,
                "",
                br#"{"error":"bad request line"}"#,
                true,
            );
        }
        let method = parts[0].to_string();
        let raw_target = parts[1].to_string();

        let mut headers = HashMap::new();
        loop {
            let mut line = String::new();
            let read_n = reader.read_line(&mut line)?;
            if read_n == 0 || line == "\r\n" || line == "\n" {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }

        let expect_continue = headers
            .get("expect")
            .map(|v| v.eq_ignore_ascii_case("100-continue"))
            .unwrap_or(false);
        let (path, query) = match raw_target.split_once('?') {
            Some((p, q)) => (p.to_string(), q.to_string()),
            None => (raw_target.clone(), String::new()),
        };
        if method == "GET" && path == "/v1/pty" {
            let upgrade = headers
                .get("upgrade")
                .map(|v| v.eq_ignore_ascii_case("websocket"))
                .unwrap_or(false);
            if !upgrade {
                drop(reader);
                return write_json_resp(
                    &mut stream,
                    426,
                    "",
                    br#"{"error":"websocket upgrade required"}"#,
                    true,
                );
            }
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                drop(reader);
                return write_json_resp(
                    &mut stream,
                    401,
                    "",
                    br#"{"error":"invalid sandbox access token"}"#,
                    true,
                );
            }
            #[cfg(target_os = "linux")]
            {
                let buffered = reader.buffer().to_vec();
                drop(reader);
                let _ = stream.set_read_timeout(None);
                return pty::serve(stream, &buffered, svc, &headers, &query);
            }
            #[cfg(not(target_os = "linux"))]
            {
                drop(reader);
                return write_json_resp(
                    &mut stream,
                    501,
                    "",
                    br#"{"error":"pty requires linux"}"#,
                    true,
                );
            }
        }

        let content_len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let close_conn = headers
            .get("connection")
            .map(|v| v.eq_ignore_ascii_case("close"))
            .unwrap_or(false);

        if content_len > 64 * 1024 * 1024 {
            drop(reader);
            return write_json_resp(
                &mut stream,
                413,
                "",
                br#"{"error":"payload too large"}"#,
                true,
            );
        }

        // Flush 100 Continue before reading the held request body.
        if expect_continue {
            (&stream).write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
            (&stream).flush()?;
        }

        let mut body = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut body)?;
        }
        drop(reader);

        if method == "GET" && path == "/v1/process/logs/stream" {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return write_json_resp(
                    &mut stream,
                    401,
                    "",
                    br#"{"error":"invalid sandbox access token"}"#,
                    true,
                );
            }
            let pid = parse_query(&query).get("pid").and_then(|v| v.parse().ok());
            let Some(pid) = pid else {
                return write_json_resp(
                    &mut stream,
                    400,
                    "",
                    br#"{"error":"missing pid query parameter"}"#,
                    true,
                );
            };
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")?;
            stream.flush()?;
            return svc.stream_process_logs(pid, &mut stream);
        }

        if method == "GET" && path == "/v1/files/watch" {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return write_json_resp(
                    &mut stream,
                    401,
                    "",
                    br#"{"error":"invalid sandbox access token"}"#,
                    true,
                );
            }
            let file_path = parse_query(&query).get("path").cloned();
            let Some(file_path) = file_path else {
                return write_json_resp(
                    &mut stream,
                    400,
                    "",
                    br#"{"error":"missing path query parameter"}"#,
                    true,
                );
            };
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")?;
            stream.flush()?;
            return svc.stream_file_watch(&file_path, &mut stream);
        }

        if path == "/debug/traces" {
            let params = parse_query(&query);
            let errors_only = params
                .get("errors_only")
                .map(|v| v == "true" || v == "1")
                .unwrap_or(false);
            let limit = params
                .get("limit")
                .and_then(|v| v.parse().ok())
                .unwrap_or(200);
            let resp = svc.recorder().query(
                params.get("trace_id").map(String::as_str),
                params.get("sandbox_id").map(String::as_str),
                errors_only,
                limit,
            );
            let raw = serde_json::to_vec(&resp).unwrap_or_default();
            write_json_resp(&mut stream, 200, "", &raw, close_conn)?;
            if close_conn {
                return Ok(());
            }
            continue;
        }

        let trace_ctx = headers
            .get(HEADER_TRACEPARENT)
            .and_then(|tp| TraceContext::parse_traceparent(tp))
            .unwrap_or_else(|| TraceContext::new_root(svc.recorder().next_counter()));
        let span_id = generate_span_id(svc.recorder().next_counter());
        let start_sys = SystemTime::now();
        let start_inst = Instant::now();

        let (status_code, content_type, resp_body, err_msg) =
            dispatch_route(&svc, &method, &path, &query, &headers, &body);

        let end_sys = SystemTime::now();
        let mut attrs = BTreeMap::new();
        attrs.insert("http.method".to_string(), method.clone());
        attrs.insert("http.path".to_string(), path.to_string());
        attrs.insert("http.status_code".to_string(), status_code.to_string());
        let sbx_id = svc.current_sandbox_id();
        if !sbx_id.is_empty() {
            attrs.insert("sandbox.id".to_string(), sbx_id);
        }
        svc.recorder().record(RecordedSpan {
            trace_id: trace_ctx.trace_id.clone(),
            span_id,
            parent_span_id: trace_ctx.parent_span_id,
            service: "ktd".to_string(),
            name: format!("{} {}", method, path),
            start_time: format_rfc3339_utc(start_sys),
            end_time: format_rfc3339_utc(end_sys),
            duration_ms: start_inst.elapsed().as_secs_f64() * 1000.0,
            status: if status_code >= 500 {
                "ERROR".to_string()
            } else {
                "OK".to_string()
            },
            error_message: err_msg,
            attributes: attrs,
        });

        write_http_resp(
            &mut stream,
            status_code,
            content_type,
            &trace_ctx.trace_id,
            &resp_body,
            close_conn,
        )?;
        if close_conn {
            return Ok(());
        }
    }
}

fn dispatch_route(
    svc: &Arc<KtdService>,
    method: &str,
    path: &str,
    query: &str,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> (u16, &'static str, Vec<u8>, String) {
    match (method, path) {
        ("GET", "/internal/health") => {
            let h = svc.health();
            let raw = serde_json::to_vec(&h).unwrap_or_default();
            (200, "application/json", raw, String::new())
        }
        ("POST", "/internal/freeze") => {
            let tok = headers
                .get(HEADER_BOOTSTRAP_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_bootstrap(tok) {
                return json_err(401, "invalid bootstrap token");
            }
            let req: FreezeRequest = if body.is_empty() {
                FreezeRequest::default()
            } else {
                match serde_json::from_slice(body) {
                    Ok(v) => v,
                    Err(e) => return json_err(400, &e.to_string()),
                }
            };
            match svc.freeze(req) {
                Ok(resp) => (
                    200,
                    "application/json",
                    serde_json::to_vec(&resp).unwrap_or_default(),
                    String::new(),
                ),
                Err(e) => json_err(500, &e),
            }
        }
        ("POST", "/internal/thaw") => {
            let tok = headers
                .get(HEADER_BOOTSTRAP_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_bootstrap(tok) {
                return json_err(401, "invalid bootstrap token");
            }
            match svc.thaw() {
                Ok(()) => (204, "application/json", Vec::new(), String::new()),
                Err(e) => json_err(500, &e),
            }
        }
        ("POST", "/internal/init") => {
            let tok = headers
                .get(HEADER_BOOTSTRAP_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_bootstrap(tok) {
                return json_err(401, "invalid bootstrap token");
            }
            let payload: InitPayload = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return json_err(400, &e.to_string()),
            };
            match svc.apply_init(payload) {
                Ok(resp) => (
                    200,
                    "application/json",
                    serde_json::to_vec(&resp).unwrap_or_default(),
                    String::new(),
                ),
                Err((code, msg)) => json_err(code, &msg),
            }
        }
        ("POST", "/v1/process/exec") | ("POST", "/v1/pty") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let mut req: ExecRequest = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return json_err(400, &e.to_string()),
            };
            if path == "/v1/pty" && req.command.is_empty() {
                req.command = vec!["/bin/sh".to_string(), "-c".to_string(), "pwd".to_string()];
            }
            match svc.exec(req) {
                Ok(resp) => (
                    200,
                    "application/json",
                    serde_json::to_vec(&resp).unwrap_or_default(),
                    String::new(),
                ),
                Err((code, msg)) => json_err(code, &msg),
            }
        }
        ("GET", "/v1/process/list") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let list = svc.list_processes();
            (
                200,
                "application/json",
                serde_json::to_vec(&list).unwrap_or_default(),
                String::new(),
            )
        }
        ("POST", "/v1/process/kill") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let pid = parse_query(query).get("pid").and_then(|v| v.parse().ok());
            let Some(pid) = pid else {
                return json_err(400, "missing pid query parameter");
            };
            match svc.kill_process(pid) {
                Ok(()) => (204, "application/json", Vec::new(), String::new()),
                Err((code, message)) => json_err(code, &message),
            }
        }
        ("GET", "/v1/process/logs") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let pid = parse_query(query).get("pid").and_then(|v| v.parse().ok());
            let Some(pid) = pid else {
                return json_err(400, "missing pid query parameter");
            };
            match svc.process_logs(pid) {
                Ok(resp) => (
                    200,
                    "application/json",
                    serde_json::to_vec(&resp).unwrap_or_default(),
                    String::new(),
                ),
                Err((code, message)) => json_err(code, &message),
            }
        }
        ("GET", "/v1/files") | ("GET", "/v1/files/stream") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let params = parse_query(query);
            let Some(file_path) = params.get("path") else {
                return json_err(400, "missing path query parameter");
            };
            match svc.file_request(file_path, None) {
                Ok(bytes) => (200, "application/octet-stream", bytes, String::new()),
                Err((code, message)) => json_err(code, &message),
            }
        }
        ("PUT", "/v1/files") | ("POST", "/v1/files") | ("PUT", "/v1/files/stream") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            if path == "/v1/files/stream" {
                let params = parse_query(query);
                let Some(file_path) = params.get("path") else {
                    return json_err(400, "missing path query parameter");
                };
                return match svc.file_operation("write", file_path, None, Some((body, 0))) {
                    Ok(_) => (204, "application/json", Vec::new(), String::new()),
                    Err((code, message)) => json_err(code, &message),
                };
            }
            let req: FileWriteRequest = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return json_err(400, &e.to_string()),
            };
            if req.path.is_empty() {
                return json_err(400, "missing path");
            }
            match svc.file_request(&req.path, Some((&req.content, req.mode))) {
                Ok(_) => (204, "application/json", Vec::new(), String::new()),
                Err((code, message)) => json_err(code, &message),
            }
        }
        ("GET", "/v1/files/info") | ("GET", "/v1/files/list") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let params = parse_query(query);
            let Some(file_path) = params.get("path") else {
                return json_err(400, "missing path query parameter");
            };
            let operation = if path.ends_with("/info") {
                "stat"
            } else {
                "list"
            };
            match svc.file_operation(operation, file_path, None, None) {
                Ok(bytes) => (200, "application/json", bytes, String::new()),
                Err((code, message)) => json_err(code, &message),
            }
        }
        ("POST", "/v1/files/mkdir") | ("DELETE", "/v1/files") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let params = parse_query(query);
            let Some(file_path) = params.get("path") else {
                return json_err(400, "missing path query parameter");
            };
            let operation = if path.ends_with("/mkdir") {
                "mkdir"
            } else {
                "remove"
            };
            match svc.file_operation(operation, file_path, None, None) {
                Ok(_) => (204, "application/json", Vec::new(), String::new()),
                Err((code, message)) => json_err(code, &message),
            }
        }
        ("POST", "/v1/files/rename") => {
            let tok = headers
                .get(HEADER_KONTINUE_TOKEN)
                .map(String::as_str)
                .unwrap_or("");
            if !svc.verify_access(tok) {
                return json_err(401, "invalid sandbox access token");
            }
            let req: kt_protocol::FileRenameRequest = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return json_err(400, &e.to_string()),
            };
            if req.from.is_empty() || req.to.is_empty() {
                return json_err(400, "missing from or to path");
            }
            match svc.file_operation("rename", &req.from, Some(&req.to), None) {
                Ok(_) => (204, "application/json", Vec::new(), String::new()),
                Err((code, message)) => json_err(code, &message),
            }
        }
        _ => json_err(404, "route not found"),
    }
}

fn json_err(code: u16, msg: &str) -> (u16, &'static str, Vec<u8>, String) {
    let body = serde_json::to_vec(&serde_json::json!({ "error": msg })).unwrap_or_default();
    (code, "application/json", body, msg.to_string())
}

fn write_json_resp(
    stream: &mut TcpStream,
    code: u16,
    trace_id: &str,
    body: &[u8],
    close: bool,
) -> std::io::Result<()> {
    write_http_resp(stream, code, "application/json", trace_id, body, close)
}

fn write_http_resp(
    stream: &mut TcpStream,
    code: u16,
    content_type: &str,
    trace_id: &str,
    body: &[u8],
    close: bool,
) -> std::io::Result<()> {
    let reason = match code {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    };
    let conn_hdr = if close { "close" } else { "keep-alive" };
    let mut hdr = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: {}\r\n",
        code,
        reason,
        content_type,
        body.len(),
        conn_hdr
    );
    if !trace_id.is_empty() {
        hdr.push_str(&format!("{}: {}\r\n", HEADER_TRACE_ID, trace_id));
    }
    hdr.push_str("\r\n");
    stream.write_all(hdr.as_bytes())?;
    if !body.is_empty() && code != 204 {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn write_chunked_json(stream: &mut TcpStream, value: serde_json::Value) -> std::io::Result<()> {
    let mut body = serde_json::to_vec(&value).unwrap_or_default();
    body.push(b'\n');
    write!(stream, "{:X}\r\n", body.len())?;
    stream.write_all(&body)?;
    stream.write_all(b"\r\n")?;
    stream.flush()
}

pub(crate) fn parse_query(q: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for pair in q.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.insert(percent_decode(k), percent_decode(v));
    }
    out
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(val) =
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
            {
                out.push(val);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
