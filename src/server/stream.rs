use super::{AppState, LinkEntry, text_response};
use crate::quark::QuarkError;
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, Request, header},
    response::Response,
};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub const LINK_TTL_SECS: u64 = 120;
fn env_i64(k: &str, d: i64, min: i64, max: i64) -> i64 {
    std::env::var(k)
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|n| *n >= min && *n <= max)
        .unwrap_or(d)
}
fn stream_chunk_max() -> i64 {
    env_i64("QSTRM_STREAM_CHUNK_MB", 16, 1, 256) * 1024 * 1024
}
fn chunk_min_size() -> i64 {
    (2 * 1024 * 1024).min(stream_chunk_max())
}
fn chunk_start_size() -> i64 {
    (4 * 1024 * 1024)
        .min(stream_chunk_max())
        .max(chunk_min_size())
}
fn chunk_log_all() -> bool {
    env_i64("QSTRM_STREAM_LOG_ALL", 0, 0, 1) == 1
}
fn slow_log_speed() -> f64 {
    env_i64("QSTRM_STREAM_SLOW_LOG_KBPS", 800, 0, 102400) as f64 * 1024.0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeSpec {
    pub has_range: bool,
    pub start: i64,
    pub end: i64,
    pub fallback: bool,
}
pub fn parse_range_header(h: &str) -> RangeSpec {
    let h = h.trim();
    if h.is_empty() {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: false,
        };
    }
    let Some(spec) = h.strip_prefix("bytes=") else {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    };
    if spec.contains(',') {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    }
    let Some((a, b)) = spec.split_once('-') else {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    };
    let Ok(start) = a.trim().parse::<i64>() else {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    };
    if start < 0 {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    }
    if b.trim().is_empty() {
        return RangeSpec {
            has_range: true,
            start,
            end: -1,
            fallback: false,
        };
    }
    let Ok(end) = b.trim().parse::<i64>() else {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    };
    if end < start {
        return RangeSpec {
            has_range: false,
            start: 0,
            end: -1,
            fallback: true,
        };
    }
    RangeSpec {
        has_range: true,
        start,
        end,
        fallback: false,
    }
}
pub fn parse_content_range_total(cr: &str) -> Option<i64> {
    cr.trim()
        .strip_prefix("bytes ")?
        .rsplit_once('/')?
        .1
        .trim()
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
}
pub fn parse_content_range_start(cr: &str) -> Option<i64> {
    cr.trim()
        .strip_prefix("bytes ")?
        .split_once('-')?
        .0
        .trim()
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0)
}
pub fn parse_unsatisfied_total(cr: &str) -> Option<i64> {
    cr.trim()
        .strip_prefix("bytes */")?
        .trim()
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
}
pub fn parse_retry_after(h: &str) -> Option<Duration> {
    let t = h.trim();
    if t.is_empty() {
        return None;
    }
    if let Ok(s) = t.parse::<u64>() {
        return if s > 0 {
            Some(Duration::from_secs(s))
        } else {
            None
        };
    }
    httpdate::parse_http_date(t)
        .ok()?
        .duration_since(std::time::SystemTime::now())
        .ok()
        .filter(|d| !d.is_zero())
}
fn chunk_retry_delay(attempt: u32) -> Duration {
    Duration::from_millis((200u64 << attempt.min(4)).min(2000))
}
fn retry_delay(attempt: u32, hint: Option<Duration>) -> Duration {
    hint.map(|d| d.min(Duration::from_secs(30)))
        .filter(|d| !d.is_zero())
        .unwrap_or_else(|| chunk_retry_delay(attempt))
}

pub fn mime_by_ext(name: &str) -> &'static str {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "mkv" => "video/x-matroska",
        "mp4" | "m4v" => "video/mp4",
        "ts" | "m2ts" | "mts" | "tp" | "trp" => "video/mp2t",
        "avi" | "divx" => "video/x-msvideo",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        "flv" => "video/x-flv",
        "wmv" | "asf" => "video/x-ms-wmv",
        "mpg" | "mpeg" | "vob" => "video/mpeg",
        "rmvb" | "rm" => "application/vnd.rn-realmedia-vbr",
        "3gp" => "video/3gpp",
        _ => "application/octet-stream",
    }
}

pub async fn fetch_link(
    state: &Arc<AppState>,
    fid: &str,
    fresh: bool,
) -> Result<LinkEntry, QuarkError> {
    if !fresh {
        if let Some(e) = state.links.lock().unwrap().get(fid).cloned() {
            if e.expires.map(|t| Instant::now() < t).unwrap_or(false) {
                return Ok(e);
            }
        }
    }
    let u = state.quark().download_url(fid).await?;
    let e = LinkEntry {
        url: u,
        cookie: state.quark().cookie(),
        expires: Some(Instant::now() + Duration::from_secs(LINK_TTL_SECS)),
    };
    let mut m = state.links.lock().unwrap();
    if m.len() > 500 {
        m.retain(|_, v| v.expires.map(|t| Instant::now() < t).unwrap_or(false));
    }
    m.insert(fid.into(), e.clone());
    Ok(e)
}
fn link_expired_status(s: u16) -> bool {
    matches!(s, 401 | 403 | 410)
}
async fn refresh_link(
    state: &Arc<AppState>,
    fid: &str,
    old: &LinkEntry,
) -> Result<LinkEntry, QuarkError> {
    {
        let mut m = state.links.lock().unwrap();
        if m.get(fid).map(|x| x.url.as_str()) == Some(old.url.as_str()) {
            m.remove(fid);
        }
    }
    fetch_link(state, fid, true).await
}

async fn cdn_request(
    state: &Arc<AppState>,
    fid: &str,
    link: &mut LinkEntry,
    method: Method,
    hdr: HeaderMap,
    fresh: bool,
) -> Result<reqwest::Response, QuarkError> {
    for attempt in 0..2 {
        let resp = state
            .quark()
            .do_cdn(method.clone(), &link.url, &hdr, &link.cookie, fresh)
            .await?;
        if attempt == 0 && link_expired_status(resp.status().as_u16()) {
            *link = refresh_link(state, fid, link).await?;
            continue;
        }
        return Ok(resp);
    }
    Err(QuarkError::Other("刷新直链后仍未取到响应".into()))
}

pub async fn handle_stream(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    let raw_path = req.uri().path().to_string();
    let rest = raw_path.strip_prefix("/s/").unwrap_or("");
    let mut parts = rest.splitn(3, '/');
    let fid = parts.next().map(percent_decode).unwrap_or_default();
    let sig = parts.next().map(percent_decode).unwrap_or_default();
    let mut name = parts.next().map(percent_decode).unwrap_or_default();
    if fid.is_empty() || sig.is_empty() || !state.valid_sig(&fid, &sig) {
        return text_response(403, "播放地址无效或签名不匹配\n");
    }
    if state.quark().cookie().is_empty() {
        return text_response(
            503,
            "夸克账号尚未登录，请在 QuarkStrm 管理界面设置 Cookie\n",
        );
    }
    let ua = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let method = req.method().clone();
    let range_hdr = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let link = match fetch_link(&state, &fid, false).await {
        Ok(l) => l,
        Err(e) => return quark_err_plain(&e),
    };

    if state.st.config().play_mode == "redirect" {
        if method == Method::GET {
            let _ = state.begin_play(&fid, &name, "302 直连", 302, 0, 0, true, &ua);
        }
        return Response::builder()
            .status(302)
            .header(header::LOCATION, &link.url)
            .header("cache-control", "no-store")
            .body(Body::empty())
            .unwrap();
    }
    if name.is_empty() {
        name = fid.clone();
    }
    if method == Method::HEAD {
        return proxy_head(&state, &fid, &name, link).await;
    }
    let rg = parse_range_header(&range_hdr);
    if rg.fallback {
        return proxy_single(&state, &fid, &name, link, method, range_hdr, ua).await;
    }
    let parallel = env_i64("QSTRM_STREAM_PARALLEL", 1, 1, 16);
    if parallel > 1 {
        proxy_parallel(state, fid, name, link, rg, parallel as usize, ua).await
    } else {
        proxy_chunked(state, fid, name, link, rg, ua).await
    }
}

fn percent_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}
fn quark_err_plain(e: &QuarkError) -> Response {
    let code = if e.is_auth() { 400 } else { 502 };
    text_response(code, format!("{}\n", e))
}

async fn proxy_head(state: &Arc<AppState>, fid: &str, name: &str, mut link: LinkEntry) -> Response {
    let mut hdr = HeaderMap::new();
    hdr.insert(header::RANGE, "bytes=0-0".parse().unwrap());
    let Ok(resp) = cdn_request(state, fid, &mut link, Method::GET, hdr, true).await else {
        return text_response(502, "夸克 CDN 请求失败\n");
    };
    let st = resp.status().as_u16();
    if st != 206 && st != 200 {
        return text_response(502, format!("夸克 CDN 返回异常状态 {st}\n"));
    }
    let total = header_str(resp.headers(), header::CONTENT_RANGE)
        .and_then(|s| parse_content_range_total(&s))
        .or_else(|| {
            if resp.content_length().unwrap_or(0) > 0 {
                resp.content_length().map(|n| n as i64)
            } else {
                None
            }
        });
    let ct = header_str(resp.headers(), header::CONTENT_TYPE)
        .unwrap_or_else(|| mime_by_ext(name).into());
    let mut b = Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, ct)
        .header("accept-ranges", "bytes")
        .header("cache-control", "no-store");
    if let Some(t) = total {
        b = b.header(header::CONTENT_LENGTH, t.to_string());
    }
    if let Some(lm) = header_str(resp.headers(), header::LAST_MODIFIED) {
        b = b.header(header::LAST_MODIFIED, lm);
    }
    if let Some(et) = header_str(resp.headers(), header::ETAG) {
        b = b.header(header::ETAG, et);
    }
    b.body(Body::empty()).unwrap()
}

async fn proxy_single(
    state: &Arc<AppState>,
    fid: &str,
    name: &str,
    mut link: LinkEntry,
    method: Method,
    range_hdr: String,
    ua: String,
) -> Response {
    let mut hdr = HeaderMap::new();
    if !range_hdr.is_empty() {
        if let Ok(v) = range_hdr.parse() {
            hdr.insert(header::RANGE, v);
        }
    }
    let resp = match cdn_request(state, fid, &mut link, method.clone(), hdr, false).await {
        Ok(r) => r,
        Err(e) => return quark_err_plain(&e),
    };
    let st = resp.status().as_u16();
    let ct = header_str(resp.headers(), header::CONTENT_TYPE)
        .unwrap_or_else(|| mime_by_ext(name).into());
    let cr = header_str(resp.headers(), header::CONTENT_RANGE);
    let total = cr
        .as_deref()
        .and_then(parse_content_range_total)
        .or_else(|| {
            if st == 200 {
                resp.content_length().map(|n| n as i64)
            } else {
                None
            }
        })
        .unwrap_or(0);
    let start = cr
        .as_deref()
        .and_then(parse_content_range_start)
        .unwrap_or(0);
    let mut b = Response::builder()
        .status(st)
        .header(header::CONTENT_TYPE, ct)
        .header("cache-control", "no-store");
    for h in [
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::LAST_MODIFIED,
        header::ETAG,
    ] {
        if let Some(v) = header_str(resp.headers(), h.clone()) {
            b = b.header(h, v);
        }
    }
    if method == Method::HEAD || (st != 200 && st != 206) {
        return b.body(Body::empty()).unwrap();
    }
    let guard = state.begin_play(fid, name, "服务端代理", st, start, total, false, &ua);
    let s =
        futures_util::stream::unfold((resp, guard, start), |(mut resp, guard, pos)| async move {
            loop {
                match resp.chunk().await {
                    Ok(Some(bytes)) if bytes.is_empty() => continue,
                    Ok(Some(bytes)) => {
                        let n = bytes.len() as i64;
                        guard.progress(pos, n);
                        let np = pos + n;
                        return Some((Ok::<Bytes, std::io::Error>(bytes), (resp, guard, np)));
                    }
                    Ok(None) => return None,
                    Err(e) => return Some((Err(std::io::Error::other(e)), (resp, guard, pos))),
                }
            }
        });
    b.body(Body::from_stream(s)).unwrap()
}
fn header_str(h: &HeaderMap, k: header::HeaderName) -> Option<String> {
    h.get(k).and_then(|v| v.to_str().ok()).map(str::to_string)
}

struct Opened {
    resp: reqwest::Response,
    link: LinkEntry,
}
async fn open_chunk(
    state: &Arc<AppState>,
    fid: &str,
    mut link: LinkEntry,
    pos: i64,
    end: i64,
    size: i64,
) -> Result<Opened, String> {
    let mut last_err = "拉取失败".to_string();
    let mut hint: Option<Duration> = None;
    for attempt in 0..5u32 {
        if attempt > 0 {
            tokio::time::sleep(retry_delay(attempt - 1, hint)).await;
            hint = None;
        }
        let ce = (pos + size - 1).min(end);
        let mut hdr = HeaderMap::new();
        hdr.insert(header::RANGE, format!("bytes={pos}-{ce}").parse().unwrap());
        match state
            .quark()
            .do_cdn(Method::GET, &link.url, &hdr, &link.cookie, true)
            .await
        {
            Ok(resp) => {
                let st = resp.status().as_u16();
                if st == 206 {
                    if let Some(cr) = header_str(resp.headers(), header::CONTENT_RANGE) {
                        if parse_content_range_start(&cr) == Some(pos) {
                            return Ok(Opened { resp, link });
                        }
                    }
                    last_err = "Content-Range 起点不符".into();
                } else if st == 416 {
                    return Ok(Opened { resp, link });
                } else {
                    hint = header_str(resp.headers(), header::RETRY_AFTER)
                        .and_then(|s| parse_retry_after(&s));
                    last_err = format!("夸克 CDN 返回异常状态 {st}");
                }
            }
            Err(e) => last_err = e.to_string(),
        }
        if let Ok(nl) = refresh_link(state, fid, &link).await {
            link = nl;
        }
    }
    Err(last_err)
}

async fn probe_total(
    state: &Arc<AppState>,
    fid: &str,
    mut link: LinkEntry,
    pos: i64,
) -> Result<(i64, LinkEntry), String> {
    let mut last = "无法从夸克 CDN 响应解析文件总大小".to_string();
    let mut hint = None;
    for attempt in 0..5u32 {
        if attempt > 0 {
            tokio::time::sleep(retry_delay(attempt - 1, hint)).await;
            hint = None;
        }
        let mut hdr = HeaderMap::new();
        hdr.insert(header::RANGE, format!("bytes={pos}-{pos}").parse().unwrap());
        match state
            .quark()
            .do_cdn(Method::GET, &link.url, &hdr, &link.cookie, true)
            .await
        {
            Ok(resp) => {
                let st = resp.status().as_u16();
                let cr = header_str(resp.headers(), header::CONTENT_RANGE).unwrap_or_default();
                if st == 206 && parse_content_range_start(&cr) == Some(pos) {
                    if let Some(t) = parse_content_range_total(&cr).filter(|t| *t > 0) {
                        return Ok((t, link));
                    }
                } else if st == 416 {
                    if let Some(t) = parse_unsatisfied_total(&cr) {
                        return Ok((t, link));
                    }
                } else {
                    hint = header_str(resp.headers(), header::RETRY_AFTER)
                        .and_then(|s| parse_retry_after(&s));
                    last = format!("夸克 CDN 返回异常状态 {st}");
                }
            }
            Err(e) => last = e.to_string(),
        }
        if let Ok(nl) = refresh_link(state, fid, &link).await {
            link = nl;
        }
    }
    Err(last)
}
fn clamp_chunk(size: i64) -> i64 {
    size.clamp(chunk_min_size(), stream_chunk_max())
}
fn next_chunk_size(prev: i64, written: i64, elapsed: Duration) -> i64 {
    let secs = elapsed.as_secs_f64();
    if written <= 0 || secs <= 0.0 {
        return clamp_chunk(chunk_min_size());
    }
    let mut next = (written as f64 / secs * 3.0) as i64;
    if prev > 0 {
        next = next.min(prev * 4);
    }
    clamp_chunk(next)
}

async fn proxy_chunked(
    state: Arc<AppState>,
    fid: String,
    name: String,
    link: LinkEntry,
    rg: RangeSpec,
    ua: String,
) -> Response {
    let start = if rg.has_range { rg.start } else { 0 };
    let (total, link) = match probe_total(&state, &fid, link, start).await {
        Ok(v) => v,
        Err(e) => return text_response(502, format!("{e}\n")),
    };
    if start >= total {
        return Response::builder()
            .status(416)
            .header(header::CONTENT_RANGE, format!("bytes */{total}"))
            .body(Body::empty())
            .unwrap();
    }
    let end = if rg.has_range && rg.end >= 0 {
        rg.end.min(total - 1)
    } else {
        total - 1
    };
    let size = chunk_start_size();
    let first = match open_chunk(&state, &fid, link, start, end, size).await {
        Ok(o) => o,
        Err(e) => return text_response(502, format!("{e}\n")),
    };
    if first.resp.status().as_u16() != 206 {
        let st = first.resp.status().as_u16();
        return if st == 416 {
            Response::builder()
                .status(416)
                .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                .body(Body::empty())
                .unwrap()
        } else {
            text_response(502, format!("夸克 CDN 返回异常状态 {st}\n"))
        };
    }
    let ct = header_str(first.resp.headers(), header::CONTENT_TYPE)
        .unwrap_or_else(|| mime_by_ext(&name).into());
    let et = header_str(first.resp.headers(), header::ETAG);
    let lm = header_str(first.resp.headers(), header::LAST_MODIFIED);
    let guard = state.begin_play(
        &fid,
        &name,
        "服务端代理",
        if rg.has_range { 206 } else { 200 },
        start,
        total,
        false,
        &ua,
    );
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    let state_bg = state.clone();
    tokio::spawn(async move {
        produce_sequential(
            &state_bg,
            &fid,
            first,
            pos_range(start, end, size),
            end,
            tx,
            guard,
        )
        .await;
    });
    let mut b = Response::builder()
        .status(if rg.has_range { 206 } else { 200 })
        .header(header::CONTENT_TYPE, ct)
        .header("accept-ranges", "bytes")
        .header("content-length", (end - start + 1).to_string())
        .header("cache-control", "no-store");
    if rg.has_range {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    if let Some(v) = et {
        b = b.header(header::ETAG, v);
    }
    if let Some(v) = lm {
        b = b.header(header::LAST_MODIFIED, v);
    }
    b.body(Body::from_stream(
        tokio_stream::wrappers::ReceiverStream::new(rx),
    ))
    .unwrap()
}
fn pos_range(start: i64, _end: i64, size: i64) -> (i64, i64) {
    (start, size)
}

async fn produce_sequential(
    state: &Arc<AppState>,
    fid: &str,
    first: Opened,
    pos_size: (i64, i64),
    end: i64,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    guard: super::PlayGuard,
) {
    let (mut pos, mut size) = pos_size;
    let mut cur = first;
    let (mut stalls, mut slow_runs) = (0u32, 0u32);
    loop {
        let need = (end - pos + 1).min(size);
        if need <= 0 {
            break;
        }
        let t0 = Instant::now();
        let mut resp = cur.resp;
        let written_total =
            read_chunk_stream(&mut resp, need, pos, slow_runs < 8, &tx, &guard).await;
        let written = written_total.written;
        let aborted = written_total.aborted;
        let elapsed = t0.elapsed();
        let speed = if elapsed.as_secs_f64() > 0.0 {
            written as f64 / elapsed.as_secs_f64()
        } else {
            0.0
        };
        if should_log_chunk(written, elapsed, aborted) {
            tracing::info!(
                fid,
                pos,
                written,
                elapsed_ms = elapsed.as_millis() as u64,
                aborted,
                speed_mbps = format_args!("{:.2}", speed / 1048576.0),
                "代理分块拉流"
            );
        }
        if aborted {
            slow_runs += 1;
        } else if written > 0 && speed >= 300.0 * 1024.0 {
            slow_runs = 0;
        }
        pos += written;
        if pos > end || !written_total.receiver_open {
            break;
        }
        if written > 0 {
            stalls = 0;
        } else {
            stalls += 1;
            if stalls > 6 {
                break;
            }
            tokio::time::sleep(chunk_retry_delay(stalls - 1)).await;
        }
        size = next_chunk_size(size, written, elapsed);
        cur = match open_chunk(state, fid, cur.link, pos, end, size).await {
            Ok(o) if o.resp.status().as_u16() == 206 => o,
            _ => break,
        };
    }
}

struct ReadOut {
    written: i64,
    aborted: bool,
    receiver_open: bool,
}
async fn read_chunk_stream(
    resp: &mut reqwest::Response,
    need: i64,
    start_pos: i64,
    watch: bool,
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    guard: &super::PlayGuard,
) -> ReadOut {
    let started = Instant::now();
    let mut last_data = Instant::now();
    let (mut total, mut win_bytes) = (0i64, 0i64);
    let mut win_start = Instant::now();
    while total < need {
        let fut = resp.chunk();
        tokio::pin!(fut);
        loop {
            match tokio::time::timeout(Duration::from_millis(500), &mut fut).await {
                Ok(Ok(Some(bytes))) => {
                    if bytes.is_empty() {
                        break;
                    }
                    let remain = need - total;
                    let n = (bytes.len() as i64).min(remain);
                    let out = if (n as usize) == bytes.len() {
                        bytes
                    } else {
                        bytes.slice(..n as usize)
                    };
                    if tx.send(Ok(out)).await.is_err() {
                        return ReadOut {
                            written: total + n,
                            aborted: false,
                            receiver_open: false,
                        };
                    }
                    guard.progress(start_pos + total, n);
                    total += n;
                    last_data = Instant::now();
                    break;
                }
                Ok(Ok(None)) => {
                    return ReadOut {
                        written: total,
                        aborted: false,
                        receiver_open: true,
                    };
                }
                Ok(Err(_)) => {
                    return ReadOut {
                        written: total,
                        aborted: false,
                        receiver_open: true,
                    };
                }
                Err(_) => {
                    if watch {
                        let idle = last_data.elapsed();
                        if (total > 0 && idle > Duration::from_secs(5))
                            || (total == 0 && started.elapsed() > Duration::from_secs(10))
                        {
                            return ReadOut {
                                written: total,
                                aborted: true,
                                receiver_open: true,
                            };
                        }
                        if win_start.elapsed() >= Duration::from_secs(3) {
                            let speed =
                                (total - win_bytes) as f64 / win_start.elapsed().as_secs_f64();
                            win_start = Instant::now();
                            win_bytes = total;
                            if total > 0 && speed < 300.0 * 1024.0 {
                                return ReadOut {
                                    written: total,
                                    aborted: true,
                                    receiver_open: true,
                                };
                            }
                        }
                    }
                    continue;
                }
            }
        }
    }
    ReadOut {
        written: total,
        aborted: false,
        receiver_open: true,
    }
}
fn should_log_chunk(written: i64, elapsed: Duration, aborted: bool) -> bool {
    if chunk_log_all() || aborted || written <= 0 {
        return true;
    }
    let s = slow_log_speed();
    s > 0.0 && elapsed.as_secs_f64() > 0.0 && (written as f64 / elapsed.as_secs_f64()) < s
}

// 可选并行预取：仅在 QSTRM_STREAM_PARALLEL > 1 时启用，批次内并发拉取，严格按序发给播放器。
#[allow(clippy::type_complexity)]
async fn proxy_parallel(
    state: Arc<AppState>,
    fid: String,
    name: String,
    link: LinkEntry,
    rg: RangeSpec,
    nconn: usize,
    ua: String,
) -> Response {
    let start = if rg.has_range { rg.start } else { 0 };
    let (total, link) = match probe_total(&state, &fid, link, start).await {
        Ok(v) => v,
        Err(e) => return text_response(502, format!("{e}\n")),
    };
    if start >= total {
        return Response::builder()
            .status(416)
            .header(header::CONTENT_RANGE, format!("bytes */{total}"))
            .body(Body::empty())
            .unwrap();
    }
    let end = if rg.has_range && rg.end >= 0 {
        rg.end.min(total - 1)
    } else {
        total - 1
    };
    let size = (4 * 1024 * 1024i64).min(stream_chunk_max()).max(1);
    let guard = state.begin_play(
        &fid,
        &name,
        "服务端代理(并行)",
        if rg.has_range { 206 } else { 200 },
        start,
        total,
        false,
        &ua,
    );
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    tokio::spawn(async move {
        let mut pos = start;
        let g = guard;
        let mut buf_pos = start;
        let mut cur_link = link;
        let mut fetch_map: std::collections::BTreeMap<
            i64,
            std::pin::Pin<Box<dyn Future<Output = (i64, Vec<u8>, LinkEntry)> + Send>>,
        > = std::collections::BTreeMap::new();
        while pos <= end {
            while fetch_map.len() < nconn && buf_pos <= end {
                let st = buf_pos;
                let ed = (pos_end(buf_pos, size)).min(end);
                let stc = state.clone();
                let f_id = fid.clone();
                let lk = cur_link.clone();
                fetch_map.insert(
                    st,
                    Box::pin(async move {
                        let mut cur = lk;
                        for a in 0..5u32 {
                            if a > 0 {
                                tokio::time::sleep(chunk_retry_delay(a - 1)).await;
                            }
                            let mut hdr = HeaderMap::new();
                            hdr.insert(header::RANGE, format!("bytes={st}-{ed}").parse().unwrap());
                            if let Ok(r) = stc
                                .quark()
                                .do_cdn(Method::GET, &cur.url, &hdr, &cur.cookie, true)
                                .await
                            {
                                if r.status().as_u16() == 206 {
                                    if let Ok(b) = r.bytes().await {
                                        return (st, b.to_vec(), cur);
                                    }
                                }
                            }
                            if let Ok(nl) = refresh_link(&stc, &f_id, &cur).await {
                                cur = nl;
                            }
                        }
                        (st, Vec::new(), cur)
                    }),
                );
                buf_pos += size;
            }
            let Some((_, fut)) = fetch_map.pop_first() else {
                break;
            };
            let (_, data, lk) = fut.await;
            cur_link = lk;
            if data.is_empty() {
                break;
            }
            for chunk in data.chunks(65536) {
                if tx.send(Ok(Bytes::copy_from_slice(chunk))).await.is_err() {
                    return;
                }
                g.progress(pos, chunk.len() as i64);
                pos += chunk.len() as i64;
            }
        }
    });
    let mut b = Response::builder()
        .status(if rg.has_range { 206 } else { 200 })
        .header(header::CONTENT_TYPE, mime_by_ext(&name))
        .header("accept-ranges", "bytes")
        .header("content-length", (end - start + 1).to_string())
        .header("cache-control", "no-store");
    if rg.has_range {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    b.body(Body::from_stream(
        tokio_stream::wrappers::ReceiverStream::new(rx),
    ))
    .unwrap()
}
fn pos_end(pos: i64, size: i64) -> i64 {
    pos + size - 1
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ranges_and_retry_after() {
        assert_eq!(
            parse_range_header("bytes=0-19"),
            RangeSpec {
                has_range: true,
                start: 0,
                end: 19,
                fallback: false
            }
        );
        assert!(parse_range_header("bytes=-500").fallback);
        assert!(parse_range_header("bytes=1-2,4-5").fallback);
        assert_eq!(parse_content_range_total("bytes 0-1023/12345"), Some(12345));
        assert_eq!(parse_retry_after("5"), Some(Duration::from_secs(5)));
        assert_eq!(parse_retry_after("0"), None);
    }
}
