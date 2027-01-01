use super::{AppState, LinkEntry, text_response};
use crate::quark::QuarkError;
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, Request, header},
    response::Response,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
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
fn slow_abort_bps() -> f64 {
    env_i64("QSTRM_STREAM_ABORT_KBPS", 512, 0, 102400) as f64 * 1024.0
}

#[derive(Debug, Clone, Copy)]
struct ConcurrentParams {
    nconn: usize,
    chunk_size: i64,
    readahead_bytes: i64,
    slow_abort_bps: f64,
}
fn default_concurrent_params(nconn: i64) -> ConcurrentParams {
    ConcurrentParams {
        nconn: (nconn as usize).clamp(1, 16),
        chunk_size: env_i64("QSTRM_STREAM_PARALLEL_CHUNK_MB", 4, 2, 32) * 1024 * 1024,
        readahead_bytes: env_i64("QSTRM_STREAM_READAHEAD_MB", 32, 4, 512) * 1024 * 1024,
        slow_abort_bps: slow_abort_bps(),
    }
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
    // 单飞去重：并发 worker 同时发现直链过期/需要强刷时，串行进入并在锁内复查缓存，避免并发狂刷 download_url
    let _api_mu = state.link_fetch_mu.lock().await;
    if !fresh {
        if let Some(e) = state.links.lock().unwrap().get(fid).cloned() {
            if e.expires.map(|t| Instant::now() < t).unwrap_or(false) {
                return Ok(e);
            }
        }
    }
    fetch_link_locked(state, fid).await
}

async fn fetch_link_locked(state: &Arc<AppState>, fid: &str) -> Result<LinkEntry, QuarkError> {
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
    let _api_mu = state.link_fetch_mu.lock().await;
    // 其它 worker 已经把同一条旧直链换成新直链且仍有效时，直接复用，不再调 API
    if let Some(e) = state.links.lock().unwrap().get(fid).cloned() {
        if e.url != old.url && e.expires.map(|t| Instant::now() < t).unwrap_or(false) {
            return Ok(e);
        }
    }
    {
        let mut m = state.links.lock().unwrap();
        if m.get(fid).map(|x| x.url.as_str()) == Some(old.url.as_str()) {
            m.remove(fid);
        }
    }
    fetch_link_locked(state, fid).await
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
    if state.st.config().play_mode == "hls" {
        if name.is_empty() {
            name = fid.clone();
        }
        let clean_name = name.strip_suffix(".m3u8").unwrap_or(&name).to_string();
        let base = state.ensure_base_url(&req);
        let is_head = method == Method::HEAD;
        return super::hls::serve_playlist(&state, base, &fid, &sig, &clean_name, &ua, is_head)
            .await;
    }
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
    let parallel = env_i64("QSTRM_STREAM_PARALLEL", 3, 1, 16);
    if parallel > 1 {
        proxy_concurrent(
            state,
            fid,
            name,
            link,
            rg,
            default_concurrent_params(parallel),
            ua,
        )
        .await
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
        let mut resp = cur.resp;
        let written_total = read_chunk_stream(
            &mut resp,
            need,
            pos,
            slow_runs < 8,
            &tx,
            &guard,
            slow_abort_bps(),
        )
        .await;
        let written = written_total.written;
        let aborted = written_total.aborted;
        let elapsed = written_total.net_dur;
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
    /// 纯网络读取耗时（不含等待客户端接收的背压时间）
    net_dur: Duration,
}
async fn read_chunk_stream(
    resp: &mut reqwest::Response,
    need: i64,
    start_pos: i64,
    watch: bool,
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    guard: &super::PlayGuard,
    slow_abort_bps: f64,
) -> ReadOut {
    let started = Instant::now();
    let mut last_data = Instant::now();
    let (mut total, mut win_bytes) = (0i64, 0i64);
    let mut net_dur = Duration::ZERO;
    let mut win_net_dur = Duration::ZERO;
    while total < need {
        let fut = resp.chunk();
        tokio::pin!(fut);
        loop {
            let t0 = Instant::now();
            let r = tokio::time::timeout(Duration::from_millis(500), &mut fut).await;
            let dt = t0.elapsed();
            net_dur += dt;
            win_net_dur += dt;
            let mut one_done = false;
            match r {
                Ok(Ok(Some(bytes))) => {
                    one_done = true;
                    if !bytes.is_empty() {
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
                                net_dur,
                            };
                        }
                        guard.progress(start_pos + total, n);
                        total += n;
                        last_data = Instant::now();
                    }
                }
                Ok(Ok(None)) => {
                    return ReadOut {
                        written: total,
                        aborted: total < need,
                        receiver_open: true,
                        net_dur,
                    };
                }
                Ok(Err(_)) => {
                    return ReadOut {
                        written: total,
                        aborted: total < need,
                        receiver_open: true,
                        net_dur,
                    };
                }
                Err(_) => {}
            }
            if watch {
                let idle = last_data.elapsed();
                if (total > 0 && idle > Duration::from_secs(5))
                    || (total == 0 && started.elapsed() > Duration::from_secs(10))
                {
                    return ReadOut {
                        written: total,
                        aborted: true,
                        receiver_open: true,
                        net_dur,
                    };
                }
                if win_net_dur >= Duration::from_secs(3) {
                    let speed = win_bytes as f64 / win_net_dur.as_secs_f64();
                    let had_traffic = win_bytes > 0;
                    win_bytes = 0;
                    win_net_dur = Duration::ZERO;
                    if had_traffic && slow_abort_bps > 0.0 && speed < slow_abort_bps {
                        return ReadOut {
                            written: total,
                            aborted: true,
                            receiver_open: true,
                            net_dur,
                        };
                    }
                }
            }
            // 本次 chunk future 已完成（或空片）：需要外层重新取下一 chunk
            if one_done {
                break;
            }
        }
    }
    ReadOut {
        written: total,
        aborted: false,
        receiver_open: true,
        net_dur,
    }
}
fn should_log_chunk(written: i64, elapsed: Duration, aborted: bool) -> bool {
    if chunk_log_all() || aborted || written <= 0 {
        return true;
    }
    let s = slow_log_speed();
    s > 0.0 && elapsed.as_secs_f64() > 0.0 && (written as f64 / elapsed.as_secs_f64()) < s
}

// 真并发预取管道（默认 QSTRM_STREAM_PARALLEL=3）：
// - 多 worker 真正并发领取互不重叠的封闭分块区间，边下边按精确字节偏移写入有序缓冲；
// - 发送循环严格按 deliver_pos 顺序流式推给客户端（首段到达即发，无需等整块下完）；
// - 预读窗口背压（默认 32MiB）+ JoinSet 取消联动：客户端断开/暂停即停止拉流，绝不后台偷跑流量。

struct ConcShared {
    next_fetch: AtomicI64,
    buffered: AtomicI64,
    map: StdMutex<BTreeMap<i64, Bytes>>,
    notify: tokio::sync::Notify,
    fatal: StdMutex<Option<String>>,
}

async fn proxy_concurrent(
    state: Arc<AppState>,
    fid: String,
    name: String,
    link: LinkEntry,
    rg: RangeSpec,
    params: ConcurrentParams,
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
    let first = match open_chunk(&state, &fid, link, start, end, params.chunk_size).await {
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
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    tokio::spawn(run_concurrent_pipe(
        state,
        PipeJob {
            fid,
            start,
            end,
            params,
            first,
            guard,
        },
        tx,
    ));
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

struct PipeJob {
    fid: String,
    start: i64,
    end: i64,
    params: ConcurrentParams,
    first: Opened,
    guard: super::PlayGuard,
}

async fn run_concurrent_pipe(
    state: Arc<AppState>,
    job: PipeJob,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) {
    let PipeJob {
        fid,
        start,
        end,
        params,
        first,
        guard,
    } = job;
    let first_end = (start + params.chunk_size - 1).min(end);
    let shared = Arc::new(ConcShared {
        next_fetch: AtomicI64::new(first_end + 1),
        buffered: AtomicI64::new(0),
        map: StdMutex::new(BTreeMap::new()),
        notify: tokio::sync::Notify::new(),
        fatal: StdMutex::new(None),
    });
    let mut workers = tokio::task::JoinSet::new();
    let mut first_resp = Some(first.resp);
    for i in 0..params.nconn {
        let stc = state.clone();
        let f = fid.clone();
        let sh = shared.clone();
        let p = params;
        let assigned_first = if i == 0 {
            Some((start, first_end, first_resp.take().unwrap()))
        } else {
            None
        };
        workers.spawn(async move {
            let r = conc_worker(stc, &f, &sh, end, p, assigned_first).await;
            if let Err(e) = &r {
                let mut fg = sh.fatal.lock().unwrap();
                if fg.is_none() {
                    *fg = Some(e.clone());
                }
            }
            sh.notify.notify_waiters();
            r
        });
    }
    drop(first_resp);

    let mut deliver_pos = start;
    'outer: loop {
        if deliver_pos > end || tx.is_closed() {
            break;
        }
        let fatal_err = { shared.fatal.lock().unwrap().clone() };
        if let Some(err) = fatal_err {
            let _ = tx
                .send(Err(std::io::Error::other(format!("并发拉流中断: {err}"))))
                .await;
            break;
        }
        let popped = {
            let mut m = shared.map.lock().unwrap();
            match m.pop_first() {
                Some((k, b)) if k == deliver_pos => Some(b),
                Some((k, b)) => {
                    m.insert(k, b);
                    None
                }
                None => None,
            }
        };
        match popped {
            Some(b) => {
                let n = b.len() as i64;
                guard.progress(deliver_pos, n);
                deliver_pos += n;
                if tx.send(Ok(b)).await.is_err() {
                    break 'outer;
                }
                shared.buffered.fetch_sub(n, Ordering::Relaxed);
                shared.notify.notify_waiters();
            }
            None => {
                tokio::select! {
                    _ = tx.closed() => break 'outer,
                    _ = shared.notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            }
        }
    }
    // 客户端断开/流结束/出错：统一取消所有正在拉流的 worker，立即关闭全部 CDN 连接
    workers.abort_all();
    while workers.join_next().await.is_some() {}
}

async fn conc_worker(
    state: Arc<AppState>,
    fid: &str,
    shared: &Arc<ConcShared>,
    end: i64,
    params: ConcurrentParams,
    assigned_first: Option<(i64, i64, reqwest::Response)>,
) -> Result<(), String> {
    if let Some((cs, ce, resp)) = assigned_first {
        conc_fetch_block(
            &state,
            fid,
            cs,
            ce,
            Some(resp),
            shared,
            params.slow_abort_bps,
        )
        .await?;
    }
    loop {
        // 预读窗口背压：未交付给客户端的字节达到上限时，停止领取新块等待消费释放空间
        while shared.buffered.load(Ordering::Relaxed) >= params.readahead_bytes {
            if shared.fatal.lock().unwrap().is_some() {
                return Ok(());
            }
            tokio::select! {
                _ = shared.notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
        let cs = shared
            .next_fetch
            .fetch_add(params.chunk_size, Ordering::Relaxed);
        if cs > end {
            return Ok(());
        }
        let ce = (cs + params.chunk_size - 1).min(end);
        conc_fetch_block(&state, fid, cs, ce, None, shared, params.slow_abort_bps).await?;
    }
}

async fn conc_fetch_block(
    state: &Arc<AppState>,
    fid: &str,
    cs: i64,
    ce: i64,
    first_resp: Option<reqwest::Response>,
    shared: &Arc<ConcShared>,
    slow_abort_bps: f64,
) -> Result<(), String> {
    let mut pos = cs;
    let mut pre = first_resp;
    let mut fail_streak = 0u32;
    while pos <= ce {
        let mut resp = if let Some(r) = pre.take() {
            r
        } else {
            let link = fetch_link(state, fid, false)
                .await
                .map_err(|e| e.to_string())?;
            let opened = open_chunk(state, fid, link, pos, ce, ce - pos + 1)
                .await
                .map_err(|e| format!("分块 {cs} 连接失败: {e}"))?;
            if opened.resp.status().as_u16() != 206 {
                return Err(format!(
                    "分块 {cs} 重连后状态码 {} 异常",
                    opened.resp.status()
                ));
            }
            opened.resp
        };
        let conn_start = Instant::now();
        let mut last_data = Instant::now();
        let mut written_conn: i64 = 0;
        let mut net_dur = Duration::ZERO;
        let (mut win_bytes, mut win_net_dur) = (0i64, Duration::ZERO);
        let mut interrupted = false;
        let pos_at_start = pos;

        'read: while pos <= ce {
            let fut = resp.chunk();
            tokio::pin!(fut);
            loop {
                let t0 = Instant::now();
                let r = tokio::time::timeout(Duration::from_millis(500), &mut fut).await;
                let dt = t0.elapsed();
                net_dur += dt;
                win_net_dur += dt;
                let mut one_done = false;
                match r {
                    Ok(Ok(Some(bytes))) => {
                        one_done = true;
                        if !bytes.is_empty() {
                            let remain = ce - pos + 1;
                            let n = (bytes.len() as i64).min(remain);
                            let out = if (n as usize) == bytes.len() {
                                bytes
                            } else {
                                bytes.slice(..n as usize)
                            };
                            shared.map.lock().unwrap().insert(pos, out);
                            shared.buffered.fetch_add(n, Ordering::Relaxed);
                            shared.notify.notify_waiters();
                            pos += n;
                            written_conn += n;
                            win_bytes += n;
                            last_data = Instant::now();
                        }
                    }
                    Ok(Ok(None)) => {
                        // 封闭 Range 未收满就 EOF：断点续拉剩余部分，不跳过缺口
                        interrupted = true;
                        break 'read;
                    }
                    Ok(Err(_)) => {
                        interrupted = true;
                        break 'read;
                    }
                    Err(_) => {}
                }
                // 每轮循环（包括收到数据的轮次）都执行看门狗，杜绝细水长流绕过检测
                let idle = last_data.elapsed();
                if (written_conn > 0 && idle > Duration::from_secs(5))
                    || (written_conn == 0 && conn_start.elapsed() > Duration::from_secs(10))
                {
                    interrupted = true;
                    break 'read;
                }
                if win_net_dur >= Duration::from_secs(3) {
                    let spd = win_bytes as f64 / win_net_dur.as_secs_f64();
                    let had = win_bytes > 0;
                    win_bytes = 0;
                    win_net_dur = Duration::ZERO;
                    if had && slow_abort_bps > 0.0 && spd < slow_abort_bps {
                        interrupted = true;
                        break 'read;
                    }
                }
                if one_done {
                    break;
                }
            }
        }
        drop(resp);
        let speed = if net_dur.as_secs_f64() > 0.0 {
            written_conn as f64 / net_dur.as_secs_f64()
        } else {
            0.0
        };
        if should_log_chunk(written_conn, net_dur, interrupted) {
            tracing::info!(
                fid,
                pos = pos_at_start,
                written = written_conn,
                elapsed_ms = net_dur.as_millis() as u64,
                aborted = interrupted,
                speed_mbps = format_args!("{:.2}", speed / 1048576.0),
                "代理分块拉流"
            );
        }
        if pos > ce {
            return Ok(());
        }
        if pos > pos_at_start {
            fail_streak = 0;
        } else {
            fail_streak += 1;
        }
        if fail_streak >= 8 {
            return Err(format!("分块起始 {pos} 连续 {fail_streak} 次重拉无数据"));
        }
        if fail_streak >= 2 {
            if let Ok(lk) = fetch_link(state, fid, false).await {
                let _ = refresh_link(state, fid, &lk).await;
            }
        }
        tokio::time::sleep(chunk_retry_delay((fail_streak.saturating_sub(1)).min(4))).await;
    }
    Ok(())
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
