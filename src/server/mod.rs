use crate::quark::{Client, Endpoints};
use crate::store::{AccountInfo, PlayRecord, Store, now_ms, random_hex};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderValue, Method, Request, header},
    middleware::{Next, from_fn_with_state},
    response::Response,
    routing::any,
};
use hmac::{Hmac, Mac};
use serde_json::json;
use sha2::Sha256;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock, atomic::AtomicBool};
use std::time::{Duration, Instant};

mod api;
mod hls;
mod scrape_jobs;
mod stream;

#[derive(Clone)]
pub struct Options {
    pub data_dir: PathBuf,
    pub strm_dir: PathBuf,
    pub version: String,
    pub quark_endpoints: Endpoints,
    pub disable_auto_sync: bool,
}

#[derive(Clone, Default)]
pub struct LinkEntry {
    pub url: String,
    pub cookie: String,
    pub expires: Option<Instant>,
}
struct PlaySession {
    fid: String,
    name: String,

    at_ms: i64,
    last_activity: Instant,
    completed: bool,
    completed_at: Option<Instant>,
    total: i64,
    covered: i64,
    spans: Vec<(i64, i64)>,
}
struct ProbeEntry {
    has_video: bool,
    at: Instant,
}
struct Level2Entry {
    level2: bool,
    at: Instant,
}
struct DirChildrenEntry {
    fids: Vec<String>,
    at: Instant,
}
struct FileCountEntry {
    file_count: usize,
    at: Instant,
}
struct FileFailEntry {
    at: Instant,
    /// true = 登录失效/限流风控类失败（冷却 180s）；false = 普通失败（冷却 45s）
    long: bool,
}
pub struct PendingScrape {
    pub libs: Vec<crate::store::Library>,
    pub key: String,
    pub force: bool,
}

pub struct AppState {
    pub st: Store,
    pub opt: Options,
    pub q: RwLock<Arc<Client>>,
    pub stream_key: String,
    pub links: Mutex<HashMap<String, LinkEntry>>,
    pub link_fetch_mu: tokio::sync::Mutex<()>,
    plays: Mutex<HashMap<String, Arc<Mutex<PlaySession>>>>,
    probes: Mutex<HashMap<String, ProbeEntry>>,
    level2_cache: Mutex<HashMap<String, Level2Entry>>,
    dir_children: Mutex<HashMap<String, DirChildrenEntry>>,
    file_counts: Mutex<HashMap<String, FileCountEntry>>,
    file_count_inflight: Arc<Mutex<HashSet<String>>>,
    file_count_fail: Mutex<HashMap<String, FileFailEntry>>,
    probe_sem: Arc<tokio::sync::Semaphore>,
    pub syncing: AtomicBool,
    pub sync_mu: Arc<tokio::sync::Mutex<()>>,
    pub scrape_mu: Arc<tokio::sync::Mutex<()>>,
    pub scraping: AtomicBool,
    pub scrape_q: Mutex<VecDeque<PendingScrape>>,
}

impl AppState {
    pub fn new(opt: Options) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&opt.data_dir)?;
        std::fs::create_dir_all(&opt.strm_dir)?;
        let st = Store::open(&opt.data_dir, &opt.strm_dir)?;
        let cfg = st.config();
        let cookie = if cfg.cookie_enc.is_empty() {
            String::new()
        } else {
            st.decrypt(&cfg.cookie_enc).unwrap_or_default()
        };
        let st_cb = st.clone();
        let cb = Arc::new(move |c: String| {
            let enc = st_cb.encrypt(&c).unwrap_or_default();
            let _ = st_cb.update(|cfg| {
                cfg.cookie_enc = enc;
                Ok(())
            });
        });
        let q = Client::new(&cookie, Some(cb));
        if !opt.quark_endpoints.pc.is_empty()
            || !opt.quark_endpoints.pan.is_empty()
            || !opt.quark_endpoints.uop.is_empty()
        {
            q.set_endpoints(opt.quark_endpoints.clone());
        }
        let q = Arc::new(q);
        let stream_key = if cfg.stream_key.trim().is_empty() {
            let k = random_hex(24);
            let _ = st.update(|c| {
                c.stream_key = k.clone();
                Ok(())
            });
            k
        } else {
            cfg.stream_key
        };
        Ok(Self {
            st,
            opt,
            q: RwLock::new(q),
            stream_key,
            links: Mutex::new(HashMap::new()),
            link_fetch_mu: tokio::sync::Mutex::new(()),
            plays: Mutex::new(HashMap::new()),
            probes: Mutex::new(HashMap::new()),
            level2_cache: Mutex::new(HashMap::new()),
            dir_children: Mutex::new(HashMap::new()),
            file_counts: Mutex::new(HashMap::new()),
            file_count_inflight: Arc::new(Mutex::new(HashSet::new())),
            file_count_fail: Mutex::new(HashMap::new()),
            probe_sem: Arc::new(tokio::sync::Semaphore::new(3)),
            syncing: AtomicBool::new(false),
            sync_mu: Arc::new(tokio::sync::Mutex::new(())),
            scrape_mu: Arc::new(tokio::sync::Mutex::new(())),
            scraping: AtomicBool::new(false),
            scrape_q: Mutex::new(VecDeque::new()),
        })
    }
    pub fn quark(&self) -> Arc<Client> {
        self.q.read().unwrap().clone()
    }
    pub fn replace_quark(&self, q: Arc<Client>) {
        *self.q.write().unwrap() = q;
    }

    pub async fn save_cookie(&self, raw: &str) -> Result<crate::quark::Account, String> {
        let norm = crate::quark::normalize_cookie(raw);
        if norm.is_empty() {
            return Err("Cookie 不能为空".into());
        }
        let tmp = crate::quark::Client::new(&norm, None);
        tmp.set_endpoints(self.quark().endpoints());
        match tmp.account().await {
            Ok(acc) => {
                let q = self.quark();
                q.set_cookie(&tmp.cookie());
                let enc = self
                    .st
                    .encrypt(tmp.cookie().as_str())
                    .map_err(|e| e.to_string())?;
                let ai = AccountInfo {
                    nickname: acc.nickname.clone(),
                    avatar: acc.avatar.clone(),
                    ok: true,
                    error: String::new(),
                    checked_at: now_ms(),
                };
                self.st
                    .update(|c| {
                        c.cookie_enc = enc;
                        c.account = Some(ai);
                        Ok(())
                    })
                    .map_err(|e| e.to_string())?;
                Ok(acc)
            }
            Err(e) => Err(if e.is_auth() {
                "夸克 Cookie 无效或已失效，请检查后重试".into()
            } else {
                e.to_string()
            }),
        }
    }

    pub fn stream_sig(&self, fid: &str) -> String {
        let mut mac = <Hmac<Sha256>>::new_from_slice(self.stream_key.as_bytes()).expect("hmac key");
        mac.update(format!("stream:{fid}").as_bytes());
        hex::encode(mac.finalize().into_bytes())[..24].to_string()
    }
    pub fn valid_sig(&self, fid: &str, sig: &str) -> bool {
        let want = self.stream_sig(fid);
        let got = sig.trim().to_ascii_lowercase();
        // 常量时间比较
        use subtle::ConstantTimeEq;
        want.as_bytes().ct_eq(got.as_bytes()).into()
    }
    pub fn stream_url(&self, base: &str, fid: &str, name: &str) -> String {
        let base = base.trim_end_matches('/');
        let is_hls = self.st.config().play_mode == "hls";
        if name.is_empty() {
            if is_hls {
                return format!("{base}/s/{fid}/{}/index.m3u8", self.stream_sig(fid));
            }
            return format!("{base}/s/{fid}/{}", self.stream_sig(fid));
        }
        if is_hls {
            return format!(
                "{base}/s/{fid}/{}/{}.m3u8",
                self.stream_sig(fid),
                percent_encode_name(name)
            );
        }
        format!(
            "{base}/s/{fid}/{}/{}",
            self.stream_sig(fid),
            percent_encode_name(name)
        )
    }
    pub fn ensure_base_url(&self, req: &Request<Body>) -> String {
        let cfg = self.st.config();
        if !cfg.public_base_url.trim().is_empty() {
            return cfg.public_base_url.trim_end_matches('/').to_string();
        }
        let mut scheme = "http".to_string();
        if let Some(p) = req
            .headers()
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
        {
            if p == "https" || p == "http" {
                scheme = p.into();
            }
        }
        let mut host = req
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if let Some(h) = req
            .headers()
            .get("x-forwarded-host")
            .and_then(|v| v.to_str().ok())
        {
            if !h.is_empty() {
                host = h.into();
            }
        }
        if host.is_empty() {
            return String::new();
        }
        let base = format!("{scheme}://{host}");
        let _ = self.st.update(|c| {
            if c.public_base_url.is_empty() {
                c.public_base_url = base.clone();
            }
            Ok(())
        });
        base
    }

    pub fn find_library(&self, id: &str) -> Option<crate::store::Library> {
        self.st.config().libraries.into_iter().find(|l| l.id == id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn begin_play(
        self: &Arc<Self>,
        fid: &str,
        name: &str,
        mode: &str,
        status: u16,
        start: i64,
        total: i64,
        redirect: bool,
        ua: &str,
    ) -> PlayGuard {
        let now = Instant::now();
        let near_start = start >= 0 && start <= near_start_tol(total);
        let mut map = self.plays.lock().unwrap();
        map.retain(|_, ps| {
            now.duration_since(ps.lock().unwrap().last_activity)
                <= Duration::from_secs(6 * 3600 + 1800)
        });
        if let Some(ps_arc) = map.get(fid) {
            let mut ps = ps_arc.lock().unwrap();
            let idle = now.duration_since(ps.last_activity);
            let same = idle <= Duration::from_secs(6 * 3600)
                && !(ps.completed
                    && !redirect
                    && near_start
                    && ps
                        .completed_at
                        .map(|t| now.duration_since(t) > Duration::from_secs(2))
                        .unwrap_or(true))
                && !(near_start && idle > Duration::from_secs(30 * 60));
            if same {
                ps.last_activity = now;
                if ps.total <= 0 && total > 0 {
                    ps.total = total;
                }
                if ps.name.is_empty() && !name.is_empty() {
                    ps.name = name.into();
                }
                return PlayGuard {
                    ps: ps_arc.clone(),
                    st: self.st.clone(),
                };
            }
        }
        let at = now_ms();
        let ua_short: String = ua.chars().take(120).collect();
        self.st.add_play(PlayRecord {
            fid: fid.into(),
            name: name.into(),
            mode: mode.into(),
            ua: ua_short.clone(),
            at,
            status,
            completed: false,
        });
        let ps = Arc::new(Mutex::new(PlaySession {
            fid: fid.into(),
            name: name.into(),
            at_ms: at,
            last_activity: now,
            completed: false,
            completed_at: None,
            total,
            covered: 0,
            spans: Vec::new(),
        }));
        map.insert(fid.into(), ps.clone());
        PlayGuard {
            ps,
            st: self.st.clone(),
        }
    }
}

pub struct PlayGuard {
    ps: Arc<Mutex<PlaySession>>,
    st: Store,
}
impl PlayGuard {
    pub fn progress(&self, pos: i64, n: i64) {
        if n <= 0 || pos < 0 {
            return;
        }
        let mut p = self.ps.lock().unwrap();
        p.last_activity = Instant::now();
        let end = pos + n;
        p.spans.push((pos, end));
        p.spans.sort_by_key(|s| s.0);
        let mut merged: Vec<(i64, i64)> = Vec::new();
        for (s, e) in p.spans.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1 {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        p.covered = merged.iter().map(|(s, e)| e - s).sum();
        p.spans = merged;
        let just_done =
            !p.completed && p.total > 0 && (p.covered as f64) >= (p.total as f64) * 0.90;
        if just_done {
            p.completed = true;
            p.completed_at = Some(Instant::now());
        }
        let fid = p.fid.clone();
        let at = p.at_ms;
        drop(p);
        if just_done {
            self.st.mark_play_completed(&fid, at);
        }
    }
}

fn near_start_tol(total: i64) -> i64 {
    if total <= 0 {
        0
    } else {
        (total / 100).min(64 * 1024)
    }
}
pub fn percent_encode_name(name: &str) -> String {
    use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
    const SET: &AsciiSet = &CONTROLS
        .add(b' ')
        .add(b'"')
        .add(b'%')
        .add(b'\'')
        .add(b'#')
        .add(b'<')
        .add(b'>')
        .add(b'`')
        .add(b'{')
        .add(b'}')
        .add(b'/')
        .add(b'?')
        .add(b':');
    utf8_percent_encode(name, SET).to_string()
}

pub fn json_response<T: serde::Serialize>(status: u16, v: &T) -> Response {
    let body = serde_json::to_vec(v).unwrap_or_else(|_| {
        serde_json::to_vec(&serde_json::json!({"error":"序列化失败"})).unwrap_or_default()
    });
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(body))
        .unwrap()
}
pub fn err_json(status: u16, msg: impl Into<String>) -> Response {
    json_response(status, &json!({"error": msg.into()}))
}
pub fn text_response(status: u16, text: impl Into<String>) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(text.into()))
        .unwrap()
}
pub fn quark_err(e: &crate::quark::QuarkError) -> Response {
    if e.is_auth() {
        err_json(400, e.to_string())
    } else {
        err_json(502, e.to_string())
    }
}
pub fn query_map(req: &Request<Body>) -> HashMap<String, String> {
    req.uri()
        .query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default()
}
pub async fn body_json<T: serde::de::DeserializeOwned>(req: Request<Body>) -> Result<T, Response> {
    let b = to_bytes(req.into_body(), 2 << 20)
        .await
        .map_err(|_| err_json(400, "请求内容格式不正确"))?;
    serde_json::from_slice(&b).map_err(|_| err_json(400, "请求内容格式不正确"))
}
pub fn with_security_headers(mut res: Response) -> Response {
    let h = res.headers_mut();
    h.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    h.insert("x-frame-options", HeaderValue::from_static("SAMEORIGIN"));
    h.insert("referrer-policy", HeaderValue::from_static("same-origin"));
    res
}

pub fn build_router(state: Arc<AppState>) -> Router {
    async fn wrap_mw(
        axum::extract::State(state): axum::extract::State<Arc<AppState>>,
        req: Request<Body>,
        next: Next,
    ) -> Response {
        let path = req.uri().path().to_string();
        let is_api = path == "/api" || path.starts_with("/api/");
        let is_write = path.starts_with("/api/")
            && !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
        if is_write
            && req
                .headers()
                .get("x-requested-with")
                .and_then(|v| v.to_str().ok())
                != Some("quarkstrm")
        {
            return with_security_headers(err_json(
                403,
                "缺少请求标识 X-Requested-With: quarkstrm",
            ));
        }
        let _ = state;
        let mut res = with_security_headers(next.run(req).await);
        // API 响应禁止任何浏览器 / 代理缓存：多设备共用同一份 NAS 配置时每次都拿到最新值
        if is_api {
            res.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        }
        res
    }

    Router::new()
        .route("/", any(index_handler))
        .route("/app.js", any(static_handler))
        .route("/style.css", any(static_handler))
        .route("/vendor/qrcode.js", any(static_handler))
        .route("/logo.png", any(static_handler))
        .route("/logo.svg", any(static_handler))
        .route("/api", any(api::dispatch))
        .route("/api/{*path}", any(api::dispatch))
        .route("/s/{fid}", any(stream::handle_stream))
        .route("/s/{fid}/{*rest}", any(stream::handle_stream))
        .route("/hls-r/{fid}/{*rest}", any(hls::handle_segment))
        .with_state(state.clone())
        .layer(from_fn_with_state(state, wrap_mw))
}

async fn index_handler() -> Response {
    html_asset(include_bytes!("../../web/index.html"))
}
async fn static_handler(req: Request<Body>) -> Response {
    match req.uri().path() {
        "/app.js" => raw_asset(
            "application/javascript; charset=utf-8",
            include_bytes!("../../web/app.js"),
        ),
        "/style.css" => raw_asset(
            "text/css; charset=utf-8",
            include_bytes!("../../web/style.css"),
        ),
        "/vendor/qrcode.js" => raw_asset(
            "application/javascript; charset=utf-8",
            include_bytes!("../../web/vendor/qrcode.js"),
        ),
        "/logo.png" => raw_asset("image/png", include_bytes!("../../assets/logo.png")),
        "/logo.svg" => raw_asset("image/svg+xml", include_bytes!("../../assets/logo.svg")),
        _ => err_json(404, "页面不存在"),
    }
}
fn html_asset(b: &'static [u8]) -> Response {
    raw_asset("text/html; charset=utf-8", b)
}
fn raw_asset(ct: &str, b: &'static [u8]) -> Response {
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, ct)
        .header("cache-control", "no-cache")
        .body(Body::from(b))
        .unwrap()
}

pub fn run_background(state: Arc<AppState>) {
    if state.opt.disable_auto_sync {
        return;
    }
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        loop {
            let cfg = state.st.config();
            let interval = cfg.scan_interval_min.clamp(0, 1440);
            if interval > 0 && !cfg.libraries.is_empty() && !state.quark().cookie().is_empty() {
                let _ = api::run_scan(state.clone(), None, None, None, None, false, None).await;
            }
            tokio::time::sleep(Duration::from_secs((interval.max(1) as u64) * 60)).await;
        }
    });
}
