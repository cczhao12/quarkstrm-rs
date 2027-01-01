use crate::strm::Lister;
use futures_util::FutureExt;
use http::{HeaderMap, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

pub const DEFAULT_PC_BASE: &str = "https://drive-pc.quark.cn";
pub const DEFAULT_PAN_BASE: &str = "https://pan.quark.cn";
pub const DEFAULT_UOP_BASE: &str = "https://uop.quark.cn";
pub const DEFAULT_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) quark-cloud-drive/3.14.2 Chrome/112.0.5615.165 Electron/24.1.3.8 Safari/537.36 Channel/pckk_other_ch";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Endpoints {
    pub pc: String,
    pub pan: String,
    pub uop: String,
}
impl Endpoints {
    pub fn from_env() -> Self {
        let clean = |k: &str, d: &str| {
            std::env::var(k)
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| d.into())
                .trim_end_matches('/')
                .to_string()
        };
        Self {
            pc: clean("QUARK_PC_BASE", DEFAULT_PC_BASE),
            pan: clean("QUARK_PAN_BASE", DEFAULT_PAN_BASE),
            uop: clean("QUARK_UOP_BASE", DEFAULT_UOP_BASE),
        }
    }
}

#[derive(Debug)]
pub enum QuarkError {
    NoCookie,
    Unauthorized,
    Api {
        status: i64,
        code: i64,
        message: String,
    },
    Other(String),
}
impl std::fmt::Display for QuarkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoCookie => write!(f, "未设置夸克 Cookie"),
            Self::Unauthorized => write!(f, "夸克登录已失效，请重新获取 Cookie"),
            Self::Api {
                status,
                code,
                message,
            } => {
                if message.is_empty() {
                    write!(f, "夸克接口错误 (status={status}, code={code})")
                } else {
                    write!(f, "夸克接口错误: {message} (status={status}, code={code})")
                }
            }
            Self::Other(s) => write!(f, "{s}"),
        }
    }
}
impl std::error::Error for QuarkError {}
impl From<anyhow::Error> for QuarkError {
    fn from(e: anyhow::Error) -> Self {
        Self::Other(e.to_string())
    }
}
impl QuarkError {
    pub fn is_auth(&self) -> bool {
        match self {
            Self::NoCookie | Self::Unauthorized => true,
            Self::Api { message, .. } => message.contains("登录"),
            _ => false,
        }
    }
    pub fn short_message(&self) -> String {
        match self {
            Self::Api { message, .. } if !message.is_empty() => message.clone(),
            _ => self.to_string(),
        }
    }
}
pub type QResult<T> = Result<T, QuarkError>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QFile {
    #[serde(default)]
    pub fid: String,
    #[serde(default)]
    pub file_name: String,
    #[serde(default)]
    pub pdir_fid: String,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub file: bool,
    #[serde(default)]
    pub dir: bool,
    #[serde(default)]
    pub category: i64,
    #[serde(default)]
    pub format_type: String,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub created_at: i64,
}
impl QFile {
    pub fn is_dir(&self) -> bool {
        !self.file
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Account {
    pub nickname: String,
    pub avatar: String,
    #[serde(default)]
    pub uid: String,
}

type CookieCallback = dyn Fn(String) + Send + Sync;

pub struct Client {
    ep: RwLock<Endpoints>,
    ua: String,
    cook: RwLock<String>,
    throttle: tokio::sync::Mutex<Instant>,
    api: reqwest::Client,
    cdn: reqwest::Client,
    cdn_fresh: reqwest::Client,
    on_cookie: RwLock<Option<Arc<CookieCallback>>>,
}

impl Client {
    pub fn new(cookie: &str, on_cookie: Option<Arc<CookieCallback>>) -> Self {
        let api = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::limited(5))
            .build()
            .unwrap_or_default();
        let cdn = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_idle_timeout(Duration::from_secs(90))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_default();
        let cdn_fresh = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(0)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_default();
        Self {
            ep: RwLock::new(Endpoints::from_env()),
            ua: DEFAULT_UA.into(),
            cook: RwLock::new(normalize_cookie(cookie)),
            throttle: tokio::sync::Mutex::new(Instant::now()),
            api,
            cdn,
            cdn_fresh,
            on_cookie: RwLock::new(on_cookie),
        }
    }
    pub fn set_endpoints(&self, ep: Endpoints) {
        let mut cur = self.ep.write().unwrap();
        if !ep.pc.is_empty() {
            cur.pc = ep.pc.trim_end_matches('/').into();
        }
        if !ep.pan.is_empty() {
            cur.pan = ep.pan.trim_end_matches('/').into();
        }
        if !ep.uop.is_empty() {
            cur.uop = ep.uop.trim_end_matches('/').into();
        }
    }
    pub fn endpoints(&self) -> Endpoints {
        self.ep.read().unwrap().clone()
    }
    pub fn cookie(&self) -> String {
        self.cook.read().unwrap().clone()
    }
    pub fn set_cookie(&self, c: &str) {
        *self.cook.write().unwrap() = normalize_cookie(c);
    }
    pub fn ua(&self) -> &str {
        &self.ua
    }

    async fn wait_turn(&self) {
        let mut next = self.throttle.lock().await;
        let now = Instant::now();
        let target = if *next > now {
            let old = *next;
            *next += Duration::from_millis(120);
            old
        } else {
            *next = now + Duration::from_millis(120);
            now
        };
        drop(next);
        if target > now {
            tokio::time::sleep(target - now).await;
        }
    }

    fn update_cookie(&self, headers: &HeaderMap) {
        let pairs: Vec<(String, Option<i64>, String)> = headers
            .get_all(http::header::SET_COOKIE)
            .iter()
            .filter_map(|h| {
                let s = h.to_str().ok()?;
                let first = s.split(';').next()?;
                let (k, v) = first.split_once('=')?;
                let max_age = s.split(';').find_map(|part| {
                    let p = part.trim();
                    if p.to_ascii_lowercase().starts_with("max-age=") {
                        p[9..].trim().parse::<i64>().ok()
                    } else {
                        None
                    }
                });
                Some((k.trim().to_string(), max_age, v.trim().to_string()))
            })
            .collect();
        if pairs.is_empty() {
            return;
        }
        let mut guard = self.cook.write().unwrap();
        let merged = merge_set_cookie(&guard, &pairs);
        if *guard != merged {
            *guard = merged.clone();
            drop(guard);
            if let Some(cb) = self.on_cookie.read().unwrap().as_ref() {
                cb(merged);
            }
        }
    }

    async fn do_api(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<Value>,
    ) -> QResult<Value> {
        let base = self.ep.read().unwrap().pc.clone();
        let mut u = url::Url::parse(&format!("{base}/1/clouddrive{path}"))
            .map_err(|e| QuarkError::Other(e.to_string()))?;
        {
            let mut q = u.query_pairs_mut();
            q.append_pair("pr", "ucpro")
                .append_pair("fr", "pc")
                .append_pair("uc_param_str", "");
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        self.do_request(method, u.to_string(), body).await
    }

    async fn do_request(
        &self,
        method: Method,
        raw_url: String,
        body: Option<Value>,
    ) -> QResult<Value> {
        let cookie = self.cookie();
        if cookie.is_empty() {
            return Err(QuarkError::NoCookie);
        }
        self.wait_turn().await;
        let mut req = self
            .api
            .request(method, &raw_url)
            .header("Cookie", &cookie)
            .header("User-Agent", &self.ua)
            .header("Accept", "application/json, text/plain, */*")
            .header("Referer", format!("{}/", self.ep.read().unwrap().pan));
        if let Some(b) = body {
            req = req.header("Content-Type", "application/json").json(&b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| QuarkError::Other(format!("请求夸克接口失败: {e}")))?;
        let status = resp.status().as_u16() as i64;
        self.update_cookie(resp.headers());
        let raw = resp
            .bytes()
            .await
            .map_err(|e| QuarkError::Other(format!("读取夸克响应失败: {e}")))?;
        let env: Value = serde_json::from_slice(&raw).map_err(|_| {
            if status == 401 || status == 403 {
                QuarkError::Unauthorized
            } else {
                let s = String::from_utf8_lossy(&raw);
                let s = s.trim();
                QuarkError::Api {
                    status,
                    code: -1,
                    message: format!("响应不是 JSON: {}", s.chars().take(120).collect::<String>()),
                }
            }
        })?;
        let st = env.get("status").and_then(Value::as_i64).unwrap_or(0);
        let code = env.get("code").and_then(Value::as_i64).unwrap_or(0);
        let msg = env
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if status == 401 || st == 401 || code == 401 || (code == 31001 && msg.contains("登录")) {
            return Err(QuarkError::Unauthorized);
        }
        if code != 0 {
            return Err(QuarkError::Api {
                status,
                code,
                message: if msg.is_empty() {
                    format!("code={code}")
                } else {
                    msg
                },
            });
        }
        if st >= 400 {
            return Err(QuarkError::Api {
                status,
                code,
                message: if msg.is_empty() {
                    format!("status={st}")
                } else {
                    msg
                },
            });
        }
        Ok(env.get("data").cloned().unwrap_or(Value::Null))
    }

    pub async fn account(&self) -> QResult<Account> {
        if self.cookie().is_empty() {
            return Err(QuarkError::NoCookie);
        }
        self.wait_turn().await;
        let pan = self.ep.read().unwrap().pan.clone();
        let resp = self
            .api
            .get(format!("{pan}/account/info?fr=pc&platform=pc"))
            .header("Cookie", self.cookie())
            .header("User-Agent", &self.ua)
            .header("Accept", "application/json, text/plain, */*")
            .header("Referer", format!("{pan}/"))
            .send()
            .await
            .map_err(|e| QuarkError::Other(format!("请求夸克账号信息失败: {e}")))?;
        let status = resp.status().as_u16();
        self.update_cookie(resp.headers());
        let raw = resp
            .bytes()
            .await
            .map_err(|e| QuarkError::Other(e.to_string()))?;
        if status == 401 || status == 403 {
            return Err(QuarkError::Unauthorized);
        }
        let env: Value = serde_json::from_slice(&raw).map_err(|_| QuarkError::Api {
            status: status as i64,
            code: -1,
            message: "账号接口返回异常".into(),
        })?;
        let st = env.get("status").and_then(Value::as_i64).unwrap_or(0);
        if st == 401 || st == 403 {
            return Err(QuarkError::Unauthorized);
        }
        if env.get("success").and_then(Value::as_bool) == Some(false) {
            let msg = env.get("message").and_then(Value::as_str).unwrap_or("");
            if msg.is_empty() || msg.contains("登录") || msg.to_lowercase().contains("login") {
                return Err(QuarkError::Unauthorized);
            }
            return Err(QuarkError::Api {
                status: st,
                code: -1,
                message: msg.into(),
            });
        }
        let code_str = env
            .get("code")
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| v.to_string())
            })
            .unwrap_or_default();
        if !code_str.is_empty() && code_str != "0" && !code_str.eq_ignore_ascii_case("OK") {
            return Err(QuarkError::Api {
                status: st,
                code: -1,
                message: format!("账号接口返回 code={code_str}"),
            });
        }
        let d = env
            .get("data")
            .and_then(Value::as_object)
            .filter(|m| !m.is_empty())
            .ok_or(QuarkError::Unauthorized)?;
        let nickname = d
            .get("nickname")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("夸克用户")
            .to_string();
        let avatar = ["avatarUri", "avatar_uri", "avatar"]
            .iter()
            .find_map(|k| d.get(*k).and_then(Value::as_str).filter(|s| !s.is_empty()))
            .unwrap_or("")
            .to_string();
        let uid = ["uid", "userId", "user_id"]
            .iter()
            .find_map(|k| d.get(*k).and_then(Value::as_str).filter(|s| !s.is_empty()))
            .unwrap_or("")
            .to_string();
        Ok(Account {
            nickname,
            avatar,
            uid,
        })
    }

    /// 拉取单页目录列表（每页 100 条）。返回 (本页条目, 上游 data.total 总条目数（若有）)。
    pub async fn list_page(
        &self,
        dir_fid: &str,
        page: usize,
    ) -> QResult<(Vec<QFile>, Option<usize>)> {
        let dir = if dir_fid.is_empty() { "0" } else { dir_fid };
        let page = page.max(1);
        let q = vec![
            ("pdir_fid".into(), dir.into()),
            ("_page".into(), page.to_string()),
            ("_size".into(), "100".into()),
            ("_fetch_total".into(), "1".into()),
            ("_fetch_sub_dirs".into(), "0".into()),
            ("_sort".into(), "file_type:asc,updated_at:desc".into()),
            ("fetch_all_file".into(), "1".into()),
            ("fetch_risk_file_name".into(), "1".into()),
        ];
        let data = self.do_api(Method::GET, "/file/sort", &q, None).await?;
        let mut list: Vec<QFile> =
            serde_json::from_value(data.get("list").cloned().unwrap_or(Value::Array(vec![])))
                .map_err(|e| QuarkError::Other(format!("解析目录列表失败: {e}")))?;
        for f in &mut list {
            f.file_name = html_escape::decode_html_entities(&f.file_name).into_owned();
        }
        let total = data
            .get("total")
            .and_then(Value::as_u64)
            .map(|t| t as usize);
        Ok((list, total))
    }

    pub async fn list(&self, dir_fid: &str) -> QResult<Vec<QFile>> {
        let mut out = Vec::new();
        for page in 1..=500 {
            let (list, total) = self.list_page(dir_fid, page).await?;
            let n = list.len();
            out.extend(list);
            if n < 100 || total.is_some_and(|t| out.len() >= t) {
                break;
            }
        }
        Ok(out)
    }

    pub async fn download_url(&self, fid: &str) -> QResult<String> {
        if fid.is_empty() {
            return Err(QuarkError::Other("fid 为空".into()));
        }
        let data = self
            .do_api(
                Method::POST,
                "/file/download",
                &[],
                Some(json!({"fids":[fid]})),
            )
            .await?;
        let arr = data.as_array().cloned().unwrap_or_default();
        arr.first()
            .and_then(|x| x.get("download_url"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                QuarkError::Other("夸克未返回下载地址（可能文件被限制或需要会员）".into())
            })
    }
    /// 查询夸克官方播放流转码档位（走播放通道而非下载通道，避开 /file/download 限速）
    pub async fn play_streams(&self, fid: &str, resolutions: &str) -> QResult<Value> {
        if fid.is_empty() {
            return Err(QuarkError::Other("fid 为空".into()));
        }
        self.do_api(
            Method::POST,
            "/file/v2/play",
            &[],
            Some(json!({
                "fid": fid,
                "resolutions": resolutions,
                "supports": "fmp4_av,m3u8,dolby_vision"
            })),
        )
        .await
    }

    /// 带 Cookie 拉取播放流 m3u8 或分片（播放流域名强制校验 Cookie；UA 用实测通过的浏览器 UA）
    pub async fn do_hls_cdn(
        &self,
        method: Method,
        raw_url: &str,
        range_hdr: Option<&str>,
    ) -> QResult<reqwest::Response> {
        const HLS_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
        let cookie = self.cookie();
        if cookie.is_empty() {
            return Err(QuarkError::NoCookie);
        }
        let mut url: url::Url = raw_url
            .parse()
            .map_err(|e| QuarkError::Other(format!("无效播放流 URL: {e}")))?;
        for redirects in 0..=5 {
            let mut req = self
                .cdn
                .request(method.clone(), url.clone())
                .header("Cookie", &cookie)
                .header("User-Agent", HLS_UA)
                .header("Referer", "https://pan.quark.cn/")
                .header("Accept-Encoding", "identity");
            if let Some(r) = range_hdr {
                if !r.is_empty() {
                    req = req.header("Range", r);
                }
            }
            let resp = req
                .send()
                .await
                .map_err(|e| QuarkError::Other(e.to_string()))?;
            let st = resp.status().as_u16();
            if matches!(st, 301 | 302 | 303 | 307 | 308) {
                if redirects == 5 {
                    return Err(QuarkError::Other("播放流重定向次数过多".into()));
                }
                if let Some(loc) = resp
                    .headers()
                    .get(http::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                {
                    url = url
                        .join(loc)
                        .map_err(|e| QuarkError::Other(format!("播放流重定向地址无效: {e}")))?;
                    continue;
                }
            }
            self.update_cookie(resp.headers());
            return Ok(resp);
        }
        Err(QuarkError::Other("播放流重定向失败".into()))
    }

    pub async fn rename(&self, fid: &str, new_name: &str) -> QResult<()> {
        if fid.is_empty() || new_name.is_empty() {
            return Err(QuarkError::Other("fid 或新名称为空".into()));
        }
        self.do_api(
            Method::POST,
            "/file/rename",
            &[],
            Some(json!({"fid":fid,"file_name":new_name})),
        )
        .await
        .map(|_| ())
    }
    pub async fn delete(&self, fids: &[String]) -> QResult<()> {
        if fids.is_empty() {
            return Err(QuarkError::Other("fids 为空".into()));
        }
        self.do_api(
            Method::POST,
            "/file/delete",
            &[],
            Some(json!({"action_type":2,"filelist":fids,"exclude_fids":[]})),
        )
        .await
        .map(|_| ())
    }

    pub async fn do_cdn(
        &self,
        method: Method,
        raw_url: &str,
        hdr: &HeaderMap,
        cookie_override: &str,
        fresh: bool,
    ) -> QResult<reqwest::Response> {
        let cookie = if cookie_override.is_empty() {
            self.cookie()
        } else {
            cookie_override.to_string()
        };
        let base = if fresh { &self.cdn_fresh } else { &self.cdn };
        let mut url: url::Url = raw_url
            .parse()
            .map_err(|e| QuarkError::Other(format!("无效 CDN URL: {e}")))?;
        let method = method.clone();
        for redirects in 0..=5 {
            let mut req = base
                .request(method.clone(), url.clone())
                .header("Cookie", &cookie)
                .header("User-Agent", &self.ua)
                .header("Referer", format!("{}/", self.ep.read().unwrap().pan))
                .header("Accept-Encoding", "identity");
            for (k, v) in hdr.iter() {
                req = req.header(k, v);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| QuarkError::Other(e.to_string()))?;
            let st = resp.status().as_u16();
            if matches!(st, 301 | 302 | 303 | 307 | 308) {
                if redirects == 5 {
                    return Err(QuarkError::Other("重定向次数过多".into()));
                }
                if let Some(loc) = resp
                    .headers()
                    .get(http::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                {
                    url = url
                        .join(loc)
                        .map_err(|e| QuarkError::Other(e.to_string()))?;
                    continue;
                }
            }
            return Ok(resp);
        }
        Err(QuarkError::Other("重定向次数过多".into()))
    }

    async fn uop_get(&self, path: &str, q: &[(String, String)]) -> QResult<Value> {
        self.wait_turn().await;
        let base = self.ep.read().unwrap().uop.clone();
        let mut u = url::Url::parse(&format!("{base}{path}"))
            .map_err(|e| QuarkError::Other(e.to_string()))?;
        {
            let mut qp = u.query_pairs_mut();
            for (k, v) in q {
                qp.append_pair(k, v);
            }
        }
        let resp = self
            .api
            .get(u)
            .header("User-Agent", DEFAULT_UA)
            .header("Accept", "application/json, text/plain, */*")
            .header("Referer", "https://pan.quark.cn/")
            .send()
            .await
            .map_err(|e| QuarkError::Other(format!("请求夸克登录服务失败: {e}")))?;
        let st = resp.status().as_u16();
        let raw = resp
            .bytes()
            .await
            .map_err(|e| QuarkError::Other(e.to_string()))?;
        serde_json::from_slice(&raw)
            .map_err(|_| QuarkError::Other(format!("夸克登录服务返回异常 (HTTP {st})")))
    }

    pub async fn qr_new(&self) -> QResult<QRCode> {
        let q = vec![
            ("client_id".into(), "532".into()),
            ("v".into(), "1.2".into()),
            ("request_id".into(), new_uuid()),
        ];
        let m = self.uop_get("/cas/ajax/getTokenForQrcodeLogin", &q).await?;
        if m.get("status").and_then(Value::as_i64) != Some(2000000) {
            return Err(QuarkError::Other(format!(
                "获取二维码失败: {}",
                m.get("message").unwrap_or(&Value::Null)
            )));
        }
        let token = m
            .pointer("/data/members/token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| QuarkError::Other("获取二维码失败: 未返回 token".into()))?;
        let qb = "S:custom|OPT:SAREA@0|OPT:IMMERSIVE@1|OPT:BACK_BTN_STYLE@0";
        let qr_url = format!(
            "https://su.quark.cn/4_eMHBJ?token={}&client_id=532&ssb=weblogin&uc_param_str=&uc_biz_str={}",
            url::form_urlencoded::byte_serialize(token.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(qb.as_bytes()).collect::<String>()
        );
        Ok(QRCode {
            token: token.into(),
            url: qr_url,
            expires_in: 300,
        })
    }

    pub async fn qr_poll(&self, token: &str) -> QResult<QRPollResult> {
        if token.is_empty() {
            return Err(QuarkError::Other("缺少 token".into()));
        }
        let q = vec![
            ("client_id".into(), "532".into()),
            ("v".into(), "1.2".into()),
            ("token".into(), token.into()),
            ("request_id".into(), new_uuid()),
        ];
        let m = self
            .uop_get("/cas/ajax/getServiceTicketByQrcodeToken", &q)
            .await?;
        let status = m.get("status").and_then(Value::as_i64).unwrap_or(0);
        let msg = m
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let ticket = m
            .pointer("/data/members/service_ticket")
            .and_then(Value::as_str)
            .unwrap_or("");
        if status == 2000000 && !ticket.is_empty() {
            let old = self.cookie();
            match self.cookie_from_ticket(ticket).await {
                Err(e) => {
                    return Ok(QRPollResult {
                        status: "error".into(),
                        message: e.to_string(),
                        account: None,
                    });
                }
                Ok(cookie) => {
                    self.set_cookie(&cookie);
                    match self.account().await {
                        Ok(acc) => {
                            return Ok(QRPollResult {
                                status: "ok".into(),
                                message: "登录成功".into(),
                                account: Some(acc),
                            });
                        }
                        Err(e) => {
                            self.set_cookie(&old);
                            return Ok(QRPollResult {
                                status: "error".into(),
                                message: format!("扫码成功但换取登录态失败: {e}"),
                                account: None,
                            });
                        }
                    }
                }
            }
        }
        let (st, message) = match status {
            50004002 => ("expired", "二维码已过期，请刷新".into()),
            50004003 => ("error", "登录失败，请重试".into()),
            50004004 => ("canceled", "已取消登录".into()),
            50004001 => ("waiting", "等待扫码".into()),
            _ if msg.contains("过期") || msg.to_lowercase().contains("expire") => {
                ("expired", "二维码已过期，请刷新".into())
            }
            _ => ("waiting", msg),
        };
        Ok(QRPollResult {
            status: st.into(),
            message,
            account: None,
        })
    }

    async fn cookie_from_ticket(&self, ticket: &str) -> QResult<String> {
        let pan = self.ep.read().unwrap().pan.clone();
        let mut url: url::Url = format!(
            "{pan}/account/info?st={}&lw=scan",
            url::form_urlencoded::byte_serialize(ticket.as_bytes()).collect::<String>()
        )
        .parse::<url::Url>()
        .map_err(|e| QuarkError::Other(e.to_string()))?;
        let mut pairs: Vec<(String, Option<i64>, String)> = Vec::new();
        for redirects in 0..=5 {
            let cookie_hdr = pairs
                .iter()
                .filter(|(_, ma, _)| ma.is_none_or(|x| x > 0))
                .map(|(k, _, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("; ");
            let mut req = self
                .cdn
                .get(url.clone())
                .header("User-Agent", DEFAULT_UA)
                .header("Accept", "application/json, text/plain, */*");
            if !cookie_hdr.is_empty() {
                req = req.header("Cookie", cookie_hdr);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| QuarkError::Other(format!("换取登录态失败: {e}")))?;
            for sc in resp.headers().get_all(http::header::SET_COOKIE).iter() {
                if let Ok(s) = sc.to_str() {
                    if let Some(first) = s.split(';').next() {
                        if let Some((k, v)) = first.split_once('=') {
                            pairs.push((k.trim().into(), None, v.trim().into()));
                        }
                    }
                }
            }
            // 合并同名（保留首次出现顺序）
            let mut dedup: Vec<(String, Option<i64>, String)> = Vec::new();
            for item in pairs {
                if let Some(d) = dedup.iter_mut().find(|d| d.0 == item.0) {
                    d.2 = item.2;
                } else {
                    dedup.push(item);
                }
            }
            pairs = dedup;
            if (301..=308).contains(&resp.status().as_u16()) {
                if redirects == 5 {
                    break;
                }
                if let Some(loc) = resp
                    .headers()
                    .get(http::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                {
                    url = url
                        .join(loc)
                        .map_err(|e| QuarkError::Other(e.to_string()))?;
                    continue;
                }
            }
            break;
        }
        if pairs.is_empty() {
            return Err(QuarkError::Other("夸克未返回登录 Cookie".into()));
        }
        Ok(pairs
            .into_iter()
            .filter(|(_, _, v)| !v.is_empty())
            .map(|(k, _, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("; "))
    }
}

impl Lister for Client {
    fn list<'a>(
        &'a self,
        fid: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<Vec<QFile>>> + Send + 'a>>
    {
        async move { self.list(fid).await.map_err(Into::into) }.boxed()
    }
}
impl<T: Lister + ?Sized> Lister for Arc<T> {
    fn list<'a>(
        &'a self,
        fid: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<Vec<QFile>>> + Send + 'a>>
    {
        (**self).list(fid)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct QRCode {
    pub token: String,
    pub url: String,
    pub expires_in: i32,
}
#[derive(Debug, Clone, Serialize)]
pub struct QRPollResult {
    pub status: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<Account>,
}

pub fn normalize_cookie(raw: &str) -> String {
    let mut s = raw.trim();
    if let Some(x) = s
        .strip_prefix("Cookie:")
        .or_else(|| s.strip_prefix("cookie:"))
    {
        s = x;
    }
    let mut order = Vec::new();
    let mut vals: HashMap<String, String> = HashMap::new();
    for part in s.replace(['\r', '\n'], ";").split(';') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        let k = k.trim();
        if k.is_empty() || k.chars().any(|c| c == ' ' || c == '\t') {
            continue;
        }
        if !vals.contains_key(k) {
            order.push(k.to_string());
        }
        vals.insert(k.to_string(), v.trim().to_string());
    }
    order
        .into_iter()
        .map(|k| format!("{k}={}", vals[&k]))
        .collect::<Vec<_>>()
        .join("; ")
}

pub fn merge_set_cookie(old: &str, cookies: &[(String, Option<i64>, String)]) -> String {
    fn ins(vals: &mut HashMap<String, String>, order: &mut Vec<String>, k: &str, v: &str) {
        if !vals.contains_key(k) {
            order.push(k.to_string());
        }
        vals.insert(k.to_string(), v.to_string());
    }
    let mut order = Vec::new();
    let mut vals: HashMap<String, String> = HashMap::new();
    for part in old.split(';') {
        let part = part.trim();
        if let Some((k, v)) = part.split_once('=') {
            if !k.trim().is_empty() {
                ins(&mut vals, &mut order, k.trim(), v.trim());
            }
        }
    }
    for (k, max_age, v) in cookies {
        if k.is_empty() {
            continue;
        }
        if max_age.is_some_and(|m| m <= 0) {
            vals.remove(k);
            continue;
        }
        if v.is_empty() {
            continue;
        }
        ins(&mut vals, &mut order, k, v);
    }
    order
        .into_iter()
        .filter(|k| vals.contains_key(k))
        .map(|k| format!("{k}={}", vals[&k]))
        .collect::<Vec<_>>()
        .join("; ")
}

fn new_uuid() -> String {
    let mut b = [0u8; 16];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cookie_normalization() {
        assert_eq!(
            normalize_cookie("Cookie: a=1; b = 2\n; a=3; bad"),
            "a=3; b=2"
        );
        let m = merge_set_cookie(
            "a=1; b=2",
            &[
                ("a".into(), None, "9".into()),
                ("b".into(), Some(0), "".into()),
            ],
        );
        assert_eq!(m, "a=9");
    }
}
