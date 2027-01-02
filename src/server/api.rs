use super::{AppState, err_json, json_response, quark_err, query_map};
use crate::quark::QuarkError;
use crate::rename;
use crate::store::{Library, RenameBatch, RenameItem, ScanSummary, TrailItem, now_ms, random_hex};
use crate::strm;
use axum::{
    body::Body,
    extract::State,
    http::{Method, Request},
    response::Response,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub async fn dispatch(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().trim_end_matches('/').to_string();
    let seg: Vec<&str> = path
        .trim_start_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();
    match (method.clone(), seg.as_slice()) {
        (Method::GET, ["api", "status"]) => {
            json_response(200, &json!({"ok":true,"version":state.opt.version}))
        }
        (Method::GET, ["api", "config"]) => json_response(200, &build_config(&state)),
        (Method::PUT, ["api", "config"]) => put_config(&state, req).await,
        (Method::GET, ["api", "account"]) => get_account(&state).await,
        (Method::POST, ["api", "account", "cookie"]) => save_cookie(&state, req).await,
        (Method::POST, ["api", "account", "qr"]) => qr_new(&state).await,
        (Method::GET, ["api", "account", "qr", "poll"]) => {
            let q = query_map(&req);
            qr_poll(&state, q.get("token").map(String::as_str).unwrap_or("")).await
        }
        (Method::GET, ["api", "files"]) => files(&state, &query_map(&req)).await,
        (Method::GET, ["api", "files", "file-counts"]) => {
            file_counts_batch(&state, &query_map(&req)).await
        }
        (Method::POST, ["api", "files", "rename"]) => file_rename(&state, req).await,
        (Method::POST, ["api", "files", "delete"]) => files_delete(&state, req).await,
        (Method::POST, ["api", "libraries"]) => add_library(&state, req).await,
        (Method::POST, ["api", "libraries", "reorder"]) => reorder_libraries(&state, req).await,
        (Method::PUT, ["api", "libraries", id]) if *id != "reorder" => {
            update_library(&state, id, req).await
        }
        (Method::DELETE, ["api", "libraries", id]) => delete_library(&state, id),
        (Method::POST, ["api", "libraries", id, "scan"]) => scan_library(&state, id, req).await,
        (Method::POST, ["api", "scan"]) => scan_all(&state, req).await,
        (Method::GET, ["api", "stream-url"]) => stream_url(&state, &query_map(&req), &req),
        (Method::POST, ["api", "rename", "preview"]) => rename_preview(&state, req).await,
        (Method::POST, ["api", "rename", "apply"]) => rename_apply(&state, req).await,
        (Method::GET, ["api", "rename", "history"]) => rename_history(&state),
        (Method::POST, ["api", "rename", "history", "clear"]) => clear_renames(&state),
        (Method::POST, ["api", "rename", "undo"]) => rename_undo(&state, req).await,
        (Method::POST, ["api", "plays", "clear"]) => clear_plays(&state),
        _ if seg.first() == Some(&"api") && seg.get(1) == Some(&"scrape") => {
            super::scrape_jobs::dispatch(&state, &seg[2..], method, req).await
        }
        _ => err_json(404, "接口不存在"),
    }
}

pub fn build_config(state: &AppState) -> Value {
    let cfg = state.st.config();
    let strm_count: usize = cfg
        .libraries
        .iter()
        .map(|l| state.st.manifest(&l.id).len())
        .sum();
    let plays = state.st.plays();
    let briefs: Vec<Value> = state.st.renames().into_iter().take(8).map(|b| {
        let ok = b.items.iter().filter(|i| i.ok).count();
        json!({"id":b.id,"at":b.at,"folder_path":b.folder_path,"series":b.series,"ok":ok,"failed":b.items.len().saturating_sub(ok),"undone":b.undone})
    }).collect();
    json!({
        "version": state.opt.version,
        "public_base_url": cfg.public_base_url,
        "play_mode": if cfg.play_mode.is_empty() { "proxy" } else { &cfg.play_mode },
        "scan_interval_min": cfg.scan_interval_min,
        "libraries": cfg.libraries,
        "strm_dir": state.st.strm_dir(),
        "data_dir": state.st.data_dir(),
        "cookie_set": !state.quark().cookie().trim().is_empty(),
        "account": cfg.account,
        "strm_count": strm_count,
        "syncing": state.syncing.load(std::sync::atomic::Ordering::Relaxed),
        "recent_plays": plays,
        "recent_renames": briefs,
        "scrape_enabled": cfg.scrape_enabled,
        "scrape_key_set": !cfg.scrape_api_key.trim().is_empty(),
        "scrape_proxy": cfg.scrape_proxy,
        "jellyfin_url": cfg.jellyfin_url,
        "jellyfin_key_set": !cfg.jellyfin_api_key.trim().is_empty(),
        "jellyfin_notify": cfg.jellyfin_notify,
        "scrape_force": cfg.scrape_force,
        "file_sorts": cfg.file_sorts,
        "scrape_colw": cfg.scrape_colw,
    })
}

async fn put_config(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let body: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !body.is_object() {
        return err_json(400, "请求内容格式不正确");
    }
    let mut next = state.st.config();
    let mut new_strm_dir: Option<String> = None;
    if let Some(v) = body.get("public_base_url").and_then(Value::as_str) {
        let norm = ensure_scheme(v);
        let b = norm.trim().trim_end_matches('/');
        if !b.is_empty() {
            match url::Url::parse(b) {
                Ok(u)
                    if (u.scheme() == "http" || u.scheme() == "https")
                        && u.host_str().is_some() => {}
                _ => return err_json(400, "基础地址格式不正确，应类似 http://192.168.1.10:28090"),
            }
        }
        next.public_base_url = b.into();
    }
    if let Some(v) = body.get("play_mode").and_then(Value::as_str) {
        let m = if v.is_empty() { "proxy" } else { v };
        if m != "proxy" && m != "redirect" && m != "hls" {
            return err_json(
                400,
                "播放方式只能是 proxy（服务端代理）、redirect（302 直连）或 hls（转码 HLS）",
            );
        }
        next.play_mode = m.into();
    }
    if let Some(n) = body.get("scan_interval_min").and_then(Value::as_i64) {
        if !(0..=1440).contains(&n) {
            return err_json(400, "自动生成间隔需在 0~1440 分钟之间");
        }
        next.scan_interval_min = n;
    }
    if let Some(v) = body.get("strm_dir").and_then(Value::as_str) {
        new_strm_dir = Some(v.trim().to_string());
    }
    if let Some(b) = body.get("scrape_enabled").and_then(Value::as_bool) {
        next.scrape_enabled = b;
    }
    if let Some(s) = body.get("scrape_api_key").and_then(Value::as_str) {
        if !s.trim().is_empty() {
            next.scrape_api_key = s.trim().into();
        }
    }
    if let Some(s) = body.get("scrape_proxy").and_then(Value::as_str) {
        let p = s.trim();
        if !p.is_empty() {
            if let Err(e) = validate_proxy(p) {
                return err_json(400, e);
            }
        }
        next.scrape_proxy = p.into();
    }
    if body
        .get("scrape_clear_key")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        next.scrape_api_key.clear();
    }
    if let Some(s) = body.get("jellyfin_url").and_then(Value::as_str) {
        let norm = ensure_scheme(s);
        let u = norm.trim().trim_end_matches('/');
        if !u.is_empty() && !valid_http_url(u) {
            return err_json(400, "Jellyfin 地址格式不正确");
        }
        next.jellyfin_url = u.into();
    }
    if let Some(s) = body.get("jellyfin_api_key").and_then(Value::as_str) {
        if !s.trim().is_empty() {
            next.jellyfin_api_key = s.trim().into();
        }
    }
    if let Some(b) = body.get("jellyfin_notify").and_then(Value::as_bool) {
        if b && (next.jellyfin_url.is_empty() || next.jellyfin_api_key.is_empty()) {
            return err_json(400, "开启 Jellyfin 扫盘通知前请填写地址和 API Key");
        }
        next.jellyfin_notify = b;
    }
    if body
        .get("jellyfin_clear_key")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        next.jellyfin_api_key.clear();
        next.jellyfin_notify = false;
    }
    if let Some(b) = body.get("scrape_force").and_then(Value::as_bool) {
        next.scrape_force = b;
    }
    if let Some(m) = body.get("file_sorts").and_then(Value::as_object) {
        let mut sorts: std::collections::HashMap<String, crate::store::FileSortPref> =
            std::collections::HashMap::new();
        for (k, v) in m.iter().take(1000) {
            let key = v.get("key").and_then(Value::as_str).unwrap_or("");
            if !matches!(key, "name" | "updated_at" | "size" | "file_count") {
                continue;
            }
            let dir = match v.get("dir").and_then(Value::as_str) {
                Some("desc") => "desc",
                _ => "asc",
            };
            sorts.insert(
                k.clone(),
                crate::store::FileSortPref {
                    key: key.to_string(),
                    dir: dir.to_string(),
                },
            );
        }
        next.file_sorts = sorts;
    }
    if let Some(arr) = body.get("scrape_colw").and_then(Value::as_array) {
        let mut w: Vec<u32> = Vec::new();
        for x in arr.iter().take(32) {
            if let Some(n) = x.as_u64() {
                if (24..=2000).contains(&n) {
                    w.push(n as u32);
                }
            }
        }
        next.scrape_colw = w;
    }
    if let Some(d) = new_strm_dir {
        if let Err(e) = state.st.set_strm_dir(&d) {
            return err_json(400, e.to_string());
        }
    }
    if let Err(e) = state.st.update(|c| {
        let keep_dir = c.strm_dir.clone();
        *c = next.clone();
        c.strm_dir = keep_dir;
        Ok(())
    }) {
        return err_json(500, e.to_string());
    }
    json_response(200, &build_config(state))
}

// ensure_scheme 用户常省略 http://（如 192.168.6.4:18096），自动补全后再校验。
fn ensure_scheme(s: &str) -> String {
    let s = s.trim();
    if s.is_empty() || s.contains("://") {
        s.to_string()
    } else {
        format!("http://{s}")
    }
}

fn valid_http_url(s: &str) -> bool {
    url::Url::parse(s)
        .ok()
        .is_some_and(|u| (u.scheme() == "http" || u.scheme() == "https") && u.host_str().is_some())
}
pub fn validate_proxy(p: &str) -> Result<(), String> {
    let u = url::Url::parse(p).map_err(|_| "代理地址格式不正确，应类似 http://192.168.6.4:7890")?;
    if u.host_str().is_none() {
        return Err("代理地址格式不正确，应类似 http://192.168.6.4:7890".into());
    }
    match u.scheme() {
        "http" | "https" | "socks5" | "socks5h" => Ok(()),
        _ => Err("代理仅支持 http://、https:// 或 socks5:// 地址".into()),
    }
}

async fn get_account(state: &Arc<AppState>) -> Response {
    match state.quark().account().await {
        Ok(a) => {
            let info = crate::store::AccountInfo {
                nickname: a.nickname.clone(),
                avatar: a.avatar.clone(),
                ok: true,
                error: String::new(),
                checked_at: now_ms(),
            };
            let _ = state.st.update(|c| {
                c.account = Some(info.clone());
                Ok(())
            });
            json_response(200, &json!({"ok":true,"account":info}))
        }
        Err(e) => {
            let info = crate::store::AccountInfo {
                ok: false,
                error: e.short_message(),
                checked_at: now_ms(),
                ..Default::default()
            };
            let _ = state.st.update(|c| {
                c.account = Some(info.clone());
                Ok(())
            });
            json_response(200, &json!({"ok":false,"error":e.short_message()}))
        }
    }
}

async fn save_cookie(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let in_v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let cookie = in_v.get("cookie").and_then(Value::as_str).unwrap_or("");
    match state.save_cookie(cookie).await {
        Ok(acc) => json_response(
            200,
            &json!({"ok":true,"account":{"nickname":acc.nickname,"avatar":acc.avatar}}),
        ),
        Err(msg) => err_json(400, msg),
    }
}
async fn qr_new(state: &Arc<AppState>) -> Response {
    match state.quark().qr_new().await {
        Ok(c) => json_response(200, &c),
        Err(e) => err_json(502, format!("获取二维码失败: {e}")),
    }
}
async fn qr_poll(state: &Arc<AppState>, token: &str) -> Response {
    if token.is_empty() {
        return err_json(400, "缺少 token");
    }
    match state.quark().qr_poll(token).await {
        Ok(res) => {
            if res.status == "ok" {
                let q = state.quark();
                if let Ok(enc) = state.st.encrypt(&q.cookie()) {
                    let _ = state.st.update(|c| {
                        c.cookie_enc = enc;
                        Ok(())
                    });
                }
                if let Some(acc) = &res.account {
                    let ai = crate::store::AccountInfo {
                        nickname: acc.nickname.clone(),
                        avatar: acc.avatar.clone(),
                        ok: true,
                        checked_at: now_ms(),
                        ..Default::default()
                    };
                    let _ = state.st.update(|c| {
                        c.account = Some(ai);
                        Ok(())
                    });
                }
            }
            json_response(200, &res)
        }
        Err(e) => err_json(502, format!("查询扫码状态失败: {e}")),
    }
}

#[derive(serde::Serialize, Clone)]
struct FileEntry {
    fid: String,
    name: String,
    size: i64,
    dir: bool,
    is_video: bool,
    updated_at: i64,
    file_count: Option<usize>,
}
// ---- 网盘目录探测与「文件数」性能/风控策略 ----
const PROBE_TTL: Duration = Duration::from_secs(300); // 子目录是否含视频的缓存：5 分钟
const LEVEL2_TTL: Duration = Duration::from_secs(300); // 目录 level2 判定结果缓存：5 分钟
const DIR_CHILDREN_TTL: Duration = Duration::from_secs(60); // 子目录 fid 列表内存缓存：60 秒（供分批补数复用，避免每批重拉父目录）
const FILE_COUNT_TTL: Duration = Duration::from_secs(600); // 文件数新鲜期：10 分钟
const FILE_COUNT_STALE_TTL: Duration = Duration::from_secs(1800); // 10–30 分钟旧值先展示，后台刷新
const FILE_FAIL_SHORT_TTL: Duration = Duration::from_secs(45); // 普通失败冷却：45 秒（防重试风暴）
const FILE_FAIL_LONG_TTL: Duration = Duration::from_secs(180); // 登录失效/风控限流冷却：180 秒
const FILE_COUNT_BATCH_DEFAULT: usize = 12; // 每批最多处理的子文件夹数
const FILE_COUNT_BATCH_MAX: usize = 16;
const LEVEL2_MAX_PROBES: usize = 12; // level2 冷缓存时最多探测的未缓存子目录数

async fn files(state: &Arc<AppState>, q: &HashMap<String, String>) -> Response {
    let fid = q
        .get("fid")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| "0".into());
    let files = match state.quark().list(&fid).await {
        Ok(f) => f,
        Err(e) => return quark_err(&e),
    };
    let mut entries: Vec<FileEntry> = files
        .into_iter()
        .map(|f| {
            let d = !f.file;
            FileEntry {
                fid: f.fid,
                is_video: !d && rename::is_video(&f.file_name),
                dir: d,
                name: f.file_name,
                size: f.size,
                updated_at: f.updated_at,
                file_count: None,
            }
        })
        .collect();
    entries.sort_by(|a, b| {
        b.dir
            .cmp(&a.dir)
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
    });

    // 缓存当前目录的子文件夹 fid 顺序（按名称排序后），供 /api/files/file-counts 分批查询零额外请求父目录复用。
    let child_fids: Vec<String> = entries
        .iter()
        .filter(|e| e.dir)
        .map(|e| e.fid.clone())
        .collect();
    {
        let mut dc = state.dir_children.lock().unwrap();
        if dc.len() >= 1000 {
            dc.retain(|_, v| v.at.elapsed() < DIR_CHILDREN_TTL);
        }
        dc.insert(
            fid.clone(),
            super::DirChildrenEntry {
                fids: child_fids,
                at: Instant::now(),
            },
        );
    }

    let probe_enabled = q.get("probe").map(String::as_str) != Some("0");
    let level2 = if probe_enabled {
        is_level2(state, &fid, &entries).await
    } else {
        false
    };
    // 一级目录（直接含视频文件）保留「大小」列；
    // 二级（子文件夹直接含视频）及三级以上目录显示「文件数」列。
    // 关键：主列表请求绝不同步向夸克拉取子文件夹文件数！只填内存缓存（含 30 分钟内的旧值），
    // 未命中项由前端在首屏渲染后异步调用 /api/files/file-counts 小批次、限流补齐。
    let has_direct_video = entries.iter().any(|e| !e.dir && e.is_video);
    if probe_enabled && !has_direct_video {
        fill_cached_file_counts(state, &mut entries);
    }
    json_response(200, &json!({"fid":fid,"entries":entries,"level2":level2}))
}

fn fill_cached_file_counts(state: &Arc<AppState>, entries: &mut [FileEntry]) {
    let cache = state.file_counts.lock().unwrap();
    for e in entries.iter_mut().filter(|e| e.dir) {
        e.file_count = cache.get(&e.fid).and_then(|c| {
            if c.at.elapsed() < FILE_COUNT_STALE_TTL {
                Some(c.file_count)
            } else {
                None
            }
        });
    }
}

fn fresh_probe(state: &AppState, fid: &str) -> Option<bool> {
    state.probes.lock().unwrap().get(fid).and_then(|p| {
        if p.at.elapsed() < PROBE_TTL {
            Some(p.has_video)
        } else {
            None
        }
    })
}

fn cache_probe(state: &AppState, fid: &str, has_video: bool) {
    state.probes.lock().unwrap().insert(
        fid.to_string(),
        super::ProbeEntry {
            has_video,
            at: Instant::now(),
        },
    );
}

/// 探测子目录是否直接含视频文件：
/// - 先读 5 分钟缓存；失败不写缓存（避免一次网络抖动把目录误判为无视频长达 5 分钟）；
/// - 先只拉第 1 页（100 条），命中视频或本页不满 100 条立即返回，不再把整个大目录全部分页拉下来；
/// - 仅当第 1 页恰好满 100 条且未含视频（少见）才继续翻页，保证结果准确不漏判；
/// - 全程持有共享 Semaphore（全局并发 ≤3），单请求间隔由 Client::wait_turn 统一节流。
async fn probe_child_has_video(state: &Arc<AppState>, child_fid: &str) -> bool {
    if let Some(has) = fresh_probe(state, child_fid) {
        return has;
    }
    let Ok(_permit) = state.probe_sem.clone().acquire_owned().await else {
        return false;
    };
    let first = match state.quark().list_page(child_fid, 1).await {
        Ok(r) => r,
        Err(_) => return false,
    };
    let has_in = |items: &[crate::quark::QFile]| {
        items
            .iter()
            .any(|f| f.file && rename::is_video(&f.file_name))
    };
    if has_in(&first.0) {
        cache_probe(state, child_fid, true);
        return true;
    }
    let n0 = first.0.len();
    if n0 < 100 || first.1.is_some_and(|t| n0 >= t) {
        cache_probe(state, child_fid, false);
        return false;
    }
    let mut seen = n0;
    for page in 2..=100 {
        match state.quark().list_page(child_fid, page).await {
            Ok((items, total)) => {
                if has_in(&items) {
                    cache_probe(state, child_fid, true);
                    return true;
                }
                let n = items.len();
                seen += n;
                if n < 100 || total.is_some_and(|t| seen >= t) {
                    break;
                }
            }
            Err(_) => return false,
        }
    }
    cache_probe(state, child_fid, false);
    false
}

async fn is_level2(state: &Arc<AppState>, parent_fid: &str, entries: &[FileEntry]) -> bool {
    if entries.iter().any(|e| !e.dir && e.is_video) || !entries.iter().any(|e| e.dir) {
        return false;
    }
    let cached_dir = state
        .level2_cache
        .lock()
        .unwrap()
        .get(parent_fid)
        .and_then(|c| {
            if c.at.elapsed() < LEVEL2_TTL {
                Some(c.level2)
            } else {
                None
            }
        });
    if let Some(v) = cached_dir {
        return v;
    }
    // 已知任一未过期缓存子目录含视频 → 直接判 true，零网络请求
    if entries
        .iter()
        .filter(|e| e.dir)
        .any(|e| fresh_probe(state, &e.fid) == Some(true))
    {
        state.level2_cache.lock().unwrap().insert(
            parent_fid.to_string(),
            super::Level2Entry {
                level2: true,
                at: Instant::now(),
            },
        );
        return true;
    }
    let cands: Vec<String> = entries
        .iter()
        .filter(|e| e.dir && fresh_probe(state, &e.fid).is_none())
        .take(LEVEL2_MAX_PROBES)
        .map(|e| e.fid.clone())
        .collect();

    use futures_util::StreamExt;
    // 并发 3 探测，任一子目录确认含视频即短路（未完成的请求立即取消，不再白跑剩余目录）
    let found = futures_util::stream::iter(cands.into_iter().map(|cfid| {
        let st = state.clone();
        async move { probe_child_has_video(&st, &cfid).await }
    }))
    .buffer_unordered(3)
    .any(futures_util::future::ready)
    .await;
    // 若因候选未取完（超 MAX_PROBES）而未找到，保持与原逻辑一致的保守判定（false），并缓存 5 分钟防反复探测
    state.level2_cache.lock().unwrap().insert(
        parent_fid.to_string(),
        super::Level2Entry {
            level2: found,
            at: Instant::now(),
        },
    );
    found
}

struct InflightGuard {
    set: Arc<std::sync::Mutex<HashSet<String>>>,
    fids: Vec<String>,
}
impl Drop for InflightGuard {
    fn drop(&mut self) {
        let mut s = self.set.lock().unwrap();
        for f in &self.fids {
            s.remove(f);
        }
    }
}

enum CountOutcome {
    Ok(usize),
    NormalFail,
    RiskFail,
    Skipped,
}

fn fail_ttl(long: bool) -> Duration {
    if long {
        FILE_FAIL_LONG_TTL
    } else {
        FILE_FAIL_SHORT_TTL
    }
}

fn is_risk_or_auth(e: &QuarkError) -> bool {
    match e {
        QuarkError::NoCookie | QuarkError::Unauthorized => true,
        QuarkError::Api {
            status,
            code,
            message,
        } => {
            *status == 429
                || *code == 429
                || message.contains("频繁")
                || message.contains("验证")
                || message.contains("风险")
                || message.to_ascii_lowercase().contains("too many")
        }
        QuarkError::Other(_) => false,
    }
}

/// 统计单个子文件夹直接包含的文件数（`file == true`，不含子文件夹），按 100 条/页翻全以保准确。
async fn count_child_files(state: &Arc<AppState>, child_fid: &str) -> Result<usize, QuarkError> {
    let mut files_cnt = 0usize;
    for page in 1..=100 {
        let Ok(_permit) = state.probe_sem.clone().acquire_owned().await else {
            return Err(QuarkError::Other("并发信号量已关闭".into()));
        };
        let (items, total) = state.quark().list_page(child_fid, page).await?;
        let n = items.len();
        files_cnt += items.iter().filter(|f| f.file).count();
        if n < 100 || total.is_some_and(|t| page * 100 >= t) {
            break;
        }
    }
    Ok(files_cnt)
}

fn evict_file_counts_if_needed(state: &AppState) {
    let mut cache = state.file_counts.lock().unwrap();
    if cache.len() < 2000 {
        return;
    }
    cache.retain(|_, c| c.at.elapsed() < FILE_COUNT_STALE_TTL);
    if cache.len() >= 2000 {
        let mut by_age: Vec<(String, Instant)> =
            cache.iter().map(|(k, v)| (k.clone(), v.at)).collect();
        by_age.sort_by_key(|(_, at)| *at);
        for (k, _) in by_age.into_iter().take(500) {
            cache.remove(&k);
        }
    }
}

/// GET /api/files/file-counts?fid=...&refresh=1&limit=12
/// 分批、低并发、去重、带失败冷却地返回子文件夹文件数：
/// - 每批最多 limit（默认 12、上限 16）个未缓存子文件夹，2 路并发拉页，受全局 Semaphore(3) 与 Client 120ms 节流约束；
/// - 已完成缓存（10 分钟内）直接随本批返回，前端一次拿到全部已知值；
/// - 同一子文件夹正在其他批次/标签页统计中时本批不重复请求（inflight 单飞去重）；
/// - 统计失败进入 45s 冷却（登录失效/429/风控关键词进入 180s 冷却并触发 risk_stop 跳过后续未发出的请求）；
/// - 返回 remaining（仍需补查且不在冷却中的数量，风控中止时为 0）供前端判断是否继续拉下一批。
async fn file_counts_batch(state: &Arc<AppState>, q: &HashMap<String, String>) -> Response {
    use std::sync::atomic::{AtomicBool, Ordering};

    let fid = q
        .get("fid")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| "0".into());
    let refresh = q.get("refresh").map(String::as_str) == Some("1");
    let limit = q
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(FILE_COUNT_BATCH_DEFAULT)
        .clamp(1, FILE_COUNT_BATCH_MAX);

    // 优先用 60s 内缓存的子文件夹列表（主列表 /api/files 已写入），避免每批额外请求父目录列表
    let all_fids: Vec<String> = {
        let cached = state.dir_children.lock().unwrap().get(&fid).and_then(|c| {
            if c.at.elapsed() < DIR_CHILDREN_TTL {
                Some(c.fids.clone())
            } else {
                None
            }
        });
        if let Some(v) = cached {
            v
        } else {
            let files = match state.quark().list(&fid).await {
                Ok(f) => f,
                Err(e) => return quark_err(&e),
            };
            let mut dirs: Vec<(String, String)> = files
                .into_iter()
                .filter(|f| !f.file)
                .map(|f| (f.file_name.to_lowercase(), f.fid))
                .collect();
            dirs.sort_by(|a, b| a.0.cmp(&b.0));
            let fids: Vec<String> = dirs.into_iter().map(|(_, id)| id).collect();
            let mut dc = state.dir_children.lock().unwrap();
            if dc.len() >= 1000 {
                dc.retain(|_, v| v.at.elapsed() < DIR_CHILDREN_TTL);
            }
            dc.insert(
                fid.clone(),
                super::DirChildrenEntry {
                    fids: fids.clone(),
                    at: Instant::now(),
                },
            );
            fids
        }
    };
    if all_fids.is_empty() {
        return json_response(
            200,
            &json!({"fid": fid, "counts": {}, "remaining": 0, "cooldown": false}),
        );
    }

    // 1) 汇总当前缓存中已有的值（10 分钟内新鲜值 + 30 分钟内旧值），让前端一次拿到所有已知数字
    let mut counts: HashMap<String, usize> = HashMap::new();
    {
        let cache = state.file_counts.lock().unwrap();
        for cfid in &all_fids {
            if let Some(c) = cache.get(cfid) {
                if c.at.elapsed() < FILE_COUNT_STALE_TTL {
                    counts.insert(cfid.clone(), c.file_count);
                }
            }
        }
    }

    // 2) 选出本批真正需要拉取的子文件夹（排除 inflight、失败冷却期内、以及非强制刷新下的新鲜缓存）
    let mut to_fetch: Vec<String> = {
        let fail = state.file_count_fail.lock().unwrap();
        let inflight = state.file_count_inflight.lock().unwrap();
        let cache = state.file_counts.lock().unwrap();
        all_fids
            .iter()
            .filter(|cfid| !inflight.contains(*cfid))
            .filter(|cfid| {
                !fail
                    .get(*cfid)
                    .is_some_and(|f| f.at.elapsed() < fail_ttl(f.long))
            })
            .filter(|cfid| {
                refresh
                    || cache
                        .get(*cfid)
                        .map(|c| c.at.elapsed() >= FILE_COUNT_TTL)
                        .unwrap_or(true)
            })
            .take(limit)
            .cloned()
            .collect()
    };
    let mut risk_hit = false;
    if !to_fetch.is_empty() {
        let set_arc = state.file_count_inflight.clone();
        {
            let mut s = set_arc.lock().unwrap();
            to_fetch.retain(|cfid| s.insert(cfid.clone()));
        }
        let _guard = InflightGuard {
            set: set_arc,
            fids: to_fetch.clone(),
        };

        let risk_stop = Arc::new(AtomicBool::new(false));
        use futures_util::StreamExt;
        let outcomes: Vec<(String, CountOutcome)> =
            futures_util::stream::iter(to_fetch.iter().cloned().map(|cfid| {
                let st = state.clone();
                let stop = risk_stop.clone();
                async move {
                    if stop.load(Ordering::Relaxed) {
                        return (cfid, CountOutcome::Skipped);
                    }
                    match count_child_files(&st, &cfid).await {
                        Ok(n) => (cfid, CountOutcome::Ok(n)),
                        Err(e) if is_risk_or_auth(&e) => {
                            stop.store(true, Ordering::Relaxed);
                            (cfid, CountOutcome::RiskFail)
                        }
                        Err(_) => (cfid, CountOutcome::NormalFail),
                    }
                }
            }))
            .buffer_unordered(2)
            .collect()
            .await;
        drop(_guard);

        evict_file_counts_if_needed(state);
        risk_hit = risk_stop.load(Ordering::Relaxed);
        let mut cache = state.file_counts.lock().unwrap();
        let mut fail = state.file_count_fail.lock().unwrap();
        for (cfid, outcome) in outcomes {
            match outcome {
                CountOutcome::Ok(n) => {
                    cache.insert(
                        cfid.clone(),
                        super::FileCountEntry {
                            file_count: n,
                            at: Instant::now(),
                        },
                    );
                    fail.remove(&cfid);
                    counts.insert(cfid, n);
                }
                CountOutcome::NormalFail => {
                    fail.insert(
                        cfid,
                        super::FileFailEntry {
                            at: Instant::now(),
                            long: false,
                        },
                    );
                }
                CountOutcome::RiskFail => {
                    fail.insert(
                        cfid,
                        super::FileFailEntry {
                            at: Instant::now(),
                            long: true,
                        },
                    );
                }
                CountOutcome::Skipped => {}
            }
        }
    }

    // 仍需补查且不在冷却期内的数量（风控/登录失效中止时为 0，前端停止自动重试）
    let remaining = if risk_hit {
        0
    } else {
        let fail = state.file_count_fail.lock().unwrap();
        let cache = state.file_counts.lock().unwrap();
        all_fids
            .iter()
            .filter(|cfid| {
                cache
                    .get(*cfid)
                    .is_none_or(|c| c.at.elapsed() >= FILE_COUNT_TTL)
            })
            .filter(|cfid| {
                !fail
                    .get(*cfid)
                    .is_some_and(|f| f.at.elapsed() < fail_ttl(f.long))
            })
            .count()
    };
    json_response(
        200,
        &json!({"fid": fid, "counts": counts, "remaining": remaining, "cooldown": risk_hit}),
    )
}

async fn file_rename(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let fid = v.get("fid").and_then(Value::as_str).unwrap_or("").trim();
    let old = v
        .get("old_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let new = v
        .get("new_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let is_dir = v.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
    if fid.is_empty() {
        return err_json(400, "缺少 fid");
    }
    if let Err(e) = validate_cloud_name(new) {
        return err_json(400, e);
    }
    if new == old {
        return json_response(200, &json!({"ok":true,"new_name":new}));
    }
    if !is_dir && rename::is_video(old) && !rename::is_video(new) {
        return err_json(
            400,
            "请保留视频扩展名（如 .mp4 / .mkv），否则媒体库无法识别",
        );
    }
    match state.quark().rename(fid, new).await {
        Ok(()) => json_response(200, &json!({"ok":true,"new_name":new})),
        Err(e) => quark_err(&e),
    }
}
fn validate_cloud_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("名称不能为空".into());
    }
    if name == "." || name == ".." {
        return Err("名称不合法".into());
    }
    if name.chars().count() > 200 {
        return Err("名称过长".into());
    }
    if name
        .chars()
        .any(|c| (c as u32) < 32 || c == '/' || c == '\\')
    {
        return Err("名称不能包含斜杠或控制字符".into());
    }
    Ok(())
}
async fn files_delete(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let fids: Vec<String> = v
        .get("fids")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if fids.is_empty() {
        return err_json(400, "缺少要删除的文件 fid");
    }
    match state.quark().delete(&fids).await {
        Ok(()) => json_response(200, &json!({"ok":true,"count":fids.len()})),
        Err(e) => quark_err(&e),
    }
}

fn path_base(p: &str) -> String {
    p.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("")
        .to_string()
}
fn clean_path(p: &str) -> String {
    let norm = p.replace('\\', "/");
    let parts: Vec<&str> = norm
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    format!("/{}", parts.join("/"))
}
fn sanitize_subdir(name: &str) -> String {
    let t = name.trim();
    if t.is_empty() || t == "/" || t == "." || t == ".." {
        return String::new();
    }
    strm::sanitize_segment(t)
        .trim_end_matches(".strm")
        .to_string()
}
fn unique_subdir(libs: &[Library], sub: &str, self_id: &str) -> String {
    let exists = |s: &str| {
        libs.iter()
            .any(|l| l.id != self_id && l.local_subdir.eq_ignore_ascii_case(s))
    };
    if !exists(sub) {
        return sub.into();
    }
    for i in 2..1000 {
        let c = format!("{sub}-{i}");
        if !exists(&c) {
            return c;
        }
    }
    format!("{sub}-{}", random_hex(2))
}

async fn add_library(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let fid = v.get("fid").and_then(Value::as_str).unwrap_or("").trim();
    if fid.is_empty() {
        return err_json(400, "缺少文件夹 fid");
    }
    let p = clean_path(v.get("path").and_then(Value::as_str).unwrap_or(""));
    let mut name = v
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if name.is_empty() {
        name = path_base(&p);
    }
    if name.is_empty() || name == "/" {
        name = "媒体库".into();
    }
    let mut sub = sanitize_subdir(&path_base(&p));
    if sub.is_empty() {
        sub = sanitize_subdir(&name);
    }
    if sub.is_empty() {
        sub = "library".into();
    }
    let raw_trail = v
        .get("trail")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut trail: Vec<TrailItem> = raw_trail
        .iter()
        .take(16)
        .filter_map(|t| {
            let f = t.get("fid")?.as_str()?.trim();
            let n = t.get("name")?.as_str()?.trim();
            if f.is_empty() || n.is_empty() {
                None
            } else {
                Some(TrailItem {
                    fid: f.into(),
                    name: n.into(),
                })
            }
        })
        .collect();
    if trail.last().map(|t| t.fid.as_str()) != Some(fid) {
        trail.clear();
    }
    let mut created = Library::default();
    let mut exists = false;
    let res = state.st.update(|c| {
        if c.libraries.iter().any(|l| l.remote_fid == fid) {
            exists = true;
            return Ok(());
        }
        sub = unique_subdir(&c.libraries, &sub, "");
        created = Library {
            id: random_hex(4),
            name,
            remote_fid: fid.into(),
            remote_path: p,
            trail,
            local_subdir: sub.clone(),
            enabled: true,
            file_count: 0,
            last_scan: None,
        };
        c.libraries.push(created.clone());
        Ok(())
    });
    if let Err(e) = res {
        return err_json(500, e.to_string());
    }
    if exists {
        return err_json(409, "该文件夹已经是媒体库");
    }
    json_response(201, &created)
}

async fn update_library(state: &Arc<AppState>, id: &str, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let mut found = None;
    let mut bad_sub = false;
    let r = state.st.update(|c| {
        let others = c.libraries.clone();
        if let Some(l) = c.libraries.iter_mut().find(|l| l.id == id) {
            if let Some(n) = v
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                l.name = n.into();
            }
            if let Some(s) = v.get("local_subdir").and_then(Value::as_str) {
                let sub = sanitize_subdir(s);
                if sub.is_empty() {
                    bad_sub = true;
                    return Ok(());
                }
                l.local_subdir = unique_subdir(&others, &sub, id);
            }
            if let Some(b) = v.get("enabled").and_then(Value::as_bool) {
                l.enabled = b;
            }
            found = Some(l.clone());
        }
        Ok(())
    });
    if let Err(e) = r {
        return err_json(500, e.to_string());
    }
    if bad_sub {
        return err_json(400, "本地子目录名不合法");
    }
    match found {
        Some(l) => json_response(200, &l),
        None => err_json(404, "媒体库不存在"),
    }
}
async fn reorder_libraries(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let ids: Vec<String> = v
        .get("ids")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    if ids.is_empty() {
        return err_json(400, "缺少排序列表");
    }
    let r = state.st.update(|c| {
        let by: HashMap<String, Library> = c
            .libraries
            .iter()
            .map(|l| (l.id.clone(), l.clone()))
            .collect();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for id in &ids {
            if let Some(l) = by.get(id) {
                if seen.insert(id.clone()) {
                    out.push(l.clone());
                }
            }
        }
        for l in &c.libraries {
            if !seen.contains(&l.id) {
                out.push(l.clone());
            }
        }
        c.libraries = out;
        Ok(())
    });
    match r {
        Ok(()) => json_response(200, &json!({"ok":true})),
        Err(e) => err_json(500, e.to_string()),
    }
}
fn delete_library(state: &Arc<AppState>, id: &str) -> Response {
    let mut found = false;
    let r = state.st.update(|c| {
        let before = c.libraries.len();
        c.libraries.retain(|l| l.id != id);
        found = c.libraries.len() < before;
        Ok(())
    });
    if let Err(e) = r {
        return err_json(500, e.to_string());
    }
    if !found {
        return err_json(404, "媒体库不存在");
    }
    let _ = state.st.drop_manifest(id);
    json_response(200, &json!({"ok":true}))
}

fn scan_busy_response() -> Response {
    err_json(409, "已有生成任务在进行中，请稍候")
}
fn ensure_base_url(state: &Arc<AppState>, h: &axum::http::HeaderMap) -> Option<String> {
    let cfg = state.st.config();
    let existing = cfg.public_base_url.trim().trim_end_matches('/').to_string();
    if !existing.is_empty() {
        return Some(existing);
    }
    let scheme = h
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .filter(|s| *s == "https" || *s == "http")
        .unwrap_or("http");
    let host = h
        .get("x-forwarded-host")
        .or_else(|| h.get("host"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_string();
    if host.is_empty() {
        return None;
    }
    let base = format!("{scheme}://{host}");
    let _ = state.st.update(|c| {
        if c.public_base_url.trim().is_empty() {
            c.public_base_url = base.clone();
        }
        Ok(())
    });
    Some(base)
}
async fn scan_library(state: &Arc<AppState>, id: &str, req: Request<Body>) -> Response {
    let hint = ensure_base_url(state, req.headers());
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let force = v.get("force").and_then(Value::as_bool).unwrap_or(false);
    run_scan(
        state.clone(),
        Some(id.to_string()),
        None,
        None,
        None,
        force,
        hint,
    )
    .await
}
async fn scan_all(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let hint = ensure_base_url(state, req.headers());
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let force = v.get("force").and_then(Value::as_bool).unwrap_or(false);
    let lib_id = v
        .get("library_id")
        .and_then(Value::as_str)
        .map(str::to_string);
    let sub_fid = v.get("sub_fid").and_then(Value::as_str).map(str::to_string);
    let sub_name = v
        .get("sub_name")
        .and_then(Value::as_str)
        .map(str::to_string);
    let ids = v.get("library_ids").and_then(Value::as_array).map(|a| {
        a.iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect::<Vec<_>>()
    });
    run_scan(state.clone(), lib_id, sub_fid, sub_name, ids, force, hint).await
}

pub async fn run_scan(
    state: Arc<AppState>,
    library_id: Option<String>,
    sub_fid: Option<String>,
    sub_name: Option<String>,
    library_ids: Option<Vec<String>>,
    force: bool,
    base_hint: Option<String>,
) -> Response {
    let Ok(guard) = state.sync_mu.clone().try_lock_owned() else {
        return scan_busy_response();
    };
    state
        .syncing
        .store(true, std::sync::atomic::Ordering::Relaxed);
    struct ResetGuard {
        _guard: tokio::sync::OwnedMutexGuard<()>,
        state: Arc<AppState>,
    }
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            self.state
                .syncing
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let _reset = ResetGuard {
        state: state.clone(),
        _guard: guard,
    };
    let q = state.quark();
    let cfg = state.st.config();
    let build = |fid: &str, name: &str| {
        state.stream_url(
            base_hint
                .as_deref()
                .unwrap_or(if cfg.public_base_url.is_empty() {
                    "http://localhost:28090"
                } else {
                    &cfg.public_base_url
                }),
            fid,
            name,
        )
    };

    if let Some(sf) = sub_fid.filter(|s| !s.is_empty()) {
        let owner = library_id
            .as_deref()
            .and_then(|id| state.find_library(id))
            .or_else(|| cfg.libraries.first().cloned());
        let Some(lib) = owner else {
            return err_json(404, "媒体库不存在");
        };
        let sn = sub_name.unwrap_or_default();
        let sum = strm::sync_subtree(q.as_ref(), &state.st, &lib, &sf, &sn, force, &build).await;
        update_lib_scan(&state, &lib.id, &sum);
        if sum.error.is_empty() {
            super::scrape_jobs::trigger_auto(
                &state,
                &lib,
                &strm::subtree_rel(&lib.local_subdir, &sn),
            );
        }
        return json_response(
            200,
            &json!({"ok":sum.error.is_empty(),"name":if sn.is_empty(){&lib.name}else{&sn},"summary":sum}),
        );
    }

    let libs: Vec<Library> = if let Some(ref id) = library_id {
        let Some(l) = state.find_library(id) else {
            return err_json(404, "媒体库不存在");
        };
        vec![l]
    } else if let Some(ids) = library_ids.filter(|v| !v.is_empty()) {
        cfg.libraries
            .iter()
            .filter(|l| ids.contains(&l.id))
            .cloned()
            .collect()
    } else {
        cfg.libraries
            .iter()
            .filter(|l| l.enabled)
            .cloned()
            .collect()
    };
    if library_id.is_some() && libs.is_empty() {
        return err_json(404, "媒体库不存在");
    }
    let mut results = Vec::new();
    let mut first_sum = ScanSummary::default();
    for (idx, lib) in libs.iter().enumerate() {
        let sum = strm::sync_library(q.as_ref(), &state.st, lib, force, &build).await;
        if idx == 0 {
            first_sum = sum.clone();
        }
        update_lib_scan(&state, &lib.id, &sum);
        if sum.error.is_empty() {
            super::scrape_jobs::trigger_auto(&state, lib, "");
        }
        results.push(json!({"library_id":lib.id,"id":lib.id,"name":lib.name,"summary":sum}));
    }
    if library_id.is_some() && libs.len() == 1 {
        return json_response(
            200,
            &json!({"ok":first_sum.error.is_empty(),"name":libs[0].name,"summary":first_sum,"results":results}),
        );
    }
    json_response(200, &json!({"ok":true,"results":results}))
}
fn update_lib_scan(state: &AppState, id: &str, sum: &ScanSummary) {
    let count = state.st.manifest(&manifest_lib_id(state, id)).len();
    let _ = state.st.update(|c| {
        if let Some(l) = c.libraries.iter_mut().find(|l| l.id == id) {
            l.file_count = count;
            l.last_scan = Some(sum.clone());
        }
        Ok(())
    });
}
fn manifest_lib_id(_s: &AppState, id: &str) -> String {
    id.to_string()
}

fn stream_url(state: &Arc<AppState>, q: &HashMap<String, String>, req: &Request<Body>) -> Response {
    let fid = q.get("fid").map(String::as_str).unwrap_or("").trim();
    if fid.is_empty() {
        return err_json(400, "缺少 fid");
    }
    let base = state.ensure_base_url(req);
    if base.is_empty() {
        return err_json(400, "无法确定访问地址，请先在设置中填写基础地址");
    }
    let name = q.get("name").map(String::as_str).unwrap_or("");
    json_response(200, &json!({"url":state.stream_url(&base,fid,name)}))
}

fn validate_new_name(old: &str, new: &str) -> Result<(), &'static str> {
    if new.is_empty() {
        return Err("新名称为空");
    }
    if new.chars().count() > 180 {
        return Err("新名称过长");
    }
    if new.chars().any(strm::is_invalid_name_char) {
        return Err("新名称包含非法字符");
    }
    if !rename::is_video(new) {
        return Err("新名称必须保留视频扩展名");
    }
    if rename::extension(old).to_lowercase() != rename::extension(new).to_lowercase() {
        return Err("不能修改扩展名");
    }
    Ok(())
}

async fn rename_preview(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let fid = v.get("fid").and_then(Value::as_str).unwrap_or("").trim();
    if fid.is_empty() {
        return err_json(400, "缺少文件夹 fid");
    }
    let fp = clean_path(v.get("folder_path").and_then(Value::as_str).unwrap_or(""));
    let mut fname = v
        .get("folder_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if fname.is_empty() {
        fname = path_base(&fp);
    }
    if fname.is_empty() {
        fname = "未命名剧集".into();
    }
    let mut items = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    collect_rename_dirs(state, fid, &fname, 0, &mut items, &mut warnings, &mut 0).await;
    if items.is_empty() && !warnings.is_empty() {
        return err_json(502, warnings.join("；"));
    }
    let plan = rename::build_plan(
        &fname,
        items,
        rename::Options {
            series: v
                .get("series")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .into(),
            season: v.get("season").and_then(Value::as_i64).unwrap_or(0) as i32,
        },
    );
    json_response(
        200,
        &json!({"plan":plan,"folder":{"fid":fid,"name":fname,"path":fp},"warning":warnings.join("；")}),
    )
}
fn collect_rename_dirs<'a>(
    state: &'a Arc<AppState>,
    fid: &'a str,
    dname: &'a str,
    depth: usize,
    items: &'a mut Vec<rename::Item>,
    warnings: &'a mut Vec<String>,
    listed: &'a mut usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        if *listed >= 80 {
            return;
        }
        *listed += 1;
        let files = match state.quark().list(fid).await {
            Ok(f) => f,
            Err(e) => {
                warnings.push(format!("读取子目录 {dname} 失败: {e}"));
                return;
            }
        };
        for f in files {
            if !f.is_dir() {
                if rename::is_video(&f.file_name) {
                    items.push(rename::Item {
                        fid: f.fid,
                        name: f.file_name,
                        dir_fid: fid.into(),
                        dir_name: dname.into(),
                    });
                }
            } else if depth < 2 {
                collect_rename_dirs(
                    state,
                    &f.fid,
                    &f.file_name,
                    depth + 1,
                    items,
                    warnings,
                    listed,
                )
                .await;
            }
        }
    })
}

async fn rename_apply(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let arr = v
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if arr.is_empty() {
        return err_json(400, "没有需要重命名的文件");
    }
    if arr.len() > 500 {
        return err_json(400, "单次最多重命名 500 个文件");
    }
    let mut pending = vec![false; arr.len()];
    let mut results = vec![RenameItem::default(); arr.len()];
    let mut seen: HashMap<String, usize> = HashMap::new();
    for (i, it) in arr.iter().enumerate() {
        let fid = it
            .get("fid")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let dir_fid = it
            .get("dir_fid")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let old = it
            .get("old_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let new = it
            .get("new_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let mut r = RenameItem {
            fid,
            old_name: old.clone(),
            new_name: new.clone(),
            dir_fid: dir_fid.clone(),
            ok: false,
            message: String::new(),
        };
        if r.fid.is_empty() {
            r.message = "缺少 fid".into();
        } else if new == old {
            r.ok = true;
            r.message = "名称未变化，已跳过".into();
        } else if let Err(e) = validate_new_name(&old, &new) {
            r.message = e.into();
        } else {
            let key = format!("{}|{}", dir_fid, new.to_lowercase());
            if seen.get(&key).is_some_and(|p| pending[*p]) {
                r.message = "批次内目标名称重复".into();
            } else {
                seen.insert(key, i);
                pending[i] = true;
            }
        }
        results[i] = r;
    }
    let (mut ok_count, mut fail_count, mut abort) = (0, 0, String::new());
    for i in 0..arr.len() {
        if !pending[i] {
            continue;
        }
        if !abort.is_empty() {
            results[i].message = abort.clone();
            continue;
        }
        match state
            .quark()
            .rename(&results[i].fid, &results[i].new_name)
            .await
        {
            Ok(()) => {
                results[i].ok = true;
                results[i].message = "重命名成功".into();
                ok_count += 1;
            }
            Err(e) => {
                if e.is_auth() {
                    abort = "夸克登录已失效，请重新登录后重试".into();
                }
                results[i].message = if e.is_auth() {
                    abort.clone()
                } else {
                    e.short_message()
                };
            }
        }
    }
    for r in &results {
        if !r.ok {
            fail_count += 1;
        }
    }
    let mut batch_id = String::new();
    if ok_count > 0 {
        batch_id = random_hex(6);
        let _ = state.st.add_rename_batch(RenameBatch {
            id: batch_id.clone(),
            at: now_ms(),
            folder_fid: v
                .get("folder_fid")
                .and_then(Value::as_str)
                .unwrap_or("")
                .into(),
            folder_path: v
                .get("folder_path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .into(),
            series: v.get("series").and_then(Value::as_str).unwrap_or("").into(),
            items: results.clone(),
            undone: false,
            undone_at: 0,
            undo_ok: 0,
            undo_fail: 0,
        });
    }
    json_response(
        200,
        &json!({"batch_id":batch_id,"results":results,"ok":ok_count,"failed":fail_count}),
    )
}
fn rename_history(state: &Arc<AppState>) -> Response {
    let mut b = state.st.renames();
    b.truncate(20);
    json_response(200, &json!({"batches":b}))
}
fn clear_renames(state: &Arc<AppState>) -> Response {
    match state.st.clear_renames() {
        Ok(n) => json_response(200, &json!({"ok":true,"cleared":n})),
        Err(e) => err_json(500, e.to_string()),
    }
}
fn clear_plays(state: &Arc<AppState>) -> Response {
    match state.st.clear_plays() {
        Ok(n) => {
            state.plays.lock().unwrap().clear();
            json_response(200, &json!({"ok":true,"cleared":n}))
        }
        Err(e) => err_json(500, e.to_string()),
    }
}
async fn rename_undo(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match super::body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let id = v.get("id").and_then(Value::as_str).unwrap_or("");
    let Some(b) = state.st.renames().into_iter().find(|b| b.id == id) else {
        return err_json(404, "未找到该重命名记录");
    };
    if b.undone {
        return err_json(400, "该批次已经撤销过了");
    }
    let (mut ok_n, mut fail_n, mut first_err) = (0, 0, String::new());
    for it in b.items.iter().rev() {
        if !it.ok || it.old_name == it.new_name {
            continue;
        }
        match state.quark().rename(&it.fid, &it.old_name).await {
            Ok(()) => ok_n += 1,
            Err(e) => {
                fail_n += 1;
                if first_err.is_empty() {
                    first_err = e.short_message();
                }
            }
        }
    }
    let _ = state.st.update_rename_batch(id, |b| {
        b.undone = true;
        b.undone_at = now_ms();
        b.undo_ok = ok_n;
        b.undo_fail = fail_n;
    });
    if first_err.is_empty() {
        json_response(200, &json!({"ok":ok_n,"failed":fail_n}))
    } else {
        json_response(
            200,
            &json!({"ok":ok_n,"failed":fail_n,"message":format!("部分文件撤销失败: {first_err}")}),
        )
    }
}

pub fn _unused(_: QuarkError) {}
