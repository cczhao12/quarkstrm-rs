use super::{AppState, PendingScrape, body_json, err_json, json_response};
use crate::quark::QFile;
use crate::scrape::engine::{Engine, ItemOutcome, Opts};
use crate::scrape::tmdb::Tmdb;
use crate::store::{Library, ScrapeRecord, now_ms};
use crate::strm::{Lister, safe_join, sanitize_segment, subtree_rel};
use axum::{
    body::Body,
    http::{Method, Request},
    response::Response,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

struct Job {
    libs: Vec<Library>,
    only_key: String,
    force: bool,
}

pub async fn dispatch(
    state: &Arc<AppState>,
    rest: &[&str],
    method: Method,
    req: Request<Body>,
) -> Response {
    match (method, rest) {
        (Method::GET, []) => state_json(state),
        (Method::POST, ["run"]) => run_api(state, req).await,
        (Method::POST, ["match"]) => match_api(state, req).await,
        (Method::POST, ["refresh"]) => refresh_api(state, req).await,
        (Method::POST, ["folder"]) => folder_api(state, req).await,
        (Method::POST, ["folders"]) => folders_api(state, req).await,
        (Method::POST, ["cleanup"]) => cleanup_api(state, req).await,
        _ => err_json(404, "接口不存在"),
    }
}

fn state_json(state: &AppState) -> Response {
    let cfg = state.st.config();
    let mut items: Vec<Value> = state.st.scrapes().into_values().map(|r| {
        json!({"key":r.key,"kind":r.kind,"query":r.query,"manual_id":r.manual_id,"matched_id":r.matched_id,"title":r.title,"year":r.year,"status":r.status,"message":r.message,"files":r.files.len(),"diag":r.diag,"updated_at":r.updated_at})
    }).collect();
    items.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
    json_response(
        200,
        &json!({"running":state.scraping.load(std::sync::atomic::Ordering::Relaxed),"enabled":cfg.scrape_enabled,"key_set":!cfg.scrape_api_key.trim().is_empty(),"proxy":cfg.scrape_proxy,"items":items}),
    )
}
fn precheck(state: &AppState) -> Result<(), (u16, String)> {
    if state.st.config().scrape_api_key.trim().is_empty() {
        return Err((412, "请先在「设置 → 自动刮削」中填写 TMDB API Key".into()));
    }
    if state.scraping.load(std::sync::atomic::Ordering::Relaxed) {
        return Err((409, "已有刮削任务在进行中，请稍候".into()));
    }
    Ok(())
}
fn pre_err(e: (u16, String)) -> Response {
    err_json(e.0, e.1)
}
async fn opt_json(req: Request<Body>) -> Result<Value, Response> {
    let b = axum::body::to_bytes(req.into_body(), 2 << 20)
        .await
        .map_err(|_| err_json(400, "请求内容格式不正确"))?;
    if b.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(&b).map_err(|_| err_json(400, "请求内容格式不正确"))
}
fn find_lib(state: &AppState, id: &str) -> Option<Library> {
    state.st.config().libraries.into_iter().find(|l| l.id == id)
}
fn lib_for_key(state: &AppState, key: &str) -> Option<Library> {
    state.st.config().libraries.into_iter().find(|l| {
        let sub = sanitize_segment(&l.local_subdir);
        key == sub || key.starts_with(&format!("{sub}/"))
    })
}

async fn run_api(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v = match opt_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if let Err(e) = precheck(state) {
        return pre_err(e);
    }
    let id = v
        .get("library_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let force = v.get("force").and_then(Value::as_bool).unwrap_or(false);
    let libs = if !id.is_empty() {
        match find_lib(state, id) {
            Some(l) => vec![l],
            None => return err_json(404, "媒体库不存在"),
        }
    } else {
        state.st.config().libraries
    };
    if libs.is_empty() {
        return err_json(400, "还没有媒体库，请先生成 STRM");
    }
    match start_jobs(
        state.clone(),
        vec![Job {
            libs,
            only_key: String::new(),
            force,
        }],
        None,
    ) {
        Ok(()) => json_response(200, &json!({"started":true})),
        Err(e) => pre_err(e),
    }
}
async fn match_api(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let key = v
        .get("key")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let tid = v.get("tmdb_id").and_then(Value::as_i64).unwrap_or(0);
    if key.is_empty() {
        return err_json(400, "缺少目录标识");
    }
    if tid < 0 {
        return err_json(400, "TMDB ID 不正确");
    }
    if let Err(e) = precheck(state) {
        return pre_err(e);
    }
    let Some(lib) = lib_for_key(state, &key) else {
        return err_json(404, "未找到该目录所属的媒体库");
    };
    match start_jobs(
        state.clone(),
        vec![Job {
            libs: vec![lib],
            only_key: key,
            force: true,
        }],
        Some(tid),
    ) {
        Ok(()) => json_response(200, &json!({"started":true})),
        Err(e) => pre_err(e),
    }
}
async fn refresh_api(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let key = v
        .get("key")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if key.is_empty() {
        return err_json(400, "缺少目录标识");
    }
    if let Err(e) = precheck(state) {
        return pre_err(e);
    }
    let Some(lib) = lib_for_key(state, &key) else {
        return err_json(404, "未找到该目录所属的媒体库");
    };
    let force = v.get("force").and_then(Value::as_bool).unwrap_or(false);
    match start_jobs(
        state.clone(),
        vec![Job {
            libs: vec![lib],
            only_key: key,
            force,
        }],
        None,
    ) {
        Ok(()) => json_response(200, &json!({"started":true})),
        Err(e) => pre_err(e),
    }
}
async fn folder_api(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if let Err(e) = precheck(state) {
        return pre_err(e);
    }
    let Some(lib) = find_lib(
        state,
        v.get("library_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
    ) else {
        return err_json(404, "未找到该目录所属的媒体库");
    };
    let sub = v
        .get("sub_name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .trim_matches('/')
        .to_string();
    let key = subtree_rel(&lib.local_subdir, &sub);
    if !dir_has_strm(&state.st.strm_dir().join(&key), 4) {
        return err_json(400, "该目录还没有生成 STRM，请先点「生成STRM」");
    }
    let force = v.get("force").and_then(Value::as_bool).unwrap_or(false);
    match start_jobs(
        state.clone(),
        vec![Job {
            libs: vec![lib],
            only_key: key.clone(),
            force,
        }],
        None,
    ) {
        Ok(()) => json_response(200, &json!({"started":true,"key":key})),
        Err(e) => pre_err(e),
    }
}
async fn folders_api(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let items = v
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if items.is_empty() {
        return err_json(400, "请选择要刮削的目录");
    }
    if let Err(e) = precheck(state) {
        return pre_err(e);
    }
    let force = v.get("force").and_then(Value::as_bool).unwrap_or(false);
    let mut jobs = Vec::new();
    let count = items.len();
    for it in &items {
        let Some(lib) = find_lib(
            state,
            it.get("library_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim(),
        ) else {
            return err_json(404, "未找到该目录所属的媒体库");
        };
        let sub = it
            .get("sub_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .trim_matches('/');
        let key = subtree_rel(&lib.local_subdir, sub);
        if !dir_has_strm(&state.st.strm_dir().join(&key), 4) {
            return err_json(400, "所选目录还没有生成 STRM，请先生成 STRM");
        }
        jobs.push(Job {
            libs: vec![lib],
            only_key: key,
            force,
        });
    }
    match start_jobs(state.clone(), jobs, None) {
        Ok(()) => json_response(200, &json!({"started":true,"count":count})),
        Err(e) => pre_err(e),
    }
}

fn start_jobs(
    state: Arc<AppState>,
    mut jobs: Vec<Job>,
    match_manual_id: Option<i64>,
) -> Result<(), (u16, String)> {
    let Ok(guard) = state.scrape_mu.clone().try_lock_owned() else {
        return Err((409, "已有刮削任务在进行中，请稍候".into()));
    };
    let cfg = state.st.config();
    if cfg.scrape_api_key.trim().is_empty() {
        return Err((412, "请先在「设置 → 自动刮削」中填写 TMDB API Key".into()));
    }
    let tmdb = match Tmdb::new(&cfg.scrape_api_key, &cfg.scrape_proxy) {
        Ok(t) => Arc::new(t),
        Err(e) => return Err((500, format!("初始化 TMDB 客户端失败: {e}"))),
    };
    if let Some(mid) = match_manual_id {
        let key = jobs[0].only_key.clone();
        let mut rec = state.st.get_scrape(&key).unwrap_or_else(|| ScrapeRecord {
            key: key.clone(),
            kind: "tv".into(),
            status: "pending".into(),
            ..Default::default()
        });
        rec.manual_id = mid;
        rec.key = key;
        state
            .st
            .put_scrape(rec)
            .map_err(|e| (500, format!("保存匹配失败: {e}")))?;
    }
    state
        .scraping
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let st_cb = state.clone();
    tokio::spawn(async move {
        let _guard = guard;
        loop {
            for job in &jobs {
                run_job(&st_cb, tmdb.clone(), job).await;
            }
            let next = { state_pop(&st_cb) };
            match next {
                Some(p) => {
                    jobs = vec![Job {
                        libs: p.libs,
                        only_key: p.key,
                        force: p.force,
                    }]
                }
                None => break,
            }
        }
        st_cb
            .scraping
            .store(false, std::sync::atomic::Ordering::Relaxed);
        notify_jellyfin(&st_cb).await;
    });
    Ok(())
}
fn state_pop(state: &Arc<AppState>) -> Option<PendingScrape> {
    state.scrape_q.lock().unwrap().pop_front()
}

pub fn trigger_auto(state: &Arc<AppState>, lib: &Library, key: &str) {
    let cfg = state.st.config();
    if !cfg.scrape_enabled || cfg.scrape_api_key.trim().is_empty() {
        return;
    }
    if state.scraping.load(std::sync::atomic::Ordering::Relaxed) {
        let mut q = state.scrape_q.lock().unwrap();
        if !q.iter().any(|p| p.key == key) && q.len() < 64 {
            q.push_back(PendingScrape {
                libs: vec![lib.clone()],
                key: key.into(),
                force: false,
            });
        }
        return;
    }
    let _ = start_jobs(
        state.clone(),
        vec![Job {
            libs: vec![lib.clone()],
            only_key: key.into(),
            force: false,
        }],
        None,
    );
}

fn dir_has_strm(dir: &Path, depth: i32) -> bool {
    let Ok(rd) = fs::read_dir(dir) else {
        return false;
    };
    let mut dirs = Vec::new();
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            dirs.push(p);
        } else if p
            .extension()
            .is_some_and(|x| x.eq_ignore_ascii_case("strm"))
        {
            return true;
        }
    }
    depth > 0 && dirs.iter().any(|d| dir_has_strm(d, depth - 1))
}

async fn run_job(state: &Arc<AppState>, tmdb: Arc<Tmdb>, job: &Job) {
    let base_keys = target_keys(state, job);
    let strm_root = state.st.strm_dir();
    let mut expanded: Vec<(String, Library)> = Vec::new();
    for bk in &base_keys {
        let lib = job
            .libs
            .iter()
            .find(|l| {
                let sub = sanitize_segment(&l.local_subdir);
                bk == &sub || bk.starts_with(&format!("{sub}/"))
            })
            .or_else(|| job.libs.first());
        let Some(lib) = lib else {
            continue;
        };
        let lib_sub = sanitize_segment(&lib.local_subdir);
        for ck in expand_targets(&strm_root, &lib_sub, bk) {
            if !expanded.iter().any(|(k, _)| k == &ck) {
                expanded.push((ck, lib.clone()));
            }
        }
    }

    let eng = Engine::new(tmdb, strm_root);
    let root_prev = if job.only_key.is_empty() {
        None
    } else {
        state.st.get_scrape(&job.only_key)
    };
    let mut cleaned_keys = std::collections::HashSet::new();
    for (key, lib) in expanded {
        if job.force {
            if let Some(r) = state.st.get_scrape(&key) {
                cleanup_record_files(state, &r);
            }
            // 父级容器目录若以前作为整体刮过，覆盖模式下也清理一次其旧记录文件
            for bk in &base_keys {
                if bk != &key && cleaned_keys.insert(bk.clone()) {
                    if let Some(r) = state.st.get_scrape(bk) {
                        cleanup_record_files(state, &r);
                    }
                }
            }
        }
        let prev = state.st.get_scrape(&key);
        let manual_id = prev
            .as_ref()
            .map(|p| p.manual_id)
            .filter(|m| *m > 0)
            .or_else(|| root_prev.as_ref().map(|p| p.manual_id).filter(|m| *m > 0))
            .unwrap_or(0);
        let qtext = prev
            .as_ref()
            .map(|p| p.query.clone())
            .filter(|q| !q.trim().is_empty())
            .or_else(|| root_prev.as_ref().map(|p| p.query.clone()))
            .unwrap_or_default();
        let Some(local_lister) = build_local_lister(state, &key, &lib) else {
            continue;
        };
        let name = key.rsplit('/').next().unwrap_or(&key).to_string();
        let parent = key
            .rfind('/')
            .map(|i| key[..i].to_string())
            .unwrap_or_else(|| lib.local_subdir.clone());
        let kind = if detect_movie(&local_lister, &key) {
            "movie"
        } else {
            "tv"
        };
        let opt = Opts {
            lang: "zh-CN".into(),
            force_overwrite: job.force,
            pick_images: true,
            series: String::new(),
            custom_series_fid: String::new(),
            output_dir: key.clone(),
        };
        let oc = eng
            .scrape_one(
                &local_lister,
                &parent,
                &key,
                &name,
                kind,
                manual_id,
                &qtext,
                &opt,
            )
            .await;
        save_outcome(state, &key, &oc, prev.as_ref());
    }
}
fn save_outcome(state: &AppState, key: &str, oc: &ItemOutcome, prev: Option<&ScrapeRecord>) {
    let rec = ScrapeRecord {
        key: key.into(),
        kind: oc.kind.clone(),
        query: oc.query.clone(),
        manual_id: oc.manual_id,
        matched_id: oc.matched_id,
        title: oc.title.clone(),
        year: oc.year.clone(),
        status: oc.status.clone(),
        message: oc.message.clone(),
        files: oc.files.clone(),
        diag: prev.map(|p| p.diag.clone()).unwrap_or_default(),
        updated_at: now_ms(),
    };
    let _ = state.st.put_scrape(rec);
}

fn target_keys(state: &AppState, job: &Job) -> Vec<String> {
    if !job.only_key.is_empty() {
        return vec![job.only_key.clone()];
    }
    // 整库任务：每个媒体库先以库根为起点，由 expand_targets 展开为具体剧目/电影目录
    // （避免把含多个子剧的库根当成一部剧刮，也避免 .strm 直接位于库根时漏刮）。
    let root = state.st.strm_dir();
    let mut keys = Vec::new();
    for lib in &job.libs {
        let sub = sanitize_segment(&lib.local_subdir);
        let base = root.join(&sub);
        if base.is_dir() && dir_has_strm(&base, 3) {
            keys.push(sub);
        }
    }
    keys.sort();
    keys.dedup();
    keys
}

fn is_season_folder_name(name: &str) -> bool {
    let t = name.trim();
    if t.is_empty() {
        return false;
    }
    let l = t.to_ascii_lowercase();
    let prefix_hit = l.starts_with('s') || l.starts_with("season") || t.starts_with('第');
    prefix_hit && crate::rename::dir_season_number(t).is_some()
}

fn direct_strm_info(abs: &Path) -> (usize, bool) {
    let mut count = 0usize;
    let mut has_ep_marker = false;
    if let Ok(rd) = fs::read_dir(abs) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_file()
                && p.extension()
                    .is_some_and(|x| x.eq_ignore_ascii_case("strm"))
            {
                count += 1;
                let fname = e.file_name().to_string_lossy().into_owned();
                if crate::rename::has_episode_marker(&fname) {
                    has_ep_marker = true;
                }
            }
        }
    }
    (count, has_ep_marker)
}

fn child_strm_dirs(abs: &Path) -> Vec<(String, std::path::PathBuf)> {
    let mut out = Vec::new();
    if let Ok(rd) = fs::read_dir(abs) {
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() && dir_has_strm(&p, 3) {
                out.push((e.file_name().to_string_lossy().into_owned(), p));
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// 将选中的目录 key 解析为真正应该作为一部剧/一部电影来刮的具体目录：
/// - 选中季目录（Season 1/S01/第1季等）→ 上溯到所属剧目录；
/// - 媒体库根或纯分类目录（内部是多个剧目/电影子文件夹，本身没有直接剧集文件）→ 递归展开各子目录；
/// - 含季子目录或含剧集标记文件的目录 → 保持为剧目根目录本身。
fn expand_targets(strm_root: &Path, lib_sub: &str, key: &str) -> Vec<String> {
    expand_inner(strm_root, lib_sub, key, 0)
}

fn expand_inner(strm_root: &Path, lib_sub: &str, key: &str, depth: i32) -> Vec<String> {
    if depth > 6 || key.is_empty() {
        return Vec::new();
    }
    let Some(abs) = safe_join(strm_root, key) else {
        return Vec::new();
    };
    if !abs.is_dir() {
        return vec![key.to_string()];
    }
    let seg = key.rsplit('/').next().unwrap_or(key);
    if is_season_folder_name(seg) {
        if let Some((parent, _)) = key.rsplit_once('/') {
            if !parent.is_empty() {
                return expand_inner(strm_root, lib_sub, parent, depth + 1);
            }
        }
    }
    let children = child_strm_dirs(&abs);
    if children.is_empty() {
        return vec![key.to_string()];
    }
    let season_child_count = children
        .iter()
        .filter(|(n, _)| is_season_folder_name(n))
        .count();
    let (direct_count, direct_has_ep) = direct_strm_info(&abs);

    if season_child_count > 0 {
        // 只要存在季命名的子文件夹，就视为剧目根（不再把季目录拆成独立剧）
        return vec![key.to_string()];
    }
    if direct_has_ep {
        return vec![key.to_string()];
    }
    let is_pure_container = direct_count == 0 || (key == lib_sub && season_child_count == 0);
    if !is_pure_container {
        return vec![key.to_string()];
    }
    let mut out = Vec::new();
    for (cname, _) in &children {
        let ck = format!("{key}/{}", sanitize_segment(cname));
        for sub_k in expand_inner(strm_root, lib_sub, &ck, depth + 1) {
            if !out.contains(&sub_k) {
                out.push(sub_k);
            }
        }
    }
    if out.is_empty() {
        vec![key.to_string()]
    } else {
        out
    }
}

fn detect_movie(l: &LocalLister, root: &str) -> bool {
    let files: Vec<&QFile> = l
        .map
        .get(root)
        .into_iter()
        .flatten()
        .filter(|f| f.file && crate::rename::is_video(&f.file_name))
        .collect();
    if files.is_empty()
        || files
            .iter()
            .any(|f| crate::rename::has_episode_marker(&f.file_name))
    {
        return false;
    }
    let prefix = format!("{root}/");
    for (k, entries) in &l.map {
        let Some(rest) = k.strip_prefix(&prefix) else {
            continue;
        };
        if rest.is_empty() || rest.contains('/') {
            continue;
        }
        let child_name = l
            .map
            .get(root)
            .into_iter()
            .flatten()
            .find(|f| !f.file && &f.fid == k)
            .map(|f| f.file_name.as_str())
            .unwrap_or(rest);
        if is_season_folder_name(child_name) {
            return false;
        }
        let mut child_videos = 0usize;
        let mut child_numeric = 0usize;
        for f in entries.iter().filter(|f| f.file) {
            child_videos += 1;
            if crate::rename::has_episode_marker(&f.file_name) {
                return false;
            }
            let stem = f
                .file_name
                .rfind('.')
                .map(|i| &f.file_name[..i])
                .unwrap_or(&f.file_name);
            if stem.parse::<i32>().is_ok_and(|n| (1..=300).contains(&n)) {
                child_numeric += 1;
            }
        }
        if child_videos > 0 && child_numeric >= 2 {
            return false;
        }
    }
    // 根目录直接平铺大量纯数字集号文件时视为剧集而非电影
    let numeric_count = files
        .iter()
        .filter(|f| {
            let stem = f
                .file_name
                .rfind('.')
                .map(|i| &f.file_name[..i])
                .unwrap_or(&f.file_name);
            stem.parse::<i32>().is_ok_and(|n| (1..=300).contains(&n))
        })
        .count();
    !(numeric_count >= 2 && numeric_count * 2 >= files.len())
}

struct LocalLister {
    map: HashMap<String, Vec<QFile>>,
}
impl Lister for LocalLister {
    fn list<'a>(
        &'a self,
        fid: &'a str,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<Vec<QFile>>> + Send + 'a>> {
        Box::pin(async move { Ok(self.map.get(fid).cloned().unwrap_or_default()) })
    }
}

fn build_local_lister(state: &AppState, root_key: &str, lib: &Library) -> Option<LocalLister> {
    let strm_root = state.st.strm_dir();
    let root_abs = safe_join(&strm_root, root_key)?;
    if !root_abs.is_dir() {
        return None;
    }
    let manifest = state.st.manifest(&lib.id);
    let mut map: HashMap<String, Vec<QFile>> = HashMap::new();
    fill_map(&strm_root, &root_abs, root_key, &manifest, &mut map, 0);
    Some(LocalLister { map })
}
fn fill_map(
    root: &Path,
    cur: &Path,
    cur_rel: &str,
    manifest: &HashMap<String, crate::store::ManifestEntry>,
    map: &mut HashMap<String, Vec<QFile>>,
    depth: i32,
) {
    map.entry(cur_rel.to_string()).or_default();
    let Ok(rd) = fs::read_dir(cur) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        let fname = e.file_name().to_string_lossy().into_owned();
        if p.is_dir() {
            if depth >= 4 {
                continue;
            }
            let child_rel = format!("{cur_rel}/{}", sanitize_segment(&fname));
            let child_clean = safe_rel(&child_rel);
            map.entry(cur_rel.into()).or_default().push(QFile {
                fid: child_clean.clone(),
                file_name: fname,
                pdir_fid: cur_rel.into(),
                dir: true,
                ..Default::default()
            });
            fill_map(root, &p, &child_clean, manifest, map, depth + 1);
        } else if p
            .extension()
            .is_some_and(|x| x.eq_ignore_ascii_case("strm"))
        {
            let rel = rel_slash(p.strip_prefix(root).unwrap_or(&p));
            // NFO/图片命名严格使用磁盘上实际的 .strm 文件名 stem（与 STRM 文件名一一对应，避免云端原名含非法字符或超长导致错位）
            let local_stem = &fname[..fname.len().saturating_sub(5)];
            let (fid, vname) = if let Some(m) = manifest.get(&rel) {
                let raw_ext = crate::rename::extension(&m.name);
                let ext = if raw_ext.is_empty() { ".mkv" } else { raw_ext };
                (m.fid.clone(), format!("{local_stem}{ext}"))
            } else {
                let txt = fs::read_to_string(&p).unwrap_or_default();
                let ufid = txt
                    .split("/s/")
                    .nth(1)
                    .and_then(|s| s.split('/').next())
                    .unwrap_or("")
                    .to_string();
                (ufid, format!("{local_stem}.mkv"))
            };
            if !fid.is_empty() {
                map.entry(cur_rel.into()).or_default().push(QFile {
                    fid,
                    file_name: vname,
                    pdir_fid: cur_rel.into(),
                    file: true,
                    ..Default::default()
                });
            }
        }
    }
}
fn safe_rel(s: &str) -> String {
    s.split('/')
        .filter(|p| !p.is_empty() && *p != "..")
        .map(sanitize_segment)
        .collect::<Vec<_>>()
        .join("/")
}
fn rel_slash(p: &Path) -> String {
    p.components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn cleanup_record_files(state: &AppState, rec: &ScrapeRecord) -> usize {
    let root = state.st.strm_dir();
    let mut n = 0;
    for f in &rec.files {
        let rel = if f.starts_with('/') {
            f.clone()
        } else {
            format!("{}/{}", rec.key, f)
        };
        let Some(p) = safe_join(&root, &rel) else {
            continue;
        };
        let Ok(meta) = fs::metadata(&p) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        if p.extension().is_some_and(|x| x.eq_ignore_ascii_case("nfo")) {
            let Ok(b) = fs::read(&p) else {
                continue;
            };
            if !crate::scrape::nfo::is_own_nfo(&b) {
                continue;
            }
        }
        if fs::remove_file(&p).is_ok() {
            n += 1;
            if let Some(par) = p.parent() {
                if par
                    .file_name()
                    .is_some_and(|x| x.to_string_lossy().starts_with("Season "))
                {
                    let _ = fs::remove_dir(par);
                }
            }
        }
    }
    n
}
async fn cleanup_api(state: &Arc<AppState>, req: Request<Body>) -> Response {
    let v: Value = match body_json(req).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    if v.get("records_only")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return match state.st.clear_scrapes() {
            Ok(n) => json_response(200, &json!({"ok":true,"cleared":n})),
            Err(e) => err_json(500, e.to_string()),
        };
    }
    if v.get("all").and_then(Value::as_bool).unwrap_or(false) {
        let all = state.st.scrapes();
        let mut n = 0;
        for (_, r) in all {
            n += cleanup_record_files(state, &r);
            let _ = state.st.delete_scrape(&r.key);
        }
        return json_response(200, &json!({"ok":true,"removed":n}));
    }
    let key = v.get("key").and_then(Value::as_str).unwrap_or("").trim();
    if key.is_empty() {
        return err_json(400, "缺少目录标识");
    }
    let Some(r) = state.st.get_scrape(key) else {
        return json_response(200, &json!({"ok":true,"removed":0}));
    };
    let n = cleanup_record_files(state, &r);
    let _ = state.st.delete_scrape(key);
    json_response(200, &json!({"ok":true,"removed":n}))
}

async fn notify_jellyfin(state: &Arc<AppState>) {
    let cfg = state.st.config();
    if !cfg.jellyfin_notify || cfg.jellyfin_url.is_empty() || cfg.jellyfin_api_key.is_empty() {
        return;
    }
    let url = format!("{}/Items/Refresh", cfg.jellyfin_url.trim_end_matches('/'));
    let _ = reqwest::Client::new()
        .post(url)
        .header("X-Emby-Token", cfg.jellyfin_api_key)
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::ManifestEntry;

    fn touch(p: &Path) {
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, b"http://localhost/s/fid1/token").unwrap();
    }

    #[test]
    fn expand_container_and_season_targets() {
        let td = tempfile::tempdir().unwrap();
        let r = td.path();
        touch(&r.join("剧集库/庆余年/Season 1/01.strm"));
        touch(&r.join("剧集库/庆余年/Season 2/01.strm"));
        touch(&r.join("剧集库/庆余年/花絮/特辑01.strm"));
        touch(&r.join("剧集库/新剧/01.strm"));
        touch(&r.join("分类/剧A/第01集.strm"));
        touch(&r.join("分类/剧B/第01集.strm"));
        touch(&r.join("单剧库/Season 1/E01.strm"));

        // 选中季目录 → 上溯剧目录
        assert_eq!(
            expand_targets(r, "剧集库", "剧集库/庆余年/Season 2"),
            vec!["剧集库/庆余年"]
        );
        // 剧目录（含 Season 子目录 + 花絮目录）保持整体
        assert_eq!(
            expand_targets(r, "剧集库", "剧集库/庆余年"),
            vec!["剧集库/庆余年"]
        );
        // 媒体库根（多个剧目子文件夹）展开为各剧目录
        let lib_keys = expand_targets(r, "剧集库", "剧集库");
        assert_eq!(
            lib_keys,
            vec!["剧集库/庆余年".to_string(), "剧集库/新剧".to_string()]
        );
        // 纯分类目录（内部无直接视频、多个剧子文件夹）展开
        let cat_keys = expand_targets(r, "分类", "分类");
        assert_eq!(
            cat_keys,
            vec!["分类/剧A".to_string(), "分类/剧B".to_string()]
        );
        // 库根本身直接是 Season 1（单剧库）不展开
        assert_eq!(expand_targets(r, "单剧库", "单剧库"), vec!["单剧库"]);
    }

    #[test]
    fn local_lister_uses_disk_strm_stem_and_detect_movie() {
        let td = tempfile::tempdir().unwrap();
        let root = td.path();
        // 磁盘上实际生成的 STRM 文件名经过 sanitize_segment（冒号变成下划线）
        touch(&root.join("电影/流浪地球2 (2023)/流浪地球2 _ 加长版.strm"));
        touch(&root.join("电影/流浪地球2 (2023)/花絮/花絮片段.strm"));
        let mut manifest = HashMap::new();
        manifest.insert(
            "电影/流浪地球2 (2023)/流浪地球2 _ 加长版.strm".to_string(),
            ManifestEntry {
                fid: "cloud_fid_1".into(),
                name: "流浪地球2 : 加长版.mp4".into(),
                size: 100,
                updated_at: 0,
            },
        );
        let mut map = HashMap::new();
        fill_map(root, &root.join("电影"), "电影", &manifest, &mut map, 0);
        let l = LocalLister { map };
        let listing = &l.map["电影/流浪地球2 (2023)"];
        let vf: Vec<_> = listing.iter().filter(|f| f.file).collect();
        assert_eq!(vf.len(), 1);
        assert_eq!(vf[0].file_name, "流浪地球2 _ 加长版.mp4");
        assert_eq!(
            vf[0].file_name.rsplit_once('.').unwrap().0,
            "流浪地球2 _ 加长版"
        );
        assert!(detect_movie(&l, "电影/流浪地球2 (2023)"));

        let mut map2 = HashMap::new();
        touch(&root.join("剧集/庆余年/Season 1/01.strm"));
        fill_map(
            root,
            &root.join("剧集"),
            "剧集",
            &HashMap::new(),
            &mut map2,
            0,
        );
        let l2 = LocalLister { map: map2 };
        assert!(!detect_movie(&l2, "剧集/庆余年"));

        let mut map3 = HashMap::new();
        touch(&root.join("剧集/某剧/01.strm"));
        touch(&root.join("剧集/某剧/02.strm"));
        touch(&root.join("剧集/某剧/03.strm"));
        fill_map(
            root,
            &root.join("剧集/某剧"),
            "剧集/某剧",
            &HashMap::new(),
            &mut map3,
            0,
        );
        let l3 = LocalLister { map: map3 };
        assert!(!detect_movie(&l3, "剧集/某剧"));
    }
}
