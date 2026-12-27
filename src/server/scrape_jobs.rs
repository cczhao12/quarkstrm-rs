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
            force: false,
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
    match start_jobs(
        state.clone(),
        vec![Job {
            libs: vec![lib],
            only_key: key,
            force: true,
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
    match start_jobs(
        state.clone(),
        vec![Job {
            libs: vec![lib],
            only_key: key.clone(),
            force: false,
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
    let specs = target_keys(state, job);
    let eng = Engine::new(tmdb, state.st.strm_dir());
    for key in specs {
        let lib = job
            .libs
            .iter()
            .find(|l| {
                let sub = sanitize_segment(&l.local_subdir);
                key == sub || key.starts_with(&format!("{sub}/"))
            })
            .or_else(|| job.libs.first());
        let Some(lib) = lib else {
            continue;
        };
        let prev = state.st.get_scrape(&key);
        if job.force {
            if let Some(r) = &prev {
                cleanup_record_files(state, r);
            }
        }
        let Some(local_lister) = build_local_lister(state, &key, lib) else {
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
            force_overwrite: false,
            pick_images: true,
            series: String::new(),
            custom_series_fid: String::new(),
            output_dir: key.clone(),
        };
        let manual_id = prev.as_ref().map(|p| p.manual_id).unwrap_or(0);
        let qtext = prev.as_ref().map(|p| p.query.clone()).unwrap_or_default();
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
    let root = state.st.strm_dir();
    if !job.only_key.is_empty() {
        return vec![job.only_key.clone()];
    }
    let mut keys = Vec::new();
    for lib in &job.libs {
        let sub = sanitize_segment(&lib.local_subdir);
        let base = root.join(&sub);
        if let Ok(rd) = fs::read_dir(&base) {
            for e in rd.flatten().filter(|e| e.path().is_dir()) {
                if dir_has_strm(&e.path(), 3) {
                    let name = e.file_name().to_string_lossy().into_owned();
                    keys.push(format!("{sub}/{name}"));
                }
            }
        }
    }
    keys.sort();
    keys
}

fn detect_movie(l: &LocalLister, root: &str) -> bool {
    let files: Vec<&QFile> = l
        .map
        .get(root)
        .into_iter()
        .flatten()
        .filter(|f| f.file)
        .collect();
    !files.is_empty()
        && !files
            .iter()
            .any(|f| crate::rename::has_episode_marker(&f.file_name))
        && !l.map.keys().any(|k| k.starts_with(&format!("{root}/")))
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
            let (fid, vname) = if let Some(m) = manifest.get(&rel) {
                (m.fid.clone(), m.name.clone())
            } else {
                let txt = fs::read_to_string(&p).unwrap_or_default();
                let ufid = txt
                    .split("/s/")
                    .nth(1)
                    .and_then(|s| s.split('/').next())
                    .unwrap_or("")
                    .to_string();
                let stem = fname.strip_suffix(".strm").unwrap_or(&fname);
                (ufid, format!("{stem}.mkv"))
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
