use super::nfo;
use super::tmdb::{Tmdb, arr, i, parse_translations, s, tr_plot, tr_title};
use crate::quark::QFile;
use crate::rename;
use crate::strm::Lister;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Candidate {
    pub fid: String,
    pub name: String,
    pub kind: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchQuery {
    #[serde(default)]
    pub fid: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub query: String,
    #[serde(default)]
    pub year: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResult {
    pub id: i64,
    pub title: String,
    pub original_title: String,
    pub year: String,
    pub overview: String,
    pub poster_path: String,
    pub kind: String,
}
#[derive(Debug, Clone, Default)]
pub struct Opts {
    pub lang: String,
    pub force_overwrite: bool,
    pub pick_images: bool,
    pub series: String,
    pub custom_series_fid: String,
    pub output_dir: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ItemOutcome {
    pub key: String,
    pub kind: String,
    pub status: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub year: String,
    #[serde(default)]
    pub matched_id: i64,
    pub message: String,
    #[serde(default)]
    pub files: Vec<String>,
    pub query: String,
    pub manual_id: i64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BatchResult {
    pub status: String,
    pub total: usize,
    pub ok: usize,
    pub skip: usize,
    pub fail: usize,
    pub message: String,
    pub duration_ms: i64,
    pub items: Vec<ItemOutcome>,
}

pub struct Engine {
    pub tmdb: Arc<Tmdb>,
    pub out_root: std::path::PathBuf,
}
impl Engine {
    pub fn new(tmdb: Arc<Tmdb>, out_root: std::path::PathBuf) -> Self {
        Self { tmdb, out_root }
    }

    pub async fn candidates<L: Lister + ?Sized>(
        &self,
        l: &L,
        top_fids: &[String],
        depth: i32,
    ) -> Result<Vec<Candidate>, String> {
        let depth = if depth > 0 { depth } else { 3 };
        let mut out = Vec::new();
        let mut visited = std::collections::HashSet::new();
        for fid in top_fids {
            if fid.trim().is_empty() || !visited.insert(fid.clone()) {
                continue;
            }
            let entries = l.list(fid).await.map_err(|e| e.to_string())?;
            let mut has_sub = false;
            let mut has_video = false;
            for f in &entries {
                if !f.file && !f.fid.is_empty() {
                    has_sub = true;
                }
                if f.file && rename::is_video(&f.file_name) {
                    has_video = true;
                }
            }
            if has_video && depth <= 1 {
                for f in &entries {
                    if f.file && rename::is_video(&f.file_name) {
                        out.push(Candidate {
                            fid: f.fid.clone(),
                            name: f.file_name.clone(),
                            kind: "movie".into(),
                        });
                    }
                }
                continue;
            }
            if depth <= 1 {
                continue;
            }
            let mut items: Vec<&QFile> = entries
                .iter()
                .filter(|f| !f.file && !f.fid.is_empty())
                .collect();
            items.sort_by_key(|f| if sxx(&f.file_name) { 0 } else { 1 });
            for dir in items {
                let has_nfo = has_own_nfo(l, &dir.fid).await;
                if has_nfo {
                    out.push(Candidate {
                        fid: dir.fid.clone(),
                        name: clean_name(&dir.file_name),
                        kind: "tv".into(),
                    });
                }
            }
            for f in &entries {
                if f.file && rename::is_video(&f.file_name) {
                    has_video = true;
                }
            }
            if has_sub || has_video {
                out.push(Candidate {
                    fid: fid.clone(),
                    name: fid.clone(),
                    kind: "collection".into(),
                });
            }
        }
        if out.is_empty() {
            // 与原引擎一致：从首层展开电视剧/季目录候选；顶层名称由调用方补充
            for fid in top_fids {
                if let Ok(entries) = l.list(fid).await {
                    for dir in entries.iter().filter(|f| !f.file) {
                        if !sxx(&dir.file_name) {
                            out.push(Candidate {
                                fid: dir.fid.clone(),
                                name: clean_name(&dir.file_name),
                                kind: "tv".into(),
                            });
                        }
                    }
                    for f in entries
                        .iter()
                        .filter(|f| f.file && rename::is_video(&f.file_name))
                    {
                        out.push(Candidate {
                            fid: f.fid.clone(),
                            name: f.file_name.clone(),
                            kind: "movie".into(),
                        });
                    }
                }
            }
        }
        let mut uniq = std::collections::HashSet::new();
        out.retain(|c| uniq.insert((c.fid.clone(), c.kind.clone())));
        Ok(out)
    }

    pub async fn search(&self, q: &SearchQuery) -> Result<Vec<SearchResult>, String> {
        let kind = if q.kind.is_empty() {
            "tv"
        } else {
            q.kind.as_str()
        };
        let raw_query = if q.query.trim().is_empty() {
            &q.name
        } else {
            &q.query
        };
        let (clean, y) = clean_and_year(raw_query);
        let year = if q.year.is_empty() { y } else { q.year.clone() };
        let queries = [q.query.trim().to_string(), clean, base_clean(raw_query)]
            .into_iter()
            .filter(|x| !x.trim().is_empty())
            .collect::<Vec<_>>();
        for query in queries.iter() {
            let res = if kind == "movie" {
                self.tmdb.search_movie(query, &year).await
            } else {
                self.tmdb.search_tv(query, &year).await
            };
            if let Ok(list) = res {
                if !list.is_empty() {
                    return Ok(list
                        .into_iter()
                        .map(|v| {
                            let title = if kind == "movie" {
                                s(&v, "title")
                            } else {
                                s(&v, "name")
                            }
                            .to_string();
                            let orig = if kind == "movie" {
                                s(&v, "original_title")
                            } else {
                                s(&v, "original_name")
                            }
                            .to_string();
                            let d = if kind == "movie" {
                                s(&v, "release_date")
                            } else {
                                s(&v, "first_air_date")
                            };
                            SearchResult {
                                id: i(&v, "id"),
                                title,
                                original_title: orig,
                                year: year_of(d),
                                overview: s(&v, "overview").into(),
                                poster_path: s(&v, "poster_path").into(),
                                kind: kind.into(),
                            }
                        })
                        .collect());
                }
            }
        }
        Ok(Vec::new())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn scrape_one<L: Lister + ?Sized>(
        &self,
        l: &L,
        top: &str,
        fid: &str,
        name: &str,
        kind: &str,
        manual_id: i64,
        qtext: &str,
        opt: &Opts,
    ) -> ItemOutcome {
        if kind == "movie" {
            self.scrape_movie(l, top, fid, name, manual_id, qtext, opt)
                .await
        } else {
            self.scrape_tv(l, top, fid, name, manual_id, qtext, opt)
                .await
        }
    }

    async fn resolve_tv(
        &self,
        _fid: &str,
        name: &str,
        manual_id: i64,
        qtext: &str,
    ) -> Result<(i64, String, String, String), String> {
        if manual_id > 0 {
            let d = self
                .tmdb
                .tv_details(manual_id)
                .await
                .map_err(|e| format!("按指定 TMDB ID 获取详情失败: {e}"))?;
            return Ok((
                manual_id,
                s(&d, "name").into(),
                year_of(s(&d, "first_air_date")),
                String::new(),
            ));
        }
        let base_q = if qtext.trim().is_empty() {
            clean_name(name)
        } else {
            qtext.trim().to_string()
        };
        let cands = [base_q.clone(), base_clean(name)]
            .into_iter()
            .filter(|q| !q.trim().is_empty())
            .collect::<Vec<_>>();
        let mut pool: Vec<Value> = Vec::new();
        for q in &cands {
            if let Ok(r) = self.tmdb.search_tv(q, "").await {
                pool.extend(r);
            }
        }
        let (_, y) = clean_and_year(name);
        if pool.is_empty() {
            return Err(if base_q != clean_name(name) {
                format!("TMDB 未匹配到该剧（已尝试：{base_q}）")
            } else {
                format!(
                    "TMDB 未匹配到「{}」，可手动填写 TMDB ID 指定",
                    clean_name(name)
                )
            });
        }
        let best = pool
            .into_iter()
            .max_by(|a, b| {
                score_tv(a, &base_q, &y)
                    .partial_cmp(&score_tv(b, &base_q, &y))
                    .unwrap()
            })
            .unwrap();
        let id = i(&best, "id");
        let d = self
            .tmdb
            .tv_details(id)
            .await
            .map_err(|e| format!("获取剧集详情失败: {e}"))?;
        Ok((
            id,
            s(&d, "name").into(),
            year_of(s(&d, "first_air_date")),
            "".into(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn scrape_tv<L: Lister + ?Sized>(
        &self,
        l: &L,
        top: &str,
        fid: &str,
        name: &str,
        manual_id: i64,
        qtext: &str,
        opt: &Opts,
    ) -> ItemOutcome {
        let mut out = ItemOutcome {
            key: fid.into(),
            kind: "tv".into(),
            status: "fail".into(),
            query: qtext.into(),
            manual_id,
            ..Default::default()
        };
        let (id, title, year, _) = match self.resolve_tv(fid, name, manual_id, qtext).await {
            Ok(x) => x,
            Err(e) => {
                out.message = e;
                return out;
            }
        };
        out.matched_id = id;
        out.title = title.clone();
        out.year = year.clone();
        let mut d = match self.tmdb.tv_details_in(id, &lang(opt)).await {
            Ok(d) => d,
            Err(e) => {
                out.message = format!("获取详情失败: {e}");
                return out;
            }
        };
        if let Ok(en) = self.tmdb.tv_details_in(id, "en-US").await {
            fill_tv_from_en(&mut d, &en);
        }
        let dir_name = clean_name(name);
        let series_dir = if opt.output_dir.is_empty() {
            format!("{}/{}", root_rel(top), safe_seg(&dir_name))
        } else {
            opt.output_dir.clone()
        };
        let mut files = Vec::new();
        let mut ok_count = 0usize;
        let mut skip_count = 0usize;
        let tv_path = format!("{series_dir}/tvshow.nfo");
        match write_nfo(
            &self.out_root,
            &tv_path,
            nfo::build_tvshow_nfo(&d, &now()),
            opt.force_overwrite,
            true,
        )
        .await
        {
            Ok(true) => {
                ok_count += 1;
                files.push("tvshow.nfo".into());
            }
            Ok(false) => skip_count += 1,
            Err(e) => {
                out.message = format!("写入 tvshow.nfo 失败: {e}");
                return out;
            }
        }
        if opt.pick_images {
            if let Ok(p) = save_image(
                &self.tmdb,
                &self.out_root,
                &series_dir,
                "poster.jpg",
                s(&d, "poster_path"),
            )
            .await
            {
                files.push(p);
                ok_count += 1;
            }
            if let Ok(p) = save_image(
                &self.tmdb,
                &self.out_root,
                &series_dir,
                "fanart.jpg",
                s(&d, "backdrop_path"),
            )
            .await
            {
                files.push(p);
                ok_count += 1;
            }
        }
        let max_season = arr(&d, "seasons")
            .iter()
            .map(|s| i(s, "season_number"))
            .max()
            .unwrap_or(0) as i32;
        let max_season = max_season.max(1);
        let eps = match self.collect_episodes(l, fid).await {
            Ok(e) => e,
            Err(e) => {
                out.message = format!("读取剧集文件失败: {e}");
                return out;
            }
        };
        let mut first_runtime = 0i64;
        for season in 1..=max_season {
            let sd = match self.tmdb.season_details_in(id, season, &lang(opt)).await {
                Ok(sd) => sd,
                Err(_) => continue,
            };
            let sd_en = self.tmdb.season_details_in(id, season, "en-US").await.ok();
            let en_eps: std::collections::HashMap<i64, &Value> = sd_en
                .as_ref()
                .map(|x| {
                    arr(x, "episodes")
                        .iter()
                        .map(|e| (i(e, "episode_number"), e))
                        .collect()
                })
                .unwrap_or_default();
            for item in arr(&sd, "episodes") {
                let ep_num = i(item, "episode_number") as i32;
                let keys = matching_files(&eps, season, ep_num, &dir_name);
                if keys.is_empty() {
                    skip_count += 1;
                    continue;
                }
                let mut ep = item.clone();
                if s(&ep, "still_path").is_empty() {
                    if let Some(still) = fallback_still(&self.tmdb, id, season, ep_num).await {
                        ep["still_path"] = Value::String(still);
                    }
                }
                if nfo::is_placeholder_ep_title(s(&ep, "name")) {
                    if let Ok(ex) = self.tmdb.episode_extra(id, season, ep_num).await {
                        apply_ep_translations(&mut ep, &ex);
                    }
                }
                if let Some(en_ep) = en_eps.get(&i(&ep, "episode_number")) {
                    let en_name = s(en_ep, "name");
                    if s(&ep, "name").is_empty() && !en_name.is_empty() {
                        ep["name"] = Value::String(en_name.into());
                    }
                    if s(&ep, "overview").is_empty() {
                        let ov = s(en_ep, "overview");
                        if !ov.is_empty() {
                            ep["overview"] = Value::String(ov.into());
                        }
                    }
                    if !en_name.is_empty() && en_name != s(&ep, "name") {
                        ep["english_title"] = Value::String(en_name.into());
                    }
                }
                let rt = i(&ep, "runtime");
                if first_runtime == 0 && rt > 0 {
                    first_runtime = rt;
                }
                for file_rel in keys {
                    let nfo_in_key = match file_rel.rsplit_once('/') {
                        Some((dir, _)) => format!("{dir}/{}.nfo", stem_of(&file_rel)),
                        None => format!("{}.nfo", stem_of(&file_rel)),
                    };
                    let nfo_rel = format!("{series_dir}/{nfo_in_key}");
                    let content = nfo::build_episode_nfo(&d, season, &ep, &now());
                    match write_nfo(&self.out_root, &nfo_rel, content, opt.force_overwrite, true)
                        .await
                    {
                        Ok(true) => {
                            ok_count += 1;
                            files.push(nfo_in_key.clone());
                        }
                        Ok(false) => skip_count += 1,
                        Err(_) => {
                            skip_count += 1;
                        }
                    }
                    if opt.pick_images && !s(&ep, "still_path").is_empty() {
                        let img_name = nfo_in_key.trim_end_matches(".nfo").to_string() + ".jpg";
                        if let Ok(p) = save_image(
                            &self.tmdb,
                            &self.out_root,
                            &series_dir,
                            &img_name,
                            s(&ep, "still_path"),
                        )
                        .await
                        {
                            let dir_prefix = nfo_in_key
                                .rsplit_once('/')
                                .map(|x| format!("{}/", x.0))
                                .unwrap_or_default();
                            files.push(format!("{dir_prefix}{p}"));
                            ok_count += 1;
                        }
                    }
                }
            }
        }
        if arr(&d, "episode_run_time").is_empty() && first_runtime > 0 {
            d["episode_run_time"] = json!([first_runtime]);
        }
        out.status = "ok".into();
        out.files = files;
        out.message = format!("成功 {} 项，跳过 {} 项", ok_count, skip_count);
        out
    }

    #[allow(clippy::too_many_arguments)]
    async fn scrape_movie<L: Lister + ?Sized>(
        &self,
        l: &L,
        top: &str,
        fid: &str,
        name: &str,
        manual_id: i64,
        qtext: &str,
        opt: &Opts,
    ) -> ItemOutcome {
        let mut out = ItemOutcome {
            key: fid.into(),
            kind: "movie".into(),
            status: "fail".into(),
            query: qtext.into(),
            manual_id,
            ..Default::default()
        };
        let mut pool = Vec::new();
        let query = if qtext.trim().is_empty() {
            clean_name(name)
        } else {
            qtext.trim().into()
        };
        let (_, y) = clean_and_year(name);
        if manual_id <= 0 {
            for q in [query.clone(), base_clean(name)] {
                if let Ok(r) = self.tmdb.search_movie(&q, &y).await {
                    pool.extend(r);
                }
                if !pool.is_empty() {
                    break;
                }
            }
        }
        let id = if manual_id > 0 {
            manual_id
        } else if let Some(b) = pool.into_iter().max_by(|a, b| {
            score_movie(a, &query, &y)
                .partial_cmp(&score_movie(b, &query, &y))
                .unwrap()
        }) {
            i(&b, "id")
        } else {
            out.message = format!("TMDB 未匹配到电影「{query}」");
            return out;
        };
        let d = match self.tmdb.movie_details_in(id, &lang(opt)).await {
            Ok(d) => d,
            Err(e) => {
                out.message = format!("获取电影详情失败: {e}");
                return out;
            }
        };
        out.matched_id = id;
        out.title = s(&d, "title").into();
        out.year = year_of(s(&d, "release_date"));
        let folder = if name.is_empty() {
            format!("{} ({})", out.title, out.year)
        } else {
            safe_seg(&clean_name(name))
        };
        let dir = if opt.output_dir.is_empty() {
            format!("{}/{}", root_rel(top), folder)
        } else {
            opt.output_dir.clone()
        };
        let Some(file_name) = find_movie_file(l, fid).await else {
            out.message = "目录内未找到视频文件".into();
            return out;
        };
        let nfo_rel = format!("{}/{}.nfo", dir, stem_of(&file_name));
        match write_nfo(
            &self.out_root,
            &nfo_rel,
            nfo::build_movie_nfo(&d, &now()),
            opt.force_overwrite,
            true,
        )
        .await
        {
            Ok(true) => {
                out.status = "ok".into();
                out.files.push(format!("{}.nfo", stem_of(&file_name)));
                out.message = "刮削成功".into();
            }
            Ok(false) => {
                out.status = "skip".into();
                out.message = "NFO 已是最新或非本工具生成，已保留".into();
            }
            Err(e) => out.message = e,
        }
        if opt.pick_images {
            if save_image(
                &self.tmdb,
                &self.out_root,
                &dir,
                &format!("{}-poster.jpg", stem_of(&file_name)),
                s(&d, "poster_path"),
            )
            .await
            .is_ok()
            {
                out.files
                    .push(format!("{}-poster.jpg", stem_of(&file_name)));
            }
            if save_image(
                &self.tmdb,
                &self.out_root,
                &dir,
                &format!("{}-fanart.jpg", stem_of(&file_name)),
                s(&d, "backdrop_path"),
            )
            .await
            .is_ok()
            {
                out.files
                    .push(format!("{}-fanart.jpg", stem_of(&file_name)));
            }
        }
        out
    }

    async fn collect_episodes<L: Lister + ?Sized>(
        &self,
        l: &L,
        fid: &str,
    ) -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        let entries = l.list(fid).await.map_err(|e| e.to_string())?;
        for f in entries {
            if f.file && rename::is_video(&f.file_name) {
                out.push(f.file_name.clone());
            } else if !f.file
                && (sxx(&f.file_name)
                    || f.file_name.contains('季')
                    || f.file_name.to_lowercase().contains("season"))
            {
                if let Ok(sub) = l.list(&f.fid).await {
                    for x in sub {
                        if x.file && rename::is_video(&x.file_name) {
                            out.push(format!("{}/{}", f.file_name, x.file_name));
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

fn sxx(name: &str) -> bool {
    regex_once(r"(?i)^s[0-9]{1,2}$").is_match(name)
        || regex_once(r"^第[0-9一二三四五六七八九十]+季$").is_match(name)
        || name.eq_ignore_ascii_case("specials")
}
fn regex_once(p: &str) -> std::sync::Arc<regex::Regex> {
    std::sync::Arc::new(regex::Regex::new(p).unwrap())
}
fn clean_name(name: &str) -> String {
    let mut s = regex_once(r"[\[【（(][^\]】）)]*[\]】）)]")
        .replace_all(name, " ")
        .into_owned();
    s = regex_once(r"(?i)\b(s[0-9]{1,2}|season[ ._-]*[0-9]{1,2}|4k|8k|2160p|1080p|720p|web-dl|webrip|bluray|remux|x264|x265|hevc|aac)\b.*").replace(&s, "").into_owned();
    s = regex_once(r"第[0-9一二三四五六七八九十]+季")
        .replace_all(&s, " ")
        .into_owned();
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_matches(|c: char| " .-_".contains(c))
        .to_string()
}
fn base_clean(name: &str) -> String {
    clean_name(name).chars().take(40).collect()
}
fn clean_and_year(s: &str) -> (String, String) {
    let y = regex_once(r"(19[0-9]{2}|20[0-9]{2})")
        .captures(s)
        .map(|c| c[1].to_string())
        .unwrap_or_default();
    (clean_name(&s.replace(&y, " ")), y)
}
fn year_of(d: &str) -> String {
    if d.chars().count() >= 4 {
        d.chars().take(4).collect()
    } else {
        String::new()
    }
}
fn root_rel(top: &str) -> String {
    safe_seg(if top.is_empty() { "media" } else { top })
}
fn safe_seg(s: &str) -> String {
    crate::strm::sanitize_segment(s)
}
fn stem_of(rel: &str) -> String {
    let b = rel.rsplit('/').next().unwrap_or(rel);
    match b.rfind('.') {
        Some(i) => b[..i].into(),
        None => b.into(),
    }
}
fn lang(opt: &Opts) -> String {
    if opt.lang.is_empty() {
        "zh-CN".into()
    } else {
        opt.lang.clone()
    }
}
fn now() -> String {
    chrono::Local::now().format("%Y-%m-%dT%H:%M:%S").to_string()
}
fn score_tv(v: &Value, query: &str, year: &str) -> f64 {
    let mut sc = 0.0;
    let q = query.trim().to_ascii_lowercase();
    let name = s(v, "name").to_ascii_lowercase();
    let orig = s(v, "original_name").to_ascii_lowercase();
    if !q.is_empty() && (name == q || orig == q) {
        sc += 40.0;
    } else if !q.is_empty() && (name.contains(&q) || orig.contains(&q)) {
        sc += 20.0;
    }
    if !year.is_empty() && year_of(s(v, "first_air_date")) == year {
        sc += 30.0;
    }
    sc + v.get("popularity").and_then(Value::as_f64).unwrap_or(0.0) / 100.0
}
fn score_movie(v: &Value, query: &str, year: &str) -> f64 {
    score_tv(
        &json!({"name":v["title"],"original_name":v["original_title"],"first_air_date":v["release_date"],"popularity":v["popularity"]}),
        query,
        year,
    )
}

fn matching_files(eps: &[String], season: i32, ep_num: i32, dir_name: &str) -> Vec<String> {
    let mut out = Vec::new();
    for rel in eps {
        let b = rel.rsplit('/').next().unwrap_or(rel);
        let (snum, en, ok) = rename::parse_episode_pub(b);
        if ok && en == ep_num && (snum == 0 || snum == season) {
            out.push(rel.clone());
            continue;
        }
        if let Some(dir_season) = rel_season(rel, dir_name) {
            if dir_season == season {
                if let Some(n) = bare_ep(b) {
                    if n == ep_num {
                        out.push(rel.clone());
                    }
                }
            }
        }
    }
    out
}
fn rel_season(rel: &str, _dir_name: &str) -> Option<i32> {
    if rel.contains('/') {
        let parent = rel.split('/').next().unwrap_or("");
        if let Some(c) = regex_once(r"(?i)^s([0-9]{1,2})$").captures(parent) {
            return c[1].parse().ok();
        }
        if let Some(c) = regex_once(r"第([0-9]+)季").captures(parent) {
            return c[1].parse().ok();
        }
    }
    None
}
fn bare_ep(name: &str) -> Option<i32> {
    let stem = name.rfind('.').map(|i| &name[..i]).unwrap_or(name);
    if stem.chars().all(|c| c.is_ascii_digit()) {
        return stem.parse().ok();
    }
    regex_once(r"[\[【]([0-9]{1,3})[\]】]")
        .captures(stem)
        .and_then(|c| c[1].parse().ok())
}

async fn has_own_nfo<L: Lister + ?Sized>(l: &L, fid: &str) -> bool {
    if let Ok(entries) = l.list(fid).await {
        entries
            .iter()
            .any(|f| f.file && f.file_name.to_lowercase() == "tvshow.nfo")
    } else {
        false
    }
}
async fn find_movie_file<L: Lister + ?Sized>(l: &L, fid: &str) -> Option<String> {
    l.list(fid)
        .await
        .ok()?
        .into_iter()
        .find(|f| f.file && rename::is_video(&f.file_name))
        .map(|f| f.file_name)
}
fn _unused_fut() -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async {})
}

// 本地输出目录按 STRM 目录映射：top 为库本地子目录名（由调用方传入 lib.local_subdir）
async fn write_nfo(
    out_root: &std::path::Path,
    rel: &str,
    content: Vec<u8>,
    force: bool,
    merge: bool,
) -> Result<bool, String> {
    let path = crate::strm::safe_join(out_root, rel).ok_or_else(|| "非法输出路径".to_string())?;
    if let Ok(old) = std::fs::read(&path) {
        if merge && nfo::is_own_nfo(&old) {
            if let Some((merged, changed)) = nfo::merge_own_nfo(&old, &content) {
                if !changed {
                    return Ok(false);
                }
                atomic_write(&path, &merged)?;
                return Ok(true);
            }
        }
        if !force {
            return Ok(false);
        }
    }
    atomic_write(&path, &content)?;
    Ok(true)
}

fn atomic_write(path: &std::path::Path, data: &[u8]) -> Result<(), String> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let tmp = format!("{}.qstrm-tmp", path.display());
    std::fs::write(&tmp, data).map_err(|e| e.to_string())?;
    if std::fs::rename(&tmp, path).is_err() {
        let _ = std::fs::remove_file(path);
        if let Err(e) = std::fs::rename(&tmp, path) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
    }
    Ok(())
}

async fn save_image(
    tmdb: &Arc<Tmdb>,
    out_root: &std::path::Path,
    rel_dir: &str,
    filename: &str,
    remote: &str,
) -> Result<String, String> {
    if remote.is_empty() {
        return Err("无图片".into());
    }
    let p = crate::strm::safe_join(out_root, &format!("{rel_dir}/{filename}"))
        .ok_or_else(|| "非法路径".to_string())?;
    if p.exists() {
        return Err("图片已存在".into());
    }
    let bytes = tmdb
        .download(remote, 15 * 1024 * 1024)
        .await
        .map_err(|e| e.to_string())?;
    atomic_write(&p, &bytes)?;
    Ok(filename.into())
}

async fn fallback_still(tmdb: &Arc<Tmdb>, tv_id: i64, season: i32, ep: i32) -> Option<String> {
    let v = tmdb.episode_images(tv_id, season, ep).await.ok()?;
    let list = v.get("stills").and_then(Value::as_array)?;
    list.iter()
        .find(|x| s(x, "iso_639_1").is_empty() && !s(x, "file_path").is_empty())
        .or_else(|| list.iter().find(|x| !s(x, "file_path").is_empty()))
        .map(|x| s(x, "file_path").to_string())
}

fn fill_tv_from_en(d: &mut Value, en: &Value) {
    for k in ["overview", "tagline"] {
        if s(d, k).is_empty() && !s(en, k).is_empty() {
            d[k] = Value::String(s(en, k).into());
        }
    }
    let no_videos = d
        .get("videos")
        .and_then(|v| v.get("results"))
        .and_then(Value::as_array)
        .map(|a| a.is_empty())
        .unwrap_or(true);
    if no_videos {
        if let Some(v) = en.get("videos") {
            d["videos"] = v.clone();
        }
    }
    let en_name = s(en, "name");
    if !en_name.is_empty() && en_name != s(d, "name") {
        d["english_title"] = Value::String(en_name.into());
    }
    let en_seasons: std::collections::HashMap<i64, &Value> = arr(en, "seasons")
        .iter()
        .map(|x| (i(x, "season_number"), x))
        .collect();
    if let Some(list) = d.get_mut("seasons").and_then(Value::as_array_mut) {
        for sn in list.iter_mut() {
            if s(sn, "overview").is_empty() {
                if let Some(en_sn) = en_seasons.get(&i(sn, "season_number")) {
                    if !s(en_sn, "overview").is_empty() {
                        sn["overview"] = Value::String(s(en_sn, "overview").into());
                    }
                }
            }
        }
    }
}

fn apply_ep_translations(ep: &mut Value, ex: &Value) {
    let rank = |code: &str| match code.to_uppercase().as_str() {
        "CN" => 0,
        "SG" => 1,
        "" => 2,
        _ => 3,
    };
    let mut best: Option<(i32, String)> = None;
    let mut zh_plot = String::new();
    for t in parse_translations(ex) {
        if !s(&t, "iso_639_1").eq_ignore_ascii_case("zh") {
            continue;
        }
        if zh_plot.is_empty() {
            let p = tr_plot(&t);
            if !p.trim().is_empty() {
                zh_plot = p;
            }
        }
        let title = tr_title(&t).trim().to_string();
        if title.is_empty() || nfo::is_placeholder_ep_title(&title) {
            continue;
        }
        let r = rank(s(&t, "iso_3166_1"));
        if best.as_ref().map(|b| r < b.0).unwrap_or(true) {
            best = Some((r, title));
        }
    }
    if nfo::is_placeholder_ep_title(s(ep, "name")) {
        let dn = s(ex, "name").trim();
        if !dn.is_empty() && !nfo::is_placeholder_ep_title(dn) {
            ep["name"] = Value::String(dn.into());
        } else if let Some((_, title)) = best {
            ep["name"] = Value::String(title);
        }
    }
    if s(ep, "overview").is_empty() && !zh_plot.is_empty() {
        ep["overview"] = Value::String(zh_plot);
    }
    if s(ep, "still_path").is_empty() && !s(ex, "still_path").is_empty() {
        ep["still_path"] = Value::String(s(ex, "still_path").into());
    }
}

#[cfg(test)]
mod fallback_tests {
    use super::*;
    #[test]
    fn translations_and_en_fill() {
        let mut d =
            json!({"name":"剧","overview":"","seasons":[{"season_number":1,"overview":""}]});
        let en = json!({"name":"Show","overview":"En plot","videos":{"results":[{"key":"abc"}]},"seasons":[{"season_number":1,"overview":"S1 en"}]});
        fill_tv_from_en(&mut d, &en);
        assert_eq!(s(&d, "overview"), "En plot");
        assert_eq!(s(&d["seasons"][0], "overview"), "S1 en");
        let mut ep = json!({"name":"第1集","overview":"","still_path":""});
        let ex = json!({"name":"第1集","still_path":"/st.jpg","translations":{"results":[{"iso_639_1":"zh","iso_3166_1":"CN","data":{"name":"正式第一集","overview":"中文剧情"}}]}});
        apply_ep_translations(&mut ep, &ex);
        assert_eq!(s(&ep, "name"), "正式第一集");
        assert_eq!(s(&ep, "overview"), "中文剧情");
        assert_eq!(s(&ep, "still_path"), "/st.jpg");
    }
}
