use super::nfo;
use super::tmdb::{PUBLIC_IMAGE_BASE, Tmdb, arr, i, parse_translations, s, tr_plot, tr_title};
use crate::quark::QFile;
use crate::rename;
use crate::strm::Lister;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap, HashSet};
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
        let eps = match self.collect_ep_files(l, fid).await {
            Ok(e) => e,
            Err(e) => {
                out.message = format!("读取剧集文件失败: {e}");
                return out;
            }
        };

        let tmdb_seasons: BTreeSet<i32> = arr(&d, "seasons")
            .iter()
            .map(|s| i(s, "season_number") as i32)
            .collect();
        let mut local_seasons: BTreeSet<i32> = BTreeSet::new();
        for f in &eps {
            if let Some(ls) = ep_season_hint(f) {
                local_seasons.insert(ls);
            }
        }
        let fallback_season = if tmdb_seasons.contains(&1) || local_seasons.contains(&1) {
            1
        } else {
            tmdb_seasons
                .iter()
                .chain(local_seasons.iter())
                .copied()
                .find(|s| *s > 0)
                .unwrap_or(1)
        };

        // 只抓取本地有候选文件的季；S00 仅当本地存在特别篇目录/S00 文件时才抓
        let mut target_seasons: Vec<i32> = tmdb_seasons
            .iter()
            .chain(local_seasons.iter())
            .copied()
            .filter(|s| *s > 0)
            .collect();
        target_seasons.sort();
        target_seasons.dedup();
        if target_seasons.is_empty() {
            target_seasons.push(1);
        }
        target_seasons.retain(|s| eps.iter().any(|f| ep_eff_season(f, fallback_season) == *s));
        if local_seasons.contains(&0) && eps.iter().any(|f| ep_eff_season(f, fallback_season) == 0)
        {
            target_seasons.push(0);
        }

        let tmdb_season_entry = |num: i32| -> Option<Value> {
            arr(&d, "seasons")
                .iter()
                .find(|x| i(x, "season_number") as i32 == num)
                .cloned()
        };

        let mut files: Vec<String> = Vec::new();
        let mut ok_count = 0usize;
        let mut skip_count = 0usize;
        let mut runtimes: Vec<i64> = Vec::new();
        let mut matched_rels: HashSet<String> = HashSet::new();
        let mut failed_seasons: Vec<i32> = Vec::new();

        for season in target_seasons {
            let mut sd = match self.tmdb.season_details_in(id, season, &lang(opt)).await {
                Ok(sd) => sd,
                Err(_) => {
                    failed_seasons.push(season);
                    continue;
                }
            };
            let sd_en = self.tmdb.season_details_in(id, season, "en-US").await.ok();
            let en_eps: HashMap<i64, &Value> = sd_en
                .as_ref()
                .map(|x| {
                    arr(x, "episodes")
                        .iter()
                        .map(|e| (i(e, "episode_number"), e))
                        .collect()
                })
                .unwrap_or_default();

            // 季信息兜底：zh-CN 缺失简介/海报/日期时补英文或剧集 seasons 列表里的数据
            if let Some(se) = tmdb_season_entry(season) {
                for k in ["overview", "poster_path", "air_date"] {
                    if s(&sd, k).is_empty() && !s(&se, k).is_empty() {
                        sd[k] = Value::String(s(&se, k).into());
                    }
                }
            }
            if let Some(en_sd) = &sd_en {
                if s(&sd, "overview").is_empty() && !s(en_sd, "overview").is_empty() {
                    sd["overview"] = Value::String(s(en_sd, "overview").into());
                }
                if s(&sd, "poster_path").is_empty() && !s(en_sd, "poster_path").is_empty() {
                    sd["poster_path"] = Value::String(s(en_sd, "poster_path").into());
                }
            }

            let mut season_dirs: BTreeSet<String> = BTreeSet::new();
            for item in arr(&sd, "episodes") {
                let ep_num = i(item, "episode_number") as i32;
                let matched = matching_files(&eps, season, ep_num, fallback_season);
                if matched.is_empty() {
                    continue;
                }
                let mut ep = item.clone();
                if s(&ep, "still_path").is_empty() {
                    if let Some(still) = fallback_still(&self.tmdb, id, season, ep_num).await {
                        ep["still_path"] = Value::String(still);
                    }
                }
                if nfo::is_placeholder_ep_title(s(&ep, "name")) || s(&ep, "overview").is_empty() {
                    if let Ok(ex) = self.tmdb.episode_extra(id, season, ep_num).await {
                        apply_ep_translations(&mut ep, &ex);
                    }
                }
                let mut final_en_name = String::new();
                if let Some(en_ep) = en_eps.get(&i(&ep, "episode_number")) {
                    let en_name = s(en_ep, "name");
                    if (s(&ep, "name").is_empty() || nfo::is_placeholder_ep_title(s(&ep, "name")))
                        && !en_name.is_empty()
                    {
                        ep["name"] = Value::String(en_name.into());
                    }
                    if s(&ep, "overview").is_empty() {
                        let ov = s(en_ep, "overview");
                        if !ov.is_empty() {
                            ep["overview"] = Value::String(ov.into());
                        }
                    }
                    if !en_name.is_empty() {
                        final_en_name = en_name.to_string();
                    }
                }
                if !final_en_name.is_empty() && final_en_name != s(&ep, "name") {
                    ep["english_title"] = Value::String(final_en_name);
                }
                if nfo::is_placeholder_ep_title(s(&ep, "name")) {
                    ep["name"] = Value::String(format!("第 {ep_num} 集"));
                }
                let rt = i(&ep, "runtime");
                if rt > 0 {
                    runtimes.push(rt);
                }

                for f in matched {
                    matched_rels.insert(f.rel.clone());
                    if !f.dir_rel.is_empty() {
                        season_dirs.insert(f.dir_rel.clone());
                    }
                    // 多集合并文件（E01-E02）只在起始集写一次 NFO/图片，避免同文件二次覆盖成第 2 集元数据
                    if f.end > f.ep && ep_num != f.ep {
                        continue;
                    }
                    let stem = stem_of(&f.file_name);
                    let nfo_in_key = if f.dir_rel.is_empty() {
                        format!("{stem}.nfo")
                    } else {
                        format!("{}/{stem}.nfo", f.dir_rel)
                    };
                    let nfo_rel = format!("{series_dir}/{nfo_in_key}");

                    let thumb_ref = if opt.pick_images && !s(&ep, "still_path").is_empty() {
                        let local_name = format!("{stem}-thumb.jpg");
                        let img_in_key = if f.dir_rel.is_empty() {
                            local_name.clone()
                        } else {
                            format!("{}/{local_name}", f.dir_rel)
                        };
                        let ok = save_image(
                            &self.tmdb,
                            &self.out_root,
                            &series_dir,
                            &img_in_key,
                            s(&ep, "still_path"),
                            opt.force_overwrite,
                        )
                        .await
                        .is_ok();
                        if ok {
                            push_unique(&mut files, img_in_key);
                        }
                        art_ref(ok, &local_name, s(&ep, "still_path"))
                    } else {
                        remote_url_of(s(&ep, "still_path"))
                    };

                    let content = nfo::build_episode_nfo_art(&d, season, &ep, &now(), &thumb_ref);
                    match write_nfo(&self.out_root, &nfo_rel, content, opt.force_overwrite, true)
                        .await
                    {
                        Ok(true) => {
                            ok_count += 1;
                            push_unique(&mut files, nfo_in_key);
                        }
                        Ok(false) => skip_count += 1,
                        Err(_) => skip_count += 1,
                    }
                }
            }

            // 季目录产物：在每一季实际存放 STRM 的子文件夹内写 season.nfo 与季海报 poster.jpg
            if !season_dirs.is_empty() {
                let sp_path = nfo::poster_path_of(&sd);
                for d_rel in &season_dirs {
                    let rel_dir = format!("{series_dir}/{d_rel}");
                    let mut sp_ref = remote_url_of(&sp_path);
                    if opt.pick_images && !sp_path.is_empty() {
                        let ok = save_image(
                            &self.tmdb,
                            &self.out_root,
                            &rel_dir,
                            "poster.jpg",
                            &sp_path,
                            opt.force_overwrite,
                        )
                        .await
                        .is_ok();
                        if ok {
                            sp_ref = "poster.jpg".into();
                            push_unique(&mut files, format!("{d_rel}/poster.jpg"));
                        }
                    }
                    let se_nfo_rel = format!("{rel_dir}/season.nfo");
                    let se_content = nfo::build_season_nfo(&sd, &title, season, &sp_ref, &now());
                    if let Ok(true) = write_nfo(
                        &self.out_root,
                        &se_nfo_rel,
                        se_content,
                        opt.force_overwrite,
                        true,
                    )
                    .await
                    {
                        ok_count += 1;
                        push_unique(&mut files, format!("{d_rel}/season.nfo"));
                    }
                }
            }
        }

        // 片长兜底必须在生成 tvshow.nfo 之前回填
        let has_rt = arr(&d, "episode_run_time")
            .iter()
            .any(|x| x.as_i64().unwrap_or(0) > 0);
        if !has_rt && !runtimes.is_empty() {
            let avg = runtimes.iter().sum::<i64>() / runtimes.len() as i64;
            if avg > 0 {
                d["episode_run_time"] = json!([avg]);
            }
        }

        let mut poster_ref = remote_url_of(&nfo::poster_path_of(&d));
        let mut fanart_ref = remote_url_of(&nfo::backdrop_path_of(&d));
        let logo_path = nfo::pick_logo(arr(&d["images"], "logos"));
        let mut logo_ref = remote_url_of(&logo_path);
        if opt.pick_images {
            let pp = nfo::poster_path_of(&d);
            if !pp.is_empty()
                && save_image(
                    &self.tmdb,
                    &self.out_root,
                    &series_dir,
                    "poster.jpg",
                    &pp,
                    opt.force_overwrite,
                )
                .await
                .is_ok()
            {
                poster_ref = "poster.jpg".into();
                push_unique(&mut files, "poster.jpg".into());
            }
            let bp = nfo::backdrop_path_of(&d);
            if !bp.is_empty()
                && save_image(
                    &self.tmdb,
                    &self.out_root,
                    &series_dir,
                    "fanart.jpg",
                    &bp,
                    opt.force_overwrite,
                )
                .await
                .is_ok()
            {
                fanart_ref = "fanart.jpg".into();
                push_unique(&mut files, "fanart.jpg".into());
            }
            if !logo_path.is_empty()
                && save_image(
                    &self.tmdb,
                    &self.out_root,
                    &series_dir,
                    "logo.png",
                    &logo_path,
                    opt.force_overwrite,
                )
                .await
                .is_ok()
            {
                logo_ref = "logo.png".into();
                push_unique(&mut files, "logo.png".into());
            }
        }

        let tv_path = format!("{series_dir}/tvshow.nfo");
        match write_nfo(
            &self.out_root,
            &tv_path,
            nfo::build_tvshow_nfo_art(&d, &now(), &poster_ref, &fanart_ref, &logo_ref),
            opt.force_overwrite,
            true,
        )
        .await
        {
            Ok(true) => {
                ok_count += 1;
                push_unique(&mut files, "tvshow.nfo".into());
            }
            Ok(false) => skip_count += 1,
            Err(e) => {
                out.message = format!("写入 tvshow.nfo 失败: {e}");
                return out;
            }
        }

        let unmatched: Vec<&str> = eps
            .iter()
            .filter(|f| !matched_rels.contains(&f.rel))
            .map(|f| f.rel.as_str())
            .collect();
        out.status = "ok".into();
        out.files = files;
        let mut msg = format!("写入/更新 {ok_count} 个文件，跳过 {skip_count} 项");
        if !unmatched.is_empty() {
            let preview = unmatched
                .iter()
                .take(3)
                .copied()
                .collect::<Vec<_>>()
                .join("、");
            msg.push_str(&format!(
                "；{} 个本地文件未匹配到 TMDB 集（如：{preview}）",
                unmatched.len()
            ));
        }
        if !failed_seasons.is_empty() {
            let fs = failed_seasons
                .iter()
                .map(|s| format!("第{s}季"))
                .collect::<Vec<_>>()
                .join("、");
            msg.push_str(&format!("；季详情获取失败：{fs}"));
        }
        out.message = msg;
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
            // 年份过滤无结果时去掉年份重试（点映/上映年份差异）
            if pool.is_empty() && !y.is_empty() {
                for q in [query.clone(), base_clean(name)] {
                    if let Ok(r) = self.tmdb.search_movie(&q, "").await {
                        pool.extend(r);
                    }
                    if !pool.is_empty() {
                        break;
                    }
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
        let mut d = match self.tmdb.movie_details_in(id, &lang(opt)).await {
            Ok(d) => d,
            Err(e) => {
                out.message = format!("获取电影详情失败: {e}");
                return out;
            }
        };
        if let Ok(en) = self.tmdb.movie_details_in(id, "en-US").await {
            fill_movie_from_en(&mut d, &en);
        }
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
        let movie_files = find_movie_files(l, fid).await;
        if movie_files.is_empty() {
            out.message = "目录内未找到视频文件".into();
            return out;
        }

        let logo_path = nfo::pick_logo(arr(&d["images"], "logos"));
        let mut logo_ref = remote_url_of(&logo_path);
        let logo_saved = if opt.pick_images && !logo_path.is_empty() {
            save_image(
                &self.tmdb,
                &self.out_root,
                &dir,
                "logo.png",
                &logo_path,
                opt.force_overwrite,
            )
            .await
            .is_ok()
        } else {
            false
        };
        if logo_saved {
            logo_ref = "logo.png".into();
            push_unique(&mut out.files, "logo.png".into());
        }

        let mut nfo_ok = 0usize;
        for file_name in &movie_files {
            let stem = stem_of(file_name);
            let mut poster_ref = remote_url_of(&nfo::poster_path_of(&d));
            let mut fanart_ref = remote_url_of(&nfo::backdrop_path_of(&d));
            if opt.pick_images {
                let pp = nfo::poster_path_of(&d);
                let pname = format!("{stem}-poster.jpg");
                if !pp.is_empty()
                    && save_image(
                        &self.tmdb,
                        &self.out_root,
                        &dir,
                        &pname,
                        &pp,
                        opt.force_overwrite,
                    )
                    .await
                    .is_ok()
                {
                    poster_ref = pname.clone();
                    push_unique(&mut out.files, pname);
                }
                let bp = nfo::backdrop_path_of(&d);
                let fname = format!("{stem}-fanart.jpg");
                if !bp.is_empty()
                    && save_image(
                        &self.tmdb,
                        &self.out_root,
                        &dir,
                        &fname,
                        &bp,
                        opt.force_overwrite,
                    )
                    .await
                    .is_ok()
                {
                    fanart_ref = fname.clone();
                    push_unique(&mut out.files, fname);
                }
            }
            let nfo_name = format!("{stem}.nfo");
            match write_nfo(
                &self.out_root,
                &format!("{dir}/{nfo_name}"),
                nfo::build_movie_nfo_art(&d, &now(), &poster_ref, &fanart_ref, &logo_ref),
                opt.force_overwrite,
                true,
            )
            .await
            {
                Ok(true) => {
                    nfo_ok += 1;
                    push_unique(&mut out.files, nfo_name);
                }
                Ok(false) => {}
                Err(e) => {
                    out.message = format!("写入 NFO 失败: {e}");
                    return out;
                }
            }
        }
        if nfo_ok > 0 {
            out.status = "ok".into();
            out.message = format!("刮削成功（写入 {nfo_ok} 个 NFO）");
        } else {
            out.status = "skip".into();
            out.message = "NFO 已存在且无需补充更新；使用「重新刮削」可直接覆盖重写".into();
        }
        out
    }

    /// 收集剧集视频文件（根目录及最多 3 层子目录），记录目录季号、显式 Sxx 季号、集号与多集范围。
    /// 路径段统一用磁盘 sanitize 后的名字，保证 NFO/图片目录与实际 .strm 目录完全一致。
    async fn collect_ep_files<L: Lister + ?Sized>(
        &self,
        l: &L,
        fid: &str,
    ) -> Result<Vec<EpFile>, String> {
        let mut out = Vec::new();
        let mut stack: Vec<(String, String, Option<i32>, i32)> =
            vec![(fid.to_string(), String::new(), None, 0)];
        while let Some((cur_fid, rel_prefix, dir_season, depth)) = stack.pop() {
            let entries = l.list(&cur_fid).await.map_err(|e| e.to_string())?;
            for f in entries {
                if f.file {
                    if !rename::is_video(&f.file_name) {
                        continue;
                    }
                    let file_name = safe_seg(&f.file_name);
                    let rel = if rel_prefix.is_empty() {
                        file_name.clone()
                    } else {
                        format!("{rel_prefix}/{file_name}")
                    };
                    let (snum, en, end, ok0) = rename::parse_episode_full(&file_name);
                    let sxe_season = if snum > 0 {
                        Some(snum)
                    } else {
                        explicit_sxe_season(&file_name)
                    };
                    let (ep, end, ok) = if ok0 {
                        (en, end, true)
                    } else if let Some(n) = bare_ep(&file_name).filter(|n| *n > 0 && *n <= 999) {
                        (n, 0, true)
                    } else {
                        (en, end, false)
                    };
                    out.push(EpFile {
                        rel,
                        dir_rel: rel_prefix.clone(),
                        file_name,
                        sxe_season,
                        dir_season,
                        ep,
                        end,
                        ok,
                    });
                } else if !f.fid.is_empty() && depth < 3 {
                    if is_skipped_walk_dir(&f.file_name) {
                        continue;
                    }
                    let seg = safe_seg(&f.file_name);
                    let child_rel = if rel_prefix.is_empty() {
                        seg
                    } else {
                        format!("{rel_prefix}/{seg}")
                    };
                    let child_season = rename::dir_season_number(&f.file_name).or(dir_season);
                    stack.push((f.fid.clone(), child_rel, child_season, depth + 1));
                }
            }
        }
        out.sort_by(|a, b| a.rel.cmp(&b.rel));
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

#[derive(Debug, Clone)]
struct EpFile {
    rel: String,
    dir_rel: String,
    file_name: String,
    sxe_season: Option<i32>,
    dir_season: Option<i32>,
    ep: i32,
    end: i32,
    ok: bool,
}

fn ep_season_hint(f: &EpFile) -> Option<i32> {
    if f.sxe_season.is_some() {
        f.sxe_season
    } else {
        f.dir_season
    }
}

/// 文件所属的有效季号：文件名显式 Sxx 优先，其次最近一级能识别季号的目录，最后回退到默认季。
fn ep_eff_season(f: &EpFile, fallback_season: i32) -> i32 {
    if let Some(s) = f.sxe_season {
        return s;
    }
    if let Some(d) = f.dir_season {
        return d;
    }
    fallback_season
}

/// 严格按季匹配：绝不把某季的集号匹配到别的季目录文件上（杜绝跨季串集）。
fn matching_files(eps: &[EpFile], season: i32, ep_num: i32, fallback_season: i32) -> Vec<&EpFile> {
    let mut out = Vec::new();
    for f in eps {
        if !f.ok || f.ep <= 0 {
            continue;
        }
        if ep_eff_season(f, fallback_season) != season {
            continue;
        }
        let hit = if f.end > f.ep {
            ep_num >= f.ep && ep_num <= f.end
        } else {
            f.ep == ep_num
        };
        if hit {
            out.push(f);
        }
    }
    out
}

fn explicit_sxe_season(name: &str) -> Option<i32> {
    let stem = name.rfind('.').map(|i| &name[..i]).unwrap_or(name);
    regex_once(r"(?i)(?:^|[^a-z0-9])s([0-9]{1,2})[ ._-]*e[0-9]{1,3}")
        .captures(stem)
        .and_then(|c| c[1].parse::<i32>().ok())
        .filter(|s| *s <= 99)
}

fn is_skipped_walk_dir(name: &str) -> bool {
    let t = name.trim();
    if t.starts_with('.') || t.starts_with('@') {
        return true;
    }
    let l = t.to_ascii_lowercase();
    if matches!(
        l.as_str(),
        "extras"
            | "extra"
            | "bonus"
            | "bonuses"
            | "behind the scenes"
            | "behind-the-scenes"
            | "deleted scenes"
            | "featurettes"
            | "interviews"
            | "scenes"
            | "trailers"
            | "sample"
            | "samples"
            | "#recycle"
            | "$recycle.bin"
            | "字幕"
    ) {
        return true;
    }
    t.contains("花絮") || t.contains("幕后花絮") || t == "预告片"
}

fn art_ref(local_ok: bool, local_name: &str, remote_path: &str) -> String {
    if local_ok && !local_name.is_empty() {
        local_name.to_string()
    } else {
        remote_url_of(remote_path)
    }
}
fn remote_url_of(p: &str) -> String {
    if p.is_empty() {
        String::new()
    } else {
        format!("{PUBLIC_IMAGE_BASE}{p}")
    }
}
fn push_unique(files: &mut Vec<String>, item: String) {
    if !files.iter().any(|x| x == &item) {
        files.push(item);
    }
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
async fn find_movie_files<L: Lister + ?Sized>(l: &L, fid: &str) -> Vec<String> {
    let Ok(entries) = l.list(fid).await else {
        return Vec::new();
    };
    let mut files: Vec<String> = entries
        .into_iter()
        .filter(|f| f.file && rename::is_video(&f.file_name))
        .map(|f| f.file_name)
        .collect();
    files.sort();
    if files.len() > 1 {
        files.retain(|n| {
            let low = stem_of(n).to_ascii_lowercase();
            !low.contains("sample") && !low.contains("trailer") && !low.contains("预告片")
        });
    }
    files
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
        if force {
            // 覆盖模式：无论是否为 QS 生成的 NFO，一律用新数据整份重写（保留旧 dateadded）
            let body = preserve_dateadded(&old, &content);
            atomic_write(&path, &body)?;
            return Ok(true);
        }
        if merge && nfo::is_own_nfo(&old) {
            match nfo::merge_own_nfo(&old, &content) {
                Some((merged, changed)) => {
                    if !changed {
                        return Ok(false);
                    }
                    atomic_write(&path, &merged)?;
                    return Ok(true);
                }
                None => {
                    // 旧 NFO 是非法 XML（如早期无根节点格式），直接用合法新 NFO 重写
                    atomic_write(&path, &content)?;
                    return Ok(true);
                }
            }
        }
        return Ok(false);
    }
    atomic_write(&path, &content)?;
    Ok(true)
}

fn preserve_dateadded(old: &[u8], new: &[u8]) -> Vec<u8> {
    let old_s = String::from_utf8_lossy(old);
    let Some(a) = old_s.find("<dateadded>") else {
        return new.to_vec();
    };
    let Some(b) = old_s[a..].find("</dateadded>") else {
        return new.to_vec();
    };
    let val = &old_s[a + 11..a + b];
    if val.trim().is_empty() {
        return new.to_vec();
    }
    let new_s = String::from_utf8_lossy(new);
    let (Some(na), Some(nb)) = (new_s.find("<dateadded>"), new_s.find("</dateadded>")) else {
        return new.to_vec();
    };
    if nb <= na {
        return new.to_vec();
    }
    let mut out = String::with_capacity(new_s.len());
    out.push_str(&new_s[..na + 11]);
    out.push_str(val);
    out.push_str(&new_s[nb..]);
    out.into_bytes()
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

/// 保存图片到本地：返回 Ok 表示目标本地图片已就绪（本次下载成功或本地已有可用文件）；
/// 返回 Err 表示本地没有该图片可用。force=true 时重新下载并覆盖已有文件。
async fn save_image(
    tmdb: &Arc<Tmdb>,
    out_root: &std::path::Path,
    rel_dir: &str,
    filename: &str,
    remote: &str,
    force: bool,
) -> Result<String, String> {
    let p = crate::strm::safe_join(out_root, &format!("{rel_dir}/{filename}"))
        .ok_or_else(|| "非法路径".to_string())?;
    if p.exists() && !force {
        return Ok(filename.into());
    }
    if remote.is_empty() {
        return Err("无图片".into());
    }
    match tmdb.download(remote, 15 * 1024 * 1024).await {
        Ok(bytes) => match atomic_write(&p, &bytes) {
            Ok(()) => Ok(filename.into()),
            Err(_) if p.exists() => Ok(filename.into()),
            Err(e) => Err(e),
        },
        Err(e) => {
            if p.exists() {
                // 下载失败但本地已有旧图可用，优先让 NFO 指向本地图而不是失效远程 URL
                Ok(filename.into())
            } else {
                Err(e.to_string())
            }
        }
    }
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
    for k in ["overview", "tagline", "poster_path", "backdrop_path"] {
        if s(d, k).is_empty() && !s(en, k).is_empty() {
            d[k] = Value::String(s(en, k).into());
        }
    }
    fill_images_if_missing(d, en);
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
            if let Some(en_sn) = en_seasons.get(&i(sn, "season_number")) {
                for k in ["overview", "poster_path"] {
                    if s(sn, k).is_empty() && !s(en_sn, k).is_empty() {
                        sn[k] = Value::String(s(en_sn, k).into());
                    }
                }
            }
        }
    }
}

fn fill_movie_from_en(d: &mut Value, en: &Value) {
    for k in ["overview", "tagline", "poster_path", "backdrop_path"] {
        if s(d, k).is_empty() && !s(en, k).is_empty() {
            d[k] = Value::String(s(en, k).into());
        }
    }
    fill_images_if_missing(d, en);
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
    let en_title = s(en, "title");
    if !en_title.is_empty() && en_title != s(d, "title") {
        d["english_title"] = Value::String(en_title.into());
    }
    if en
        .get("belongs_to_collection")
        .map(Value::is_object)
        .unwrap_or(false)
        && d.get("belongs_to_collection")
            .map(Value::is_null)
            .unwrap_or(true)
    {
        d["belongs_to_collection"] = en["belongs_to_collection"].clone();
    }
}

fn fill_images_if_missing(d: &mut Value, en: &Value) {
    for key in ["logos", "posters", "backdrops"] {
        let empty = arr(&d["images"], key).is_empty();
        if empty && !arr(&en["images"], key).is_empty() {
            if d.get("images").and_then(Value::as_object).is_none() {
                d["images"] = json!({});
            }
            d["images"][key] = en["images"][key].clone();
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

    fn ep_file(
        rel: &str,
        sxe: Option<i32>,
        ds: Option<i32>,
        ep: i32,
        end: i32,
        ok: bool,
    ) -> EpFile {
        let dir_rel = rel
            .rsplit_once('/')
            .map(|x| x.0.to_string())
            .unwrap_or_default();
        EpFile {
            rel: rel.into(),
            dir_rel,
            file_name: rel.rsplit('/').next().unwrap_or(rel).into(),
            sxe_season: sxe,
            dir_season: ds,
            ep,
            end,
            ok,
        }
    }

    #[test]
    fn matching_never_leaks_across_seasons() {
        let eps = vec![
            ep_file("Season 1/第02集.mkv", None, Some(1), 2, 0, true),
            ep_file("Season 2/第02集.mkv", None, Some(2), 2, 0, true),
            ep_file("第一季/02.mkv", None, Some(1), 2, 0, true),
            ep_file("Specials/SP1.mkv", None, Some(0), 1, 0, true),
            ep_file("Specials2/S00E03.mkv", Some(0), None, 3, 0, true),
            ep_file("Other.S03E05.mkv", Some(3), None, 5, 0, true),
            ep_file("Show.S01E01-E02.mkv", Some(1), None, 1, 2, true),
            ep_file("01.mkv", None, None, 1, 0, true),
            ep_file("花絮/EP99.mkv", None, None, 99, 0, true),
        ];
        let s1e2: Vec<_> = matching_files(&eps, 1, 2, 1)
            .into_iter()
            .map(|f| f.rel.as_str())
            .collect();
        assert!(s1e2.contains(&"Season 1/第02集.mkv"));
        assert!(!s1e2.contains(&"Season 2/第02集.mkv"));
        let s2e2: Vec<_> = matching_files(&eps, 2, 2, 1)
            .into_iter()
            .map(|f| f.rel.as_str())
            .collect();
        assert_eq!(s2e2, vec!["Season 2/第02集.mkv"]);

        assert!(
            matching_files(&eps, 1, 1, 1)
                .iter()
                .all(|f| f.rel != "Specials/SP1.mkv")
        );
        assert!(
            matching_files(&eps, 1, 3, 1)
                .iter()
                .all(|f| f.rel != "Specials2/S00E03.mkv")
        );
        let s0e3: Vec<_> = matching_files(&eps, 0, 3, 1)
            .into_iter()
            .map(|f| f.rel.as_str())
            .collect();
        assert_eq!(s0e3, vec!["Specials2/S00E03.mkv"]);

        let s3e5: Vec<_> = matching_files(&eps, 3, 5, 1)
            .into_iter()
            .map(|f| f.rel.as_str())
            .collect();
        assert_eq!(s3e5, vec!["Other.S03E05.mkv"]);
        assert!(
            matching_files(&eps, 1, 5, 1)
                .iter()
                .all(|f| f.rel != "Other.S03E05.mkv")
        );

        assert_eq!(
            matching_files(&eps, 1, 1, 1)
                .iter()
                .filter(|f| f.rel.contains("E01-E02"))
                .count(),
            1
        );
        assert_eq!(
            matching_files(&eps, 1, 2, 1)
                .iter()
                .filter(|f| f.rel.contains("E01-E02"))
                .count(),
            1
        );
        assert!(
            matching_files(&eps, 1, 3, 1)
                .iter()
                .all(|f| f.rel != "Show.S01E01-E02.mkv")
        );
        assert!(
            matching_files(&eps, 2, 1, 1)
                .iter()
                .all(|f| f.rel != "01.mkv")
        );
        assert!(
            matching_files(&eps, 1, 1, 1)
                .iter()
                .any(|f| f.rel == "01.mkv")
        );
    }

    #[test]
    fn explicit_sxe_and_extras_dirs() {
        assert_eq!(explicit_sxe_season("xx.S00E01.mkv"), Some(0));
        assert_eq!(explicit_sxe_season("xx.s03.e05.mkv"), Some(3));
        assert_eq!(explicit_sxe_season("第01集.mkv"), None);
        assert!(is_skipped_walk_dir("花絮"));
        assert!(is_skipped_walk_dir("Extras"));
        assert!(is_skipped_walk_dir("@eaDir"));
        assert!(is_skipped_walk_dir("#recycle"));
        assert!(!is_skipped_walk_dir("Specials"));
        assert!(!is_skipped_walk_dir("Season 1"));
    }

    #[test]
    fn movie_en_fallback_and_poster_from_images() {
        let mut d = json!({"id": 1, "title": "电影", "overview": "", "tagline": "", "images": {"logos": [], "posters": [{"file_path": "/p.jpg"}]}});
        let en = json!({"title": "Movie EN", "overview": "EN plot", "tagline": "tag", "poster_path": "/en.jpg", "videos": {"results": [{"key": "k"}]}});
        fill_movie_from_en(&mut d, &en);
        assert_eq!(s(&d, "overview"), "EN plot");
        assert_eq!(s(&d, "tagline"), "tag");
        assert_eq!(s(&d, "english_title"), "Movie EN");
        assert_eq!(nfo::poster_path_of(&d), "/en.jpg");
        assert_eq!(
            nfo::poster_path_of(
                &json!({"poster_path": "", "images": {"posters": [{"file_path": "/from_list.jpg"}]}})
            ),
            "/from_list.jpg"
        );
    }

    #[tokio::test]
    async fn force_overwrite_replaces_non_own_nfo_and_keeps_dateadded() {
        let td = tempfile::tempdir().unwrap();
        let rel = "lib/Show/ep1.nfo";
        let p = td.path().join("lib/Show/ep1.nfo");
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, b"<episodedetails><title>TMM Title</title><dateadded>2024-01-02T03:04:05</dateadded></episodedetails>").unwrap();

        let new_nfo = nfo::build_episode_nfo(
            &json!({"name": "剧"}),
            1,
            &json!({"name": "新标题", "episode_number": 1}),
            "2026-12-29T10:00:00",
        );
        assert!(
            !write_nfo(td.path(), rel, new_nfo.clone(), false, true)
                .await
                .unwrap()
        );
        assert!(
            String::from_utf8(std::fs::read(&p).unwrap())
                .unwrap()
                .contains("TMM Title")
        );

        assert!(
            write_nfo(td.path(), rel, new_nfo, true, true)
                .await
                .unwrap()
        );
        let after = String::from_utf8(std::fs::read(&p).unwrap()).unwrap();
        assert!(after.contains("<title>新标题</title>"));
        assert!(!after.contains("TMM Title"));
        assert!(after.contains("<dateadded>2024-01-02T03:04:05</dateadded>"));
    }

    #[tokio::test]
    async fn non_force_rewrites_rootless_own_nfo_to_valid_xml() {
        let td = tempfile::tempdir().unwrap();
        let p = td.path().join("ep1.nfo");
        std::fs::write(
            &p,
            format!("{}{}", nfo::NFO_HEADER, "  <title>旧</title>\n"),
        )
        .unwrap();
        let new_nfo = nfo::build_episode_nfo(
            &json!({"name": "剧"}),
            1,
            &json!({"name": "新标题", "episode_number": 1}),
            "2026-12-29T10:00:00",
        );
        assert!(
            write_nfo(td.path(), "ep1.nfo", new_nfo, false, true)
                .await
                .unwrap()
        );
        let after = std::fs::read(&p).unwrap();
        assert_eq!(nfo::parse_nfo_root(&after).unwrap().name, "episodedetails");
    }
}
