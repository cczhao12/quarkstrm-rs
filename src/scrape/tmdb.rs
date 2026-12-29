use anyhow::{Result, anyhow};
use serde_json::Value;
use std::sync::RwLock;
use std::time::Duration;

pub const PUBLIC_IMAGE_BASE: &str = "https://image.tmdb.org/t/p/original";
pub const PUBLIC_PROFILE_BASE: &str = "https://image.tmdb.org/t/p/h632";

pub struct Tmdb {
    api_key: String,
    api_base: RwLock<String>,
    img_base: RwLock<String>,
    hc: reqwest::Client,
}

impl Tmdb {
    pub fn new(api_key: &str, proxy: &str) -> Result<Self> {
        Self::with_bases(
            api_key,
            proxy,
            "https://api.themoviedb.org/3",
            PUBLIC_IMAGE_BASE,
        )
    }
    pub fn with_bases(api_key: &str, proxy: &str, api_base: &str, img_base: &str) -> Result<Self> {
        let api_key = api_key.trim();
        if api_key.is_empty() {
            return Err(anyhow!("尚未填写 TMDB API Key"));
        }
        let mut b = reqwest::Client::builder().timeout(Duration::from_secs(60));
        let p = proxy.trim();
        if !p.is_empty() {
            b = b.proxy(
                reqwest::Proxy::all(p)
                    .map_err(|_| anyhow!("代理地址格式不正确，应类似 http://192.168.6.4:7890"))?,
            );
        }
        let hc = b.build()?;
        Ok(Self {
            api_key: api_key.into(),
            api_base: RwLock::new(api_base.trim_end_matches('/').into()),
            img_base: RwLock::new(img_base.trim_end_matches('/').into()),
            hc,
        })
    }
    pub fn set_endpoints(&self, api: &str, img: &str) {
        if !api.is_empty() {
            *self.api_base.write().unwrap() = api.trim_end_matches('/').into();
        }
        if !img.is_empty() {
            *self.img_base.write().unwrap() = img.trim_end_matches('/').into();
        }
    }

    async fn get_json(&self, path: &str, query: &[(&str, String)], lang: &str) -> Result<Value> {
        let mut u = url::Url::parse(&format!("{}{}", self.api_base.read().unwrap(), path))?;
        {
            let mut q = u.query_pairs_mut();
            q.append_pair("api_key", &self.api_key);
            q.append_pair("language", lang);
            q.append_pair(
                "cb",
                &format!(
                    "{}",
                    chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
                ),
            );
            for (k, v) in query {
                q.append_pair(k, v);
            }
        }
        let resp = self
            .hc
            .get(u)
            .header("Accept", "application/json")
            .send()
            .await
            .map_err(|e| anyhow!("连接 TMDB 失败（国内网络需在设置中填写代理）: {e}"))?;
        let st = resp.status().as_u16();
        let body = resp
            .bytes()
            .await
            .map_err(|e| anyhow!("读取 TMDB 响应失败: {e}"))?;
        if st == 401 {
            return Err(anyhow!("TMDB API Key 无效（401），请检查设置中的 Key"));
        }
        if st != 200 {
            return Err(anyhow!("TMDB 返回异常状态 {st}"));
        }
        serde_json::from_slice(&body).map_err(|e| anyhow!("解析 TMDB 响应失败: {e}"))
    }

    pub async fn download(&self, file_path: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let p = if file_path.starts_with('/') {
            file_path.into()
        } else {
            format!("/{file_path}")
        };
        let url = format!("{}{}", self.img_base.read().unwrap(), p);
        let resp = self
            .hc
            .get(url)
            .send()
            .await
            .map_err(|e| anyhow!("下载图片失败: {e}"))?;
        if resp.status().as_u16() != 200 {
            return Err(anyhow!("下载图片返回状态 {}", resp.status().as_u16()));
        }
        let b = resp
            .bytes()
            .await
            .map_err(|e| anyhow!("下载图片中断: {e}"))?;
        if b.len() > max_bytes {
            return Err(anyhow!("图片超过大小上限"));
        }
        if b.is_empty() {
            return Err(anyhow!("图片内容为空"));
        }
        Ok(b.to_vec())
    }

    pub async fn search_tv(&self, query: &str, year: &str) -> Result<Vec<Value>> {
        let mut q = vec![("query", query.to_string())];
        if !year.is_empty() {
            q.push(("first_air_date_year", year.to_string()));
        }
        Ok(self
            .get_json("/search/tv", &q, "zh-CN")
            .await?
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }
    pub async fn search_movie(&self, query: &str, year: &str) -> Result<Vec<Value>> {
        let mut q = vec![("query", query.to_string())];
        if !year.is_empty() {
            q.push(("year", year.to_string()));
        }
        Ok(self
            .get_json("/search/movie", &q, "zh-CN")
            .await?
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }
    pub async fn tv_details(&self, id: i64) -> Result<Value> {
        self.tv_details_in(id, "zh-CN").await
    }
    pub async fn tv_details_in(&self, id: i64, lang: &str) -> Result<Value> {
        self.get_json(
            &format!("/tv/{id}"),
            &[
                (
                    "append_to_response",
                    "credits,aggregate_credits,external_ids,content_ratings,images,keywords,videos"
                        .into(),
                ),
                ("include_image_language", "zh,en,null".into()),
            ],
            lang,
        )
        .await
        .map(ensure_external_tmdb_id)
    }
    pub async fn season_details(&self, id: i64, season: i32) -> Result<Value> {
        self.season_details_in(id, season, "zh-CN").await
    }
    pub async fn season_details_in(&self, id: i64, season: i32, lang: &str) -> Result<Value> {
        self.get_json(&format!("/tv/{id}/season/{season}"), &[], lang)
            .await
    }
    pub async fn episode_images(&self, id: i64, season: i32, episode: i32) -> Result<Value> {
        self.get_json(
            &format!("/tv/{id}/season/{season}/episode/{episode}/images"),
            &[],
            "zh-CN",
        )
        .await
    }
    pub async fn episode_extra(&self, id: i64, season: i32, episode: i32) -> Result<Value> {
        self.get_json(
            &format!("/tv/{id}/season/{season}/episode/{episode}"),
            &[("append_to_response", "translations".into())],
            "zh-CN",
        )
        .await
    }
    pub async fn movie_details(&self, id: i64) -> Result<Value> {
        self.movie_details_in(id, "zh-CN").await
    }
    pub async fn movie_details_in(&self, id: i64, lang: &str) -> Result<Value> {
        self.get_json(
            &format!("/movie/{id}"),
            &[
                (
                    "append_to_response",
                    "credits,keywords,release_dates,images,external_ids,videos".into(),
                ),
                ("include_image_language", "zh,en,null".into()),
            ],
            lang,
        )
        .await
        .map(ensure_external_tmdb_id)
    }
}

fn ensure_external_tmdb_id(mut v: Value) -> Value {
    if let Some(obj) = v.as_object_mut() {
        let id = obj.get("id").and_then(Value::as_i64).unwrap_or(0);
        if id > 0 {
            let ext = obj
                .entry("external_ids")
                .or_insert_with(|| serde_json::json!({}));
            if let Some(eo) = ext.as_object_mut() {
                eo.entry("tmdb_id").or_insert_with(|| serde_json::json!(id));
            }
        }
    }
    v
}

pub fn parse_translations(ex: &Value) -> Vec<Value> {
    let raw = ex
        .get("translations")
        .filter(|v| !v.is_null() && !v.as_object().is_some_and(|m| m.is_empty()))
        .or_else(|| ex.get("results"))
        .cloned()
        .unwrap_or(Value::Null);
    if let Some(a) = raw.as_array() {
        return a.clone();
    }
    if let Some(m) = raw.as_object() {
        for k in ["results", "translations", "items", "data"] {
            if let Some(a) = m.get(k).and_then(Value::as_array) {
                return a.clone();
            }
        }
        let mut out = Vec::new();
        for (key, val) in m {
            if !val.is_object() {
                continue;
            }
            let mut item = val.clone();
            if s(&item, "iso_639_1").is_empty() {
                let parts: Vec<&str> = key.splitn(2, '-').collect();
                item["iso_639_1"] = Value::String(parts[0].into());
                if parts.len() > 1 {
                    item["iso_3166_1"] = Value::String(parts[1].into());
                }
            }
            out.push(item);
        }
        return out;
    }
    vec![]
}
pub fn tr_title(t: &Value) -> String {
    t.pointer("/data/name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}
pub fn tr_plot(t: &Value) -> String {
    let a = t
        .pointer("/data/overview")
        .and_then(Value::as_str)
        .unwrap_or("");
    if a.is_empty() {
        s(t, "overview").to_string()
    } else {
        a.into()
    }
}
pub fn s<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}
pub fn i(v: &Value, key: &str) -> i64 {
    v.get(key).and_then(Value::as_i64).unwrap_or(0)
}
pub fn f(v: &Value, key: &str) -> f64 {
    v.get(key).and_then(Value::as_f64).unwrap_or(0.0)
}
pub fn arr<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v.get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}
