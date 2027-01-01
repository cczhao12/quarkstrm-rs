use super::{AppState, text_response};
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{Method, Request, header},
    response::Response,
};
use serde_json::Value;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

const PLAYLIST_TTL: Duration = Duration::from_secs(2 * 3600); // auth_key 3h 过期，留 1h 余量
const DEFAULT_RESOLUTIONS: &str = "4k,2k,super,high,normal,low";
const RES_PRIORITY: [&str; 6] = ["4k", "2k", "super", "high", "normal", "low"];

struct PlaylistCacheEntry {
    body: String,
    at: Instant,
}

fn playlist_cache() -> &'static StdMutex<HashMap<String, PlaylistCacheEntry>> {
    static CACHE: OnceLock<StdMutex<HashMap<String, PlaylistCacheEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| StdMutex::new(HashMap::new()))
}

pub fn invalidate_playlist_cache(fid: &str) {
    let mut g = playlist_cache().lock().unwrap_or_else(|e| e.into_inner());
    let keys: Vec<String> = g
        .keys()
        .filter(|k| k.starts_with(&format!("{fid}:")))
        .cloned()
        .collect();
    for k in keys {
        g.remove(&k);
    }
}

fn cache_key(fid: &str, res_req: &str, ck: &str) -> String {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    ck.hash(&mut h);
    format!("{fid}:{res_req}:{}", h.finish())
}

fn hls_resolution_env() -> String {
    std::env::var("QSTRM_HLS_RESOLUTION")
        .ok()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty() && s != "auto")
        .unwrap_or_default()
}

/// 从 video_list 挑可用档位：优先指定档位，否则按 4k > 2k > super > high > normal > low；跳过未转码完成或空地址
pub fn pick_hls_candidate(data: &Value, want_res: &str) -> Option<(String, String)> {
    let list = data.get("video_list")?.as_array()?;
    let mut candidates: Vec<(String, String)> = Vec::new();
    for item in list {
        let res = item
            .get("resolution")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let vi = item.get("video_info");
        let url = vi
            .and_then(|v| v.get("url"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let finished = vi
            .and_then(|v| v.get("finish"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if !url.is_empty() && finished && !res.is_empty() {
            candidates.push((res, url.to_string()));
        }
    }
    if !want_res.is_empty() {
        if let Some(found) = candidates.iter().find(|(r, _)| r == want_res) {
            return Some(found.clone());
        }
    }
    for pref in RES_PRIORITY {
        if let Some(found) = candidates.iter().find(|(r, _)| r == pref) {
            return Some(found.clone());
        }
    }
    candidates.into_iter().next()
}

fn allowed_hls_url(raw: &str) -> bool {
    let Ok(u) = url::Url::parse(raw) else {
        return false;
    };
    if u.scheme() != "http" && u.scheme() != "https" {
        return false;
    }
    let Some(host) = u.host_str() else {
        return false;
    };
    let h = host.to_ascii_lowercase();
    h == "quark.cn" || h.ends_with(".quark.cn")
}

fn seg_proxy_url(base: &str, fid: &str, sig: &str, idx: usize, target_url: &str) -> String {
    let encoded: String = url::form_urlencoded::byte_serialize(target_url.as_bytes()).collect();
    format!(
        "{}/hls-r/{}/{}/{}.ts?u={}",
        base.trim_end_matches('/'),
        fid,
        sig,
        idx,
        encoded
    )
}

fn resolve_abs(base_url: &url::Url, rel: &str) -> Option<String> {
    let r = rel.trim();
    if r.is_empty() {
        return None;
    }
    if let Ok(u) = url::Url::parse(r) {
        if u.scheme() == "http" || u.scheme() == "https" {
            return Some(u.to_string());
        }
        return None;
    }
    base_url.join(r).ok().map(|u| u.to_string())
}

/// 改写 playlist：分片行与标签中的 URI="..."（如 AES key / init segment）都改成 QS 本地代理地址
pub fn rewrite_playlist(
    raw: &str,
    m3u8_url: &str,
    base: &str,
    fid: &str,
    sig: &str,
) -> Result<String, String> {
    let base_url = url::Url::parse(m3u8_url).map_err(|e| format!("m3u8 地址无效: {e}"))?;
    let mut out = String::with_capacity(raw.len() * 2);
    let mut item_idx: usize = 0;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('#') {
            if let Some(pos) = line.find("URI=\"") {
                let start = pos + 5;
                if let Some(end_rel) = line[start..].find('"') {
                    let end = start + end_rel;
                    let inner = &line[start..end];
                    if let Some(abs) = resolve_abs(&base_url, inner) {
                        item_idx += 1;
                        let proxy = seg_proxy_url(base, fid, sig, item_idx, &abs);
                        out.push_str(&line[..start]);
                        out.push_str(&proxy);
                        out.push_str(&line[end..]);
                        out.push('\n');
                        continue;
                    }
                }
            }
            out.push_str(line.trim_end());
            out.push('\n');
        } else {
            let abs = resolve_abs(&base_url, trimmed)
                .ok_or_else(|| format!("无法解析分片地址: {trimmed}"))?;
            item_idx += 1;
            out.push_str(&seg_proxy_url(base, fid, sig, item_idx, &abs));
            out.push('\n');
        }
    }
    Ok(out)
}

async fn fetch_playlist_body(
    state: &Arc<AppState>,
    fid: &str,
    sig: &str,
    base: &str,
    req_res: &str,
) -> Result<(String, String), String> {
    let want_res = if req_res.is_empty() {
        hls_resolution_env()
    } else {
        req_res.to_string()
    };
    let data = state
        .quark()
        .play_streams(fid, DEFAULT_RESOLUTIONS)
        .await
        .map_err(|e| format!("获取播放流列表失败: {e}"))?;
    let (res, m3u8_url) = pick_hls_candidate(&data, &want_res)
        .ok_or_else(|| "播放流接口未返回可用清晰度（可能仍在转码或文件非视频）".to_string())?;
    let resp = state
        .quark()
        .do_hls_cdn(Method::GET, &m3u8_url, None)
        .await
        .map_err(|e| format!("拉取 m3u8 失败: {e}"))?;
    let st = resp.status().as_u16();
    if st != 200 {
        return Err(format!("拉取 m3u8 返回 HTTP {st}"));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("读取 m3u8 内容失败: {e}"))?;
    let raw = String::from_utf8(bytes.to_vec()).map_err(|e| format!("m3u8 非 UTF-8: {e}"))?;
    let body = rewrite_playlist(&raw, &m3u8_url, base, fid, sig)?;
    Ok((body, res))
}

pub async fn serve_playlist(
    state: &Arc<AppState>,
    base: String,
    fid: &str,
    sig: &str,
    name: &str,
    ua: &str,
    is_head: bool,
) -> Response {
    let ck = state.quark().cookie();
    let req_res = std::env::var("QSTRM_HLS_RESOLUTION").unwrap_or_default();
    let ckey = cache_key(fid, &req_res, &ck);

    let cached: Option<String> = {
        let g = playlist_cache().lock().unwrap_or_else(|e| e.into_inner());
        g.get(&ckey)
            .filter(|e| e.at.elapsed() < PLAYLIST_TTL)
            .map(|e| e.body.clone())
    };

    let body = match cached {
        Some(b) => b,
        None => match fetch_playlist_body(state, fid, sig, &base, "").await {
            Ok((b, _res)) => {
                let mut g = playlist_cache().lock().unwrap_or_else(|e| e.into_inner());
                if g.len() > 256 {
                    g.retain(|_, e| e.at.elapsed() < PLAYLIST_TTL);
                    if g.len() > 256 {
                        g.clear();
                    }
                }
                g.insert(
                    ckey,
                    PlaylistCacheEntry {
                        body: b.clone(),
                        at: Instant::now(),
                    },
                );
                b
            }
            Err(msg) => return text_response(502, format!("{msg}\n")),
        },
    };

    if !is_head {
        let _ = state.begin_play(fid, name, "转码HLS", 200, 0, 0, false, ua);
    }
    let payload = if is_head {
        Body::empty()
    } else {
        Body::from(body)
    };
    Response::builder()
        .status(200)
        .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
        .header("cache-control", "no-store")
        .body(payload)
        .unwrap()
}

pub async fn handle_segment(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    let raw_path = req.uri().path().to_string();
    let rest = raw_path.strip_prefix("/hls-r/").unwrap_or("");
    // 形如 {fid}/{sig}/1.ts（末尾 .ts 为兼容 ffmpeg allowed_segment_extensions 的虚拟后缀，后端只取前两段）
    let mut parts = rest.split('/');
    let fid = percent_decode(parts.next().unwrap_or(""));
    let sig = percent_decode(parts.next().unwrap_or(""));
    if fid.is_empty() || sig.is_empty() || !state.valid_sig(&fid, &sig) {
        return text_response(403, "分片地址签名无效\n");
    }
    if state.quark().cookie().is_empty() {
        return text_response(503, "夸克账号尚未登录\n");
    }
    let target = req
        .uri()
        .query()
        .and_then(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .find(|(k, _)| k == "u")
                .map(|(_, v)| v.into_owned())
        })
        .unwrap_or_default();
    if target.is_empty() || !allowed_hls_url(&target) {
        return text_response(400, "非法的分片目标地址\n");
    }
    let range_hdr = req
        .headers()
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let method = req.method().clone();

    let resp = match state
        .quark()
        .do_hls_cdn(method.clone(), &target, Some(range_hdr))
        .await
    {
        Ok(r) => {
            let st = r.status().as_u16();
            if st == 403 || st == 410 || st == 412 {
                // auth_key 或 Cookie 状态可能过期：失效该 fid 缓存，下次拉 playlist 自动换新地址
                invalidate_playlist_cache(&fid);
            }
            r
        }
        Err(_) => return text_response(502, "拉取播放分片失败\n"),
    };
    let st = resp.status().as_u16();
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("video/mp2t")
        .to_string();
    let mut b = Response::builder()
        .status(st)
        .header(header::CONTENT_TYPE, ct)
        .header("cache-control", "no-store");
    for h in [
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
    ] {
        if let Some(v) = resp.headers().get(h.clone()).and_then(|v| v.to_str().ok()) {
            b = b.header(h, v);
        }
    }
    if method == Method::HEAD || st >= 400 {
        return b.body(Body::empty()).unwrap();
    }
    let s = futures_util::stream::unfold(resp, |mut resp| async move {
        loop {
            match resp.chunk().await {
                Ok(Some(bytes)) if bytes.is_empty() => continue,
                Ok(Some(bytes)) => return Some((Ok::<Bytes, std::io::Error>(bytes), resp)),
                Ok(None) => return None,
                Err(_) => return None,
            }
        }
    });
    b.body(Body::from_stream(s)).unwrap()
}

fn percent_decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s)
        .decode_utf8_lossy()
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_pick_hls_candidate_priority_and_skip_unfinished() {
        let data = json!({
            "video_list": [
                {"resolution": "low", "video_info": {"url": "https://a/low.m3u8", "finish": true}},
                {"resolution": "4k", "video_info": {"url": "https://a/4k.m3u8", "finish": false}},
                {"resolution": "super", "video_info": {"url": "https://a/super.m3u8", "finish": true}}
            ]
        });
        let (res, _) = pick_hls_candidate(&data, "").unwrap();
        assert_eq!(res, "super"); // 4k finish=false 跳过，4k 优先于 low，但 super 在 4k 后 low 前
        let data2 = json!({
            "video_list": [
                {"resolution": "low", "video_info": {"url": "https://a/low.m3u8"}},
                {"resolution": "4k", "video_info": {"url": "https://a/4k.m3u8", "finish": true}}
            ]
        });
        assert_eq!(pick_hls_candidate(&data2, "").unwrap().0, "4k");
        assert_eq!(pick_hls_candidate(&data2, "low").unwrap().0, "low");
        assert_eq!(pick_hls_candidate(&data2, "4k").unwrap().0, "4k");
    }

    #[test]
    fn test_rewrite_playlist_segments_and_key_uri() {
        let raw = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin?a=1&b=2\"\n#EXTINF:2.0,\nmedia-a.ts?token=xyz&p=1\n#EXTINF:2.0,\nhttps://video-play-h-zb.drive.quark.cn/abs.ts?k=2\n";
        let m3u8_url = "https://video-play-h-zb.drive.quark.cn/v/playlist.m3u8?auth_key=abc";
        let out =
            rewrite_playlist(raw, m3u8_url, "http://192.168.6.4:28090", "fid1", "sig1").unwrap();
        assert!(out.starts_with("#EXTM3U\n"));
        assert!(out.contains("#EXTINF:2.0,"));
        assert!(out.contains("http://192.168.6.4:28090/hls-r/fid1/sig1/2.ts?u="));
        assert!(out.contains(
            "https%3A%2F%2Fvideo-play-h-zb.drive.quark.cn%2Fv%2Fkey.bin%3Fa%3D1%26b%3D2"
        ));
        assert!(out.contains(
            "https%3A%2F%2Fvideo-play-h-zb.drive.quark.cn%2Fv%2Fmedia-a.ts%3Ftoken%3Dxyz%26p%3D1"
        ));
        assert!(out.contains("https%3A%2F%2Fvideo-play-h-zb.drive.quark.cn%2Fabs.ts%3Fk%3D2"));
        assert!(!out.contains("\nmedia-a.ts"));
    }

    #[test]
    fn test_allowed_hls_url_ssrf_guard() {
        assert!(allowed_hls_url(
            "https://video-play-h-zb.drive.quark.cn/a.ts?x=1"
        ));
        assert!(!allowed_hls_url("http://127.0.0.1:8080/internal"));
        assert!(!allowed_hls_url("https://quark.cn.evil.com/a.ts"));
        assert!(!allowed_hls_url("file:///etc/passwd"));
    }
}
