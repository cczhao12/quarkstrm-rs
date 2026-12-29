use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::OnceLock;

pub const STATUS_RENAME: &str = "rename";
pub const STATUS_SAME: &str = "same";
pub const STATUS_SKIP: &str = "skip";
pub const STATUS_CONFLICT: &str = "conflict";

const VIDEO_EXTS: &[&str] = &[
    ".mkv", ".mp4", ".avi", ".mov", ".wmv", ".flv", ".ts", ".m2ts", ".mts", ".rmvb", ".rm",
    ".webm", ".mpg", ".mpeg", ".m4v", ".vob", ".3gp", ".f4v", ".asf", ".divx", ".ogm", ".tp",
    ".trp",
];
pub fn extension(name: &str) -> &str {
    name.rfind('.').map(|i| &name[i..]).unwrap_or("")
}
pub fn is_video(name: &str) -> bool {
    VIDEO_EXTS.contains(&extension(name).to_ascii_lowercase().as_str())
}
fn base_name(name: &str) -> &str {
    name.rsplit(['/', '\\']).next().unwrap_or(name)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Item {
    pub fid: String,
    pub name: String,
    #[serde(default)]
    pub dir_fid: String,
    #[serde(default)]
    pub dir_name: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Options {
    pub series: String,
    pub season: i32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub fid: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub dir_fid: String,
    pub old_name: String,
    pub new_name: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub season: i32,
    #[serde(skip_serializing_if = "is_zero")]
    pub episode: i32,
    #[serde(skip_serializing_if = "is_zero")]
    pub episode_end: i32,
    pub status: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
}
fn is_zero(n: &i32) -> bool {
    *n == 0
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Plan {
    pub folder_name: String,
    pub series: String,
    pub season: i32,
    pub items: Vec<Entry>,
    pub renameable: usize,
    pub skipped: usize,
    pub conflicts: usize,
    pub unchanged: usize,
}

fn re(slot: &'static OnceLock<Regex>, p: &str) -> &'static Regex {
    slot.get_or_init(|| Regex::new(p).unwrap())
}
fn sxe() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(
        &R,
        r"(?i)(?:^|[^a-z0-9])s([0-9]{1,2})[ ._-]*e([0-9]{1,3})(?:[ ._-]*(?:e|-e|-|~)[ ._-]*([0-9]{1,3}))?",
    )
}
fn cn_ep() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(
        &R,
        r"第[ ]*([0-9零〇一二两三四五六七八九十百]+)[ ]*[集话話回期]",
    )
}
fn ep_re() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(
        &R,
        r"(?i)(?:^|[^a-z0-9])(?:ep|e)[ ._-]?([0-9]{1,3})(?:[ ._-]*(?:-|~|至)[ ._-]*(?:ep?)?[ ._-]*([0-9]{1,3}))?",
    )
}
fn bracket_num() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"[\[【（(][ ]*([0-9]{1,3})[ ]*[\]】）)]")
}
fn standalone() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"(?i)(?:^|[^0-9a-z])([0-9]{1,3})(?:$|[^0-9a-z])")
}
fn season_cn() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"第[ ]*([0-9零〇一二两三四五六七八九十百]+)[ ]*[季部]")
}
fn season_en() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(
        &R,
        r"(?i)(?:^|[^a-z0-9])season[ ._-]*([0-9]{1,2})(?:[^a-z0-9]|$)",
    )
}
fn season_s() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"(?i)(?:^|[^a-z0-9])s([0-9]{1,2})(?:[^a-z0-9]|$)")
}
fn bracket_title() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"[\[【（(][^\]】）)]*[\]】）)]")
}

fn parse_number(s: &str) -> Option<i32> {
    if let Ok(n) = s.parse() {
        return Some(n);
    }
    let mut total = 0;
    let mut cur = 0;
    let mut seen = false;
    for ch in s.chars() {
        match ch {
            '十' => {
                if cur == 0 {
                    cur = 1;
                }
                total += cur * 10;
                cur = 0;
                seen = true;
            }
            '百' => {
                if cur == 0 {
                    cur = 1;
                }
                total += cur * 100;
                cur = 0;
                seen = true;
            }
            '零' | '〇' => {
                cur = 0;
                seen = true;
            }
            '一' => {
                cur = cur * 10 + 1;
                seen = true;
            }
            '二' => {
                cur = cur * 10 + 2;
                seen = true;
            }
            '两' => {
                cur = cur * 10 + 2;
                seen = true;
            }
            '三' => {
                cur = cur * 10 + 3;
                seen = true;
            }
            '四' => {
                cur = cur * 10 + 4;
                seen = true;
            }
            '五' => {
                cur = cur * 10 + 5;
                seen = true;
            }
            '六' => {
                cur = cur * 10 + 6;
                seen = true;
            }
            '七' => {
                cur = cur * 10 + 7;
                seen = true;
            }
            '八' => {
                cur = cur * 10 + 8;
                seen = true;
            }
            '九' => {
                cur = cur * 10 + 9;
                seen = true;
            }
            _ => return None,
        }
    }
    if seen { Some(total + cur) } else { None }
}
fn is_tech_number(n: i32) -> bool {
    matches!(n, 264 | 265 | 480 | 540 | 576 | 720 | 1080 | 2160 | 4320)
}

struct EpInfo {
    season: i32,
    ep: i32,
    end: i32,
}
fn parse_episode(base: &str) -> Option<EpInfo> {
    if let Some(c) = sxe().captures(base) {
        let season = c[1].parse().unwrap_or(0);
        let ep = c[2].parse().unwrap_or(0);
        let end = c
            .get(3)
            .and_then(|m| m.as_str().parse::<i32>().ok())
            .filter(|e| *e > ep && *e <= ep + 30)
            .unwrap_or(0);
        return Some(EpInfo { season, ep, end });
    }
    if let Some(c) = cn_ep().captures(base) {
        if let Some(n) = parse_number(&c[1]).filter(|n| *n >= 0 && *n <= 999) {
            return Some(EpInfo {
                season: 0,
                ep: n,
                end: 0,
            });
        }
    }
    if let Some(c) = ep_re().captures(base) {
        let ep = c[1].parse().unwrap_or(0);
        let end = c
            .get(2)
            .and_then(|m| m.as_str().parse::<i32>().ok())
            .filter(|e| *e > ep && *e <= ep + 30)
            .unwrap_or(0);
        return Some(EpInfo { season: 0, ep, end });
    }
    let ms: Vec<_> = bracket_num().captures_iter(base).collect();
    for c in ms.into_iter().rev() {
        let n: i32 = c[1].parse().unwrap_or(0);
        if (0..=300).contains(&n) && !is_tech_number(n) {
            return Some(EpInfo {
                season: 0,
                ep: n,
                end: 0,
            });
        }
    }
    let mut scan = base.to_string();
    for pat in [
        r"[0-9]\.[0-9]",
        r"(?i)[0-9]{3,4}x[0-9]{3,4}",
        r"(?i)[0-9]{3,4}[pi]",
        r"(?i)[xh]\.?26[45]",
        r"(?i)v[0-9]{1,2}",
        r"(?i)[0-9]{1,3}[ ]*(?:fps|帧率?|hz)",
    ] {
        scan = Regex::new(pat)
            .unwrap()
            .replace_all(&scan, " ")
            .into_owned();
    }
    let ms: Vec<_> = standalone().captures_iter(&scan).collect();
    for c in ms.into_iter().rev() {
        let n: i32 = c[1].parse().unwrap_or(0);
        if (1..=300).contains(&n) && !is_tech_number(n) {
            return Some(EpInfo {
                season: 0,
                ep: n,
                end: 0,
            });
        }
    }
    None
}

fn season_from_name(name: &str) -> (String, i32) {
    let trim = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some(c) = season_cn().captures(name) {
        if let Some(n) = parse_number(&c[1]).filter(|n| *n > 0 && *n < 100) {
            let m = c.get(0).unwrap();
            return (
                trim(&format!("{} {}", &name[..m.start()], &name[m.end()..])),
                n,
            );
        }
    }
    if let Some(c) = season_en().captures(name) {
        if let Some(n) = c[1].parse::<i32>().ok().filter(|n| *n > 0) {
            let m = c.get(0).unwrap();
            return (
                trim(&format!("{} {}", &name[..m.start()], &name[m.end()..])),
                n,
            );
        }
    }
    if let Some(c) = season_s().captures(name) {
        if let Some(n) = c[1].parse::<i32>().ok().filter(|n| *n > 0) {
            let m = c.get(0).unwrap();
            return (
                trim(&format!("{} {}", &name[..m.start()], &name[m.end()..])),
                n,
            );
        }
    }
    (name.into(), 0)
}
fn is_cjk(c: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&c) || ('\u{3400}'..='\u{4dbf}').contains(&c)
}
fn is_noise_token(tok: &str) -> bool {
    let t = tok.trim().to_ascii_lowercase();
    if t.is_empty() {
        return false;
    }
    if Regex::new(r"^(19|20)[0-9]{2}$").unwrap().is_match(&t) {
        return true;
    }
    let pat = r"^(4k|8k|2160p|1080p|1080i|720p|576p|480p|hdr|hdr10|dv|dovi|web|webrip|web-dl|webdl|bluray|blu-ray|bdrip|brrip|hdtv|dvdrip|hdrip|uhd|remux|repack|proper|complete|internal|limited|edition|imax|x264|x265|h264|h265|hevc|avc|av1|aac|ac3|eac3|ddp|dts|dtshd|truehd|atmos|flac|opus|10bit|8bit|12bit|60fps|50fps|30fps|25fps|24fps|全集|完结|已完结|国语|粤语|国粤|中字|中文字幕|中英|中英双字|中英字幕|双语|双字|高码|高码率|未删减|未删减版|无删减|修复版|内封|内嵌|硬字幕|软字幕|杜比|杜比视界|臻彩|帧享|超清|高清|蓝光|标清|无水印|正式版|连载中|更新至.*|更至.*|全[0-9]+集|[0-9]+集全|hd|tc|ts)$";
    Regex::new(pat).unwrap().is_match(&t) || Regex::new(r"(?i)^(x26[45]|h26[45]|h[.]26[45]|web-?dl|webrip|bluray|bdrip|hdrip|hdtv|dvdrip|ddp|aac|ac3|eac3|dts|10bit|hevc)").unwrap().is_match(&t)
}

pub fn series_from_folder(folder: &str) -> (String, i32) {
    let orig = folder.trim();
    let s = bracket_title().replace_all(orig, " ");
    let (s, season) = season_from_name(&s);
    let tokens: Vec<&str> = s
        .split(|c: char| c.is_whitespace() || matches!(c, '.' | '_' | '-' | '–' | '—' | '·'))
        .filter(|t| !t.is_empty())
        .collect();
    let mut kept = Vec::new();
    for tok in tokens {
        if is_noise_token(tok) {
            break;
        }
        kept.push(tok);
    }
    let mut title = if kept.is_empty() {
        String::new()
    } else if kept.iter().all(|t| {
        let mut it = t.chars();
        it.next().is_some_and(is_cjk) && it.next().is_none()
    }) {
        kept.concat()
    } else {
        kept.join(" ")
    };
    title = title
        .trim_matches(|c: char| " -–—:：·,，《》".contains(c))
        .to_string();
    if title.is_empty() {
        title = bracket_title()
            .replace_all(orig, " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .trim_matches(|c: char| " -–—:：·,，《》".contains(c))
            .to_string();
    }
    if title.is_empty() {
        title = "未命名剧集".into();
    }
    (title, season)
}

pub fn parse_episode_full(name: &str) -> (i32, i32, i32, bool) {
    let b = base_name(name);
    let stem = if is_video(b) {
        &b[..b.len() - extension(b).len()]
    } else {
        b
    };
    match parse_episode(stem) {
        Some(i) => (i.season, i.ep, i.end, true),
        None => (0, 0, 0, false),
    }
}

pub fn parse_episode_pub(name: &str) -> (i32, i32, bool) {
    let (s, e, _, ok) = parse_episode_full(name);
    (s, e, ok)
}

/// 从目录名推断季号：支持 S01、Season 1、第1季、第一季、纯数字目录(1..=99)、Specials/Season 0(返回 Some(0))。
pub fn dir_season_number(name: &str) -> Option<i32> {
    let t = name.trim();
    if t.is_empty() {
        return None;
    }
    let low = t.to_ascii_lowercase();
    if low == "specials" || low == "special" || low == "sp" {
        return Some(0);
    }
    if Regex::new(r"(?i)^(?:s|season)[ ._-]*0{1,2}$")
        .unwrap()
        .is_match(t)
    {
        return Some(0);
    }
    if let Some(c) = Regex::new(r"^第\s*([0-9零〇一二两三四五六七八九十]+)\s*季$")
        .unwrap()
        .captures(t)
    {
        if let Some(n) = parse_number(&c[1]).filter(|n| *n >= 0 && *n < 100) {
            return Some(n);
        }
    }
    let (_, n) = season_from_name(t);
    if n > 0 {
        return Some(n);
    }
    if t.len() <= 2 && t.chars().all(|c| c.is_ascii_digit()) {
        if let Ok(v) = t.parse::<i32>() {
            if (1..=99).contains(&v) {
                return Some(v);
            }
        }
    }
    None
}
pub fn has_episode_marker(name: &str) -> bool {
    let b = base_name(name);
    let stem = if is_video(b) {
        &b[..b.len() - extension(b).len()]
    } else {
        b
    };
    sxe().is_match(stem) || cn_ep().is_match(stem) || ep_re().is_match(stem)
}
pub fn format_name(series: &str, season: i32, ep: i32, end: i32, ext: &str) -> String {
    let mut s = format!("{series}.S{season:02}E{ep:02}");
    if end > ep {
        s.push_str(&format!("-E{end:02}"));
    }
    s + ext
}

pub fn build_plan(folder_name: &str, items: Vec<Item>, opt: Options) -> Plan {
    let (folder_title, folder_season) = series_from_folder(folder_name);
    let series = if opt.series.trim().is_empty() {
        folder_title
    } else {
        opt.series.trim().to_string()
    };
    let mut default_season = if folder_season <= 0 { 1 } else { folder_season };
    if opt.season > 0 {
        default_season = opt.season;
    }
    let mut out = Vec::with_capacity(items.len());
    for it in items {
        let mut e = Entry {
            fid: it.fid,
            dir_fid: it.dir_fid,
            old_name: it.name.clone(),
            new_name: String::new(),
            season: 0,
            episode: 0,
            episode_end: 0,
            status: String::new(),
            reason: String::new(),
        };
        if !is_video(&it.name) {
            e.status = STATUS_SKIP.into();
            e.reason = "非视频文件".into();
            out.push(e);
            continue;
        }
        let ext = extension(&it.name);
        let base = &it.name[..it.name.len() - ext.len()];
        let Some(info) = parse_episode(base) else {
            e.status = STATUS_SKIP.into();
            e.reason = "未识别到集数".into();
            out.push(e);
            continue;
        };
        let mut season = season_from_name(base).1;
        if season <= 0 {
            season = info.season;
        }
        if season <= 0 && !it.dir_name.is_empty() && it.dir_name != folder_name {
            season = season_from_name(&it.dir_name).1;
        }
        if season <= 0 {
            season = default_season;
        }
        if season <= 0 || season > 99 {
            e.status = STATUS_SKIP.into();
            e.reason = "季数异常".into();
            out.push(e);
            continue;
        }
        e.season = season;
        e.episode = info.ep;
        e.episode_end = info.end;
        e.new_name = format_name(&series, season, info.ep, info.end, ext);
        if e.new_name == e.old_name {
            e.status = STATUS_SAME.into();
            e.reason = "已是目标名称".into();
        } else {
            e.status = STATUS_RENAME.into();
        }
        out.push(e);
    }
    let mut groups: HashMap<(String, String), Vec<usize>> = HashMap::new();
    for (i, e) in out.iter().enumerate() {
        if e.status == STATUS_RENAME || e.status == STATUS_SAME {
            groups
                .entry((e.dir_fid.clone(), e.new_name.to_lowercase()))
                .or_default()
                .push(i);
        }
    }
    for idxs in groups.into_values().filter(|v| v.len() > 1) {
        let has_same = idxs.iter().any(|i| out[*i].status == STATUS_SAME);
        for i in idxs {
            let e = &mut out[i];
            if has_same && e.status == STATUS_SAME {
                continue;
            }
            e.status = STATUS_CONFLICT.into();
            e.reason = if has_same {
                "目标名称已被同目录已有文件占用"
            } else {
                "多个文件对应同一集，请先手动处理重复文件"
            }
            .into();
        }
    }
    let mut plan = Plan {
        folder_name: folder_name.into(),
        series,
        season: default_season,
        items: out,
        renameable: 0,
        skipped: 0,
        conflicts: 0,
        unchanged: 0,
    };
    for e in &plan.items {
        match e.status.as_str() {
            STATUS_RENAME => plan.renameable += 1,
            STATUS_SKIP => plan.skipped += 1,
            STATUS_CONFLICT => plan.conflicts += 1,
            _ => plan.unchanged += 1,
        }
    }
    plan
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rename_examples() {
        assert_eq!(
            series_from_folder("庆余年 第二季 (2024) 4K"),
            ("庆余年".into(), 2)
        );
        assert_eq!(
            series_from_folder("Some.Show.S02.1080p.WEB-DL"),
            ("Some Show".into(), 2)
        );
        let p = build_plan(
            "庆余年 第二季 (2024) 4K",
            vec![Item {
                fid: "1".into(),
                name: "01.mp4".into(),
                ..Default::default()
            }],
            Options::default(),
        );
        assert_eq!(p.items[0].new_name, "庆余年.S02E01.mp4");
        assert_eq!(parse_episode_pub("Show.S01E01-E02.mkv"), (1, 1, true));
        assert_eq!(parse_episode_full("Show.S01E01-E02.mkv"), (1, 1, 2, true));
        assert!(has_episode_marker("第12集.mp4"));
        assert!(!has_episode_marker("Movie.2024.1080p.mkv"));
    }

    #[test]
    fn dir_season_variants() {
        assert_eq!(dir_season_number("S01"), Some(1));
        assert_eq!(dir_season_number("Season 2"), Some(2));
        assert_eq!(dir_season_number("第一季"), Some(1));
        assert_eq!(dir_season_number("第12季"), Some(12));
        assert_eq!(dir_season_number("Specials"), Some(0));
        assert_eq!(dir_season_number("Season 0"), Some(0));
        assert_eq!(dir_season_number("01"), Some(1));
        assert_eq!(dir_season_number("2024"), None);
        assert_eq!(dir_season_number("花絮"), None);
    }
}
