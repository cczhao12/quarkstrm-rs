use crate::quark::QFile;
use crate::rename::is_video;
use crate::store::{Library, ManifestEntry, ScanSummary, Store};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Instant;

pub trait Lister: Send + Sync {
    fn list<'a>(
        &'a self,
        fid: &'a str,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<Vec<QFile>>> + Send + 'a>>;
}

const MAX_DIRS: usize = 5000;
const MAX_FILES: usize = 200_000;

pub fn is_invalid_name_char(c: char) -> bool {
    (c as u32) < 32 || matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
}
pub fn sanitize_segment(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| if is_invalid_name_char(c) { '_' } else { c })
        .collect();
    let s = s.trim().trim_end_matches(['.', ' ']).to_string();
    if s.is_empty() || s == "." || s == ".." {
        return "_".into();
    }
    s.chars().take(120).collect()
}
pub fn subtree_rel(local_subdir: &str, sub_name: &str) -> String {
    let mut segs = vec![sanitize_segment(local_subdir)];
    for seg in sub_name.split('/') {
        if !seg.is_empty() && seg != "." {
            segs.push(sanitize_segment(seg));
        }
    }
    segs.join("/")
}

pub fn safe_join(root_dir: &Path, rel: &str) -> Option<PathBuf> {
    let norm = rel.replace('\\', "/");
    let mut parts: Vec<&str> = Vec::new();
    for p in norm.split('/') {
        match p {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            x => parts.push(x),
        }
    }
    let clean = parts.join("/");
    if clean.is_empty() || clean == "." || clean.starts_with("..") {
        return None;
    }
    let root_clean = root_dir.components().collect::<PathBuf>();
    let abs = root_clean.join(&clean);
    if !abs.starts_with(&root_clean) {
        return None;
    }
    Some(abs)
}

pub async fn sync_library<L: Lister + ?Sized, F: Fn(&str, &str) -> String>(
    lister: &L,
    st: &Store,
    lib: &Library,
    force: bool,
    build_url: F,
) -> ScanSummary {
    sync_range(
        lister,
        st,
        lib,
        &lib.remote_fid,
        "",
        false,
        force,
        &build_url,
    )
    .await
}
pub async fn sync_subtree<L: Lister + ?Sized, F: Fn(&str, &str) -> String>(
    lister: &L,
    st: &Store,
    lib: &Library,
    sub_fid: &str,
    sub_name: &str,
    force: bool,
    build_url: F,
) -> ScanSummary {
    sync_range(lister, st, lib, sub_fid, sub_name, true, force, &build_url).await
}

#[allow(clippy::too_many_arguments)]
async fn sync_range<L: Lister + ?Sized, F: Fn(&str, &str) -> String>(
    lister: &L,
    st: &Store,
    lib: &Library,
    start_fid: &str,
    start_rel: &str,
    subtree: bool,
    force: bool,
    build_url: &F,
) -> ScanSummary {
    let t0 = Instant::now();
    let sub = sanitize_segment(&lib.local_subdir);
    let strm_root = st.strm_dir();
    let lib_dir = strm_root.join(&sub);
    let mut queue = VecDeque::from([(start_fid.to_string(), start_rel.to_string())]);
    let mut seen = HashSet::new();
    let mut new_manifest: HashMap<String, ManifestEntry> = HashMap::new();
    let (mut dir_count, mut file_count) = (0usize, 0usize);
    let mut warnings: Vec<String> = Vec::new();
    let mut sum = ScanSummary::default();

    while let Some((fid, rel)) = queue.pop_front() {
        if !seen.insert(fid.clone()) {
            continue;
        }
        let entries = match lister.list(&fid).await {
            Ok(e) => e,
            Err(e) => {
                if fid == start_fid {
                    sum.error = format!("读取夸克目录失败: {e}");
                    sum.at = chrono::Utc::now().timestamp_millis();
                    sum.duration_ms = t0.elapsed().as_millis() as i64;
                    return sum;
                }
                warnings.push(format!("跳过子目录（读取失败）: {e}"));
                continue;
            }
        };
        for f in entries {
            let name = f.file_name.as_str();
            if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
                continue;
            }
            if f.is_dir() {
                dir_count += 1;
                if dir_count > MAX_DIRS {
                    warnings.push(format!("目录数超过上限 {MAX_DIRS}，已停止展开"));
                    queue.clear();
                    break;
                }
                let next_rel = if rel.is_empty() {
                    sanitize_raw_rel(name)
                } else {
                    format!("{rel}/{name}")
                };
                queue.push_back((f.fid, next_rel));
            } else if f.file {
                if !is_video(name) {
                    continue;
                }
                file_count += 1;
                if file_count > MAX_FILES {
                    sum.error = format!("视频文件数超过上限 {MAX_FILES}，已中止");
                    return finish_time(sum, t0);
                }
                let ext = crate::rename::extension(name);
                let stem = &name[..name.len() - ext.len()];
                let mut segs = vec![sub.clone()];
                if !rel.is_empty() && rel != "." {
                    for s in rel.split('/') {
                        segs.push(sanitize_segment(s));
                    }
                }
                segs.push(format!("{}.strm", sanitize_segment(stem)));
                let out_rel = segs.join("/");
                new_manifest.entry(out_rel).or_insert(ManifestEntry {
                    fid: f.fid,
                    name: name.to_string(),
                    size: f.size,
                    updated_at: f.updated_at,
                });
            }
        }
    }

    for (rel, ent) in &new_manifest {
        let Some(abs) = safe_join(&strm_root, rel) else {
            warnings.push(format!("非法路径已跳过: {rel}"));
            continue;
        };
        let content = format!("{}\n", build_url(&ent.fid, &ent.name));
        let old = fs::read(&abs).ok();
        let existed = old.is_some();
        if old.as_deref() == Some(content.as_bytes()) {
            sum.unchanged += 1;
            continue;
        }
        if let Some(parent) = abs.parent() {
            if let Err(e) = fs::create_dir_all(parent) {
                warnings.push(format!("创建目录失败: {e}"));
                continue;
            }
        }
        if let Err(e) = fs::write(&abs, content.as_bytes()) {
            warnings.push(format!("写入 .strm 失败: {e}"));
            continue;
        }
        if existed {
            sum.updated += 1;
        } else {
            sum.added += 1;
        }
    }

    let old_manifest = st.manifest(&lib.id);
    let prefix = if subtree {
        format!("{}/", subtree_rel(&lib.local_subdir, start_rel))
    } else {
        String::new()
    };
    let scoped_old: HashMap<_, _> = old_manifest
        .iter()
        .filter(|(k, _)| !subtree || k.starts_with(&prefix))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let stale: Vec<String> = scoped_old
        .keys()
        .filter(|k| !new_manifest.contains_key(*k))
        .cloned()
        .collect();
    if !stale.is_empty() {
        if !force && stale.len() > 20 && stale.len() * 10 > scoped_old.len() * 3 {
            warnings.push(format!(
                "检测到 {}/{} 个文件将消失，已触发批量删除保护，本次未清理（确认无误后可强制生成）",
                stale.len(),
                scoped_old.len()
            ));
            for r in stale {
                if let Some(e) = old_manifest.get(&r) {
                    new_manifest.insert(r, e.clone());
                }
            }
        } else {
            for r in stale {
                if let Some(abs) = safe_join(&strm_root, &r) {
                    match fs::remove_file(&abs) {
                        Ok(()) => {
                            sum.removed += 1;
                            prune_empty_dirs(abs.parent(), &lib_dir);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => sum.removed += 1,
                        Err(e) => {
                            warnings.push(format!("删除 .strm 失败: {e}"));
                            if let Some(old) = old_manifest.get(&r) {
                                new_manifest.insert(r, old.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    if subtree {
        let mut merged: HashMap<_, _> = old_manifest
            .into_iter()
            .filter(|(k, _)| !k.starts_with(&prefix))
            .collect();
        merged.extend(new_manifest);
        new_manifest = merged;
    }
    sum.total = file_count;
    if !warnings.is_empty() {
        if warnings.len() > 5 {
            let n = warnings.len();
            warnings.truncate(5);
            warnings.push(format!("…等共 {n} 条提醒"));
        }
        sum.warning = warnings.join("；");
    }
    if let Err(e) = st.set_manifest(&lib.id, new_manifest) {
        sum.warning = format!("{}；保存清单失败: {}", sum.warning, e)
            .trim_start_matches('；')
            .to_string();
    }
    finish_time(sum, t0)
}

fn sanitize_raw_rel(name: &str) -> String {
    name.to_string()
}
fn finish_time(mut sum: ScanSummary, t0: Instant) -> ScanSummary {
    sum.at = chrono::Utc::now().timestamp_millis();
    sum.duration_ms = t0.elapsed().as_millis() as i64;
    sum
}
fn prune_empty_dirs(mut dir: Option<&Path>, lib_dir: &Path) {
    while let Some(d) = dir {
        if d == lib_dir || !d.starts_with(lib_dir) {
            break;
        }
        if fs::remove_dir(d).is_err() {
            break;
        }
        dir = d.parent();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sanitize_and_safe_join() {
        assert_eq!(sanitize_segment("a<b>:c."), "a_b__c");
        assert_eq!(
            safe_join(Path::new("D:/strm"), "../../evil").unwrap(),
            Path::new("D:/strm").join("evil")
        );
        assert!(safe_join(Path::new("D:/strm"), "..evil").is_none());
    }

    struct MockL {
        m: std::sync::Mutex<HashMap<String, Vec<QFile>>>,
    }
    impl Lister for MockL {
        fn list<'a>(
            &'a self,
            fid: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = anyhow::Result<Vec<QFile>>> + Send + 'a>,
        > {
            Box::pin(
                async move { Ok(self.m.lock().unwrap().get(fid).cloned().unwrap_or_default()) },
            )
        }
    }
    #[tokio::test]
    async fn sync_idempotency_and_delete_protection() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Store::open(tmp.path().join("data"), tmp.path().join("strm")).unwrap();
        let lib = Library {
            id: "L1".into(),
            name: "剧".into(),
            remote_fid: "root".into(),
            local_subdir: "剧".into(),
            enabled: true,
            ..Default::default()
        };
        let files: Vec<QFile> = (0..30)
            .map(|i| QFile {
                fid: format!("f{i}"),
                file_name: format!("第{i:02}集.mp4"),
                file: true,
                size: 100,
                ..Default::default()
            })
            .collect();
        let ml = MockL {
            m: std::sync::Mutex::new(HashMap::from([("root".into(), files)])),
        };
        let s1 = sync_library(&ml, &st, &lib, false, |fid, _| format!("http://x/s/{fid}")).await;
        assert_eq!((s1.added, s1.total), (30, 30));
        let s2 = sync_library(&ml, &st, &lib, false, |fid, _| format!("http://x/s/{fid}")).await;
        assert_eq!(s2.unchanged, 30);
        ml.m.lock().unwrap().insert("root".into(), Vec::new());
        let s3 = sync_library(&ml, &st, &lib, false, |fid, _| format!("http://x/s/{fid}")).await;
        assert_eq!(s3.removed, 0);
        assert!(s3.warning.contains("批量删除保护"));
        assert_eq!(st.manifest("L1").len(), 30);
        let s4 = sync_library(&ml, &st, &lib, true, |fid, _| format!("http://x/s/{fid}")).await;
        assert_eq!(s4.removed, 30);
        assert!(st.manifest("L1").is_empty());
        assert!(
            safe_join(Path::new("D:/strm"), "a/b.strm")
                .unwrap()
                .ends_with("a/b.strm")
        );
    }
}
