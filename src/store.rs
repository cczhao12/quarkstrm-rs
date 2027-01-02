use aes_gcm::{Aes256Gcm, KeyInit, Nonce, aead::Aead};
use anyhow::{Context, Result, anyhow};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
pub fn random_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    rand::rngs::OsRng.fill_bytes(&mut b);
    hex::encode(b)
}

fn is_empty_str(s: &str) -> bool {
    s.is_empty()
}
fn is_zero(i: &i64) -> bool {
    *i == 0
}
fn is_zero_usize(i: &usize) -> bool {
    *i == 0
}
fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ScanSummary {
    #[serde(default)]
    pub at: i64,
    #[serde(default)]
    pub added: usize,
    #[serde(default)]
    pub updated: usize,
    #[serde(default)]
    pub removed: usize,
    #[serde(default)]
    pub unchanged: usize,
    #[serde(default)]
    pub total: usize,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub warning: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub error: String,
    #[serde(default)]
    pub duration_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TrailItem {
    #[serde(default)]
    pub fid: String,
    #[serde(default)]
    pub name: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Library {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub remote_fid: String,
    #[serde(default)]
    pub remote_path: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trail: Vec<TrailItem>,
    #[serde(default)]
    pub local_subdir: String,
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub file_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_scan: Option<ScanSummary>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct AccountInfo {
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub nickname: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub avatar: String,
    #[serde(default)]
    pub ok: bool,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub error: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub checked_at: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FileSortPref {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub stream_key: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub strm_dir: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub cookie_enc: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub public_base_url: String,
    #[serde(default)]
    pub play_mode: String,
    #[serde(default = "default_scan_interval")]
    pub scan_interval_min: i64,
    #[serde(default)]
    pub libraries: Vec<Library>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<AccountInfo>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrape_enabled: bool,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub scrape_api_key: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub scrape_proxy: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub jellyfin_url: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub jellyfin_api_key: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub jellyfin_notify: bool,
    // ---- 界面偏好（统一存在 NAS 端，所有设备的浏览器共用同一套）----
    #[serde(default, skip_serializing_if = "is_false")]
    pub scrape_force: bool,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub file_sorts: HashMap<String, FileSortPref>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scrape_colw: Vec<u32>,
}
fn default_scan_interval() -> i64 {
    30
}
impl Default for Config {
    fn default() -> Self {
        Self {
            stream_key: String::new(),
            strm_dir: String::new(),
            cookie_enc: String::new(),
            public_base_url: String::new(),
            play_mode: "proxy".into(),
            scan_interval_min: 30,
            libraries: vec![],
            account: None,
            scrape_enabled: false,
            scrape_api_key: String::new(),
            scrape_proxy: String::new(),
            jellyfin_url: String::new(),
            jellyfin_api_key: String::new(),
            jellyfin_notify: false,
            scrape_force: false,
            file_sorts: HashMap::new(),
            scrape_colw: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ScrapeRecord {
    pub key: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub query: String,
    #[serde(default)]
    pub manual_id: i64,
    #[serde(default)]
    pub matched_id: i64,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub title: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub year: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub diag: String,
    #[serde(default)]
    pub updated_at: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ManifestEntry {
    pub fid: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub size: i64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub updated_at: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct PlayRecord {
    pub fid: String,
    pub name: String,
    pub mode: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub ua: String,
    pub at: i64,
    pub status: u16,
    #[serde(default, skip_serializing_if = "is_false")]
    pub completed: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct State {
    #[serde(default)]
    pub manifests: HashMap<String, HashMap<String, ManifestEntry>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plays: Vec<PlayRecord>,
    #[serde(default)]
    pub scrapes: HashMap<String, ScrapeRecord>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RenameItem {
    pub fid: String,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub dir_fid: String,
    pub old_name: String,
    pub new_name: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "is_empty_str")]
    pub message: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RenameBatch {
    pub id: String,
    pub at: i64,
    pub folder_fid: String,
    pub folder_path: String,
    pub series: String,
    pub items: Vec<RenameItem>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub undone: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub undone_at: i64,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub undo_ok: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub undo_fail: usize,
}

struct Inner {
    data_dir: PathBuf,
    strm_dir: PathBuf,
    key: Vec<u8>,
    cfg: Config,
    state: State,
    renames: Vec<RenameBatch>,
    cfg_path: PathBuf,
    state_path: PathBuf,
    rename_path: PathBuf,
}

#[derive(Clone)]
pub struct Store {
    inner: Arc<Mutex<Inner>>,
}

impl Store {
    pub fn open(data_dir: impl AsRef<Path>, strm_dir: impl AsRef<Path>) -> Result<Self> {
        let data_dir = data_dir.as_ref().to_path_buf();
        let mut current_strm = strm_dir.as_ref().to_path_buf();
        fs::create_dir_all(&data_dir)?;
        fs::create_dir_all(&current_strm)?;
        let key_path = data_dir.join("secret.key");
        let key = match fs::read(&key_path) {
            Ok(b) if b.len() == 32 => b,
            _ => {
                let mut b = vec![0u8; 32];
                rand::rngs::OsRng.fill_bytes(&mut b);
                write_private(&key_path, &b)?;
                b
            }
        };
        let cfg_path = data_dir.join("config.json");
        let state_path = data_dir.join("state.json");
        let rename_path = data_dir.join("renames.json");
        let mut cfg: Config = read_json_opt(&cfg_path)?.unwrap_or_default();
        if cfg.play_mode.is_empty() {
            cfg.play_mode = "proxy".into();
        }
        if !cfg.strm_dir.trim().is_empty() && fs::create_dir_all(cfg.strm_dir.trim()).is_ok() {
            current_strm = PathBuf::from(cfg.strm_dir.trim());
        }
        let state: State = read_json_opt(&state_path)?.unwrap_or_default();
        let renames: Vec<RenameBatch> = read_json_opt(&rename_path)?.unwrap_or_default();
        Ok(Self {
            inner: Arc::new(Mutex::new(Inner {
                data_dir,
                strm_dir: current_strm,
                key,
                cfg,
                state,
                renames,
                cfg_path,
                state_path,
                rename_path,
            })),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn data_dir(&self) -> PathBuf {
        self.lock().data_dir.clone()
    }
    pub fn strm_dir(&self) -> PathBuf {
        self.lock().strm_dir.clone()
    }

    pub fn set_strm_dir(&self, dir: &str) -> Result<()> {
        let d = dir.trim();
        if d.is_empty() {
            return Err(anyhow!("STRM 目录不能为空"));
        }
        let p = PathBuf::from(d);
        if !p.is_absolute() {
            return Err(anyhow!("请填写绝对路径，例如 /vol1/1000/media/strm"));
        }
        fs::create_dir_all(&p).with_context(|| format!("无法创建目录 {}", p.display()))?;
        let test = p.join(format!(".qstrm-write-test-{}", random_hex(4)));
        fs::write(&test, b"ok").with_context(|| format!("目录不可写 {}", p.display()))?;
        let _ = fs::remove_file(test);
        let mut g = self.lock();
        let clean = clean_abs(&p);
        let changed = clean_abs(&g.strm_dir) != clean;
        let old_cfg = g.cfg.clone();
        let old_dir = g.strm_dir.clone();
        g.cfg.strm_dir = clean.to_string_lossy().into_owned();
        if changed {
            g.strm_dir = clean;
        }
        if let Err(e) = write_json(&g.cfg_path, &g.cfg) {
            g.cfg = old_cfg;
            g.strm_dir = old_dir;
            return Err(e);
        }
        Ok(())
    }

    pub fn config(&self) -> Config {
        self.lock().cfg.clone()
    }
    pub fn update<F>(&self, f: F) -> Result<()>
    where
        F: FnOnce(&mut Config) -> Result<()>,
    {
        let mut g = self.lock();
        let mut next = g.cfg.clone();
        f(&mut next)?;
        if next.play_mode.is_empty() {
            next.play_mode = "proxy".into();
        }
        write_json(&g.cfg_path, &next).context("保存配置失败")?;
        g.cfg = next;
        Ok(())
    }

    pub fn encrypt(&self, plain: &str) -> Result<String> {
        if plain.is_empty() {
            return Ok(String::new());
        }
        let g = self.lock();
        let cipher = Aes256Gcm::new_from_slice(&g.key)?;
        let mut nonce = [0u8; 12];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        let ct = cipher
            .encrypt(Nonce::from_slice(&nonce), plain.as_bytes())
            .map_err(|_| anyhow!("加密失败"))?;
        let mut out = nonce.to_vec();
        out.extend(ct);
        Ok(B64.encode(out))
    }

    pub fn decrypt(&self, encoded: &str) -> Result<String> {
        if encoded.is_empty() {
            return Ok(String::new());
        }
        let raw = B64.decode(encoded)?;
        if raw.len() < 13 {
            return Err(anyhow!("密文长度异常"));
        }
        let g = self.lock();
        let cipher = Aes256Gcm::new_from_slice(&g.key)?;
        let pt = cipher
            .decrypt(Nonce::from_slice(&raw[..12]), &raw[12..])
            .map_err(|_| anyhow!("解密失败"))?;
        Ok(String::from_utf8(pt)?)
    }

    pub fn manifest(&self, lib_id: &str) -> HashMap<String, ManifestEntry> {
        self.lock()
            .state
            .manifests
            .get(lib_id)
            .cloned()
            .unwrap_or_default()
    }
    pub fn set_manifest(&self, lib_id: &str, m: HashMap<String, ManifestEntry>) -> Result<()> {
        let mut g = self.lock();
        g.state.manifests.insert(lib_id.into(), m);
        write_json(&g.state_path, &g.state)
    }
    pub fn drop_manifest(&self, lib_id: &str) -> Result<()> {
        let mut g = self.lock();
        g.state.manifests.remove(lib_id);
        write_json(&g.state_path, &g.state)
    }

    pub fn add_play(&self, rec: PlayRecord) {
        let mut g = self.lock();
        g.state.plays.insert(0, rec);
        g.state.plays.truncate(30);
        let _ = write_json(&g.state_path, &g.state);
    }
    pub fn mark_play_completed(&self, fid: &str, at: i64) {
        let mut g = self.lock();
        if let Some(p) = g
            .state
            .plays
            .iter_mut()
            .find(|p| p.fid == fid && p.at == at)
        {
            p.completed = true;
            let _ = write_json(&g.state_path, &g.state);
        }
    }
    pub fn plays(&self) -> Vec<PlayRecord> {
        self.lock().state.plays.clone()
    }
    pub fn clear_plays(&self) -> Result<usize> {
        let mut g = self.lock();
        let n = g.state.plays.len();
        if n > 0 {
            g.state.plays.clear();
            write_json(&g.state_path, &g.state)?;
        }
        Ok(n)
    }

    pub fn scrapes(&self) -> HashMap<String, ScrapeRecord> {
        self.lock().state.scrapes.clone()
    }
    pub fn get_scrape(&self, key: &str) -> Option<ScrapeRecord> {
        self.lock().state.scrapes.get(key).cloned()
    }
    pub fn put_scrape(&self, rec: ScrapeRecord) -> Result<()> {
        let mut g = self.lock();
        g.state.scrapes.insert(rec.key.clone(), rec);
        write_json(&g.state_path, &g.state)
    }
    pub fn delete_scrape(&self, key: &str) -> Result<()> {
        let mut g = self.lock();
        g.state.scrapes.remove(key);
        write_json(&g.state_path, &g.state)
    }
    pub fn clear_scrapes(&self) -> Result<usize> {
        let mut g = self.lock();
        let n = g.state.scrapes.len();
        g.state.scrapes.clear();
        if n > 0 {
            write_json(&g.state_path, &g.state)?;
        }
        Ok(n)
    }

    pub fn renames(&self) -> Vec<RenameBatch> {
        self.lock().renames.clone()
    }
    pub fn clear_renames(&self) -> Result<usize> {
        let mut g = self.lock();
        let n = g.renames.len();
        g.renames.clear();
        write_json(&g.rename_path, &g.renames)?;
        Ok(n)
    }
    pub fn add_rename_batch(&self, b: RenameBatch) -> Result<()> {
        let mut g = self.lock();
        g.renames.insert(0, b);
        g.renames.truncate(50);
        write_json(&g.rename_path, &g.renames)
    }
    pub fn update_rename_batch<F>(&self, id: &str, f: F) -> Result<()>
    where
        F: FnOnce(&mut RenameBatch),
    {
        let mut g = self.lock();
        let b = g
            .renames
            .iter_mut()
            .find(|b| b.id == id)
            .ok_or_else(|| anyhow!("未找到该重命名记录"))?;
        f(b);
        write_json(&g.rename_path, &g.renames)
    }
}

fn clean_abs(p: &Path) -> PathBuf {
    p.components().collect()
}
fn read_json_opt<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match fs::read_to_string(path) {
        Ok(s) if s.trim().is_empty() => Ok(None),
        Ok(s) => Ok(Some(serde_json::from_str(&s)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
fn write_json<T: Serialize>(path: &Path, v: &T) -> Result<()> {
    let b = serde_json::to_vec_pretty(v)?;
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    write_private(&tmp, &b)?;
    if let Err(e) = fs::rename(&tmp, path) {
        if cfg!(windows) {
            let _ = fs::remove_file(path);
            fs::rename(&tmp, path)?;
        } else {
            return Err(e.into());
        }
    }
    Ok(())
}
fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    fs::write(path, data)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn aes_gcm_compatible_roundtrip_and_persistence() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(d.path().join("data"), d.path().join("strm")).unwrap();
        let enc = s.encrypt("k=v; a=b").unwrap();
        assert_eq!(s.decrypt(&enc).unwrap(), "k=v; a=b");
        s.update(|c| {
            c.public_base_url = "http://nas:28090".into();
            Ok(())
        })
        .unwrap();
        let s2 = Store::open(d.path().join("data"), d.path().join("strm")).unwrap();
        assert_eq!(s2.config().public_base_url, "http://nas:28090");
        assert_eq!(s2.decrypt(&enc).unwrap(), "k=v; a=b");
    }
}
