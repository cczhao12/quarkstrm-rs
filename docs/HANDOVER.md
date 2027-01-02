# QuarkStrm Rust 重写交接说明

## 1. 目标与边界

- 源仓库：原 Go 仓库 `cczhao12/quarkstrm`（公开远端已不可见，旧 Go 版代码/交接书已按用户要求清理，本仓库独立维护）。
- 目标仓库：`https://github.com/cczhao12/quarkstrm-rs`。
- 版本号：Cargo 包版本 `0.2.0`（v0.1.36 调整网盘列表列显示规则；v0.1.37 按 Jellyfin 官方规范重构刮削 NFO、本地图片引用、覆盖合并与刮削目标展开；v0.1.38 新增二级目录「文件数」非阻塞渐进加载与夸克风控限流优化；v0.1.39 重构服务端代理拉流为默认 **3 路真并发预取 + 有序流式下发**并修复慢速看门狗/计时背压混入/长会话不换直链问题；v0.1.40 新增 `play_mode="hls"` 转码 HLS 模式绕过 `/file/download` 下载限速；v0.1.41 分片代理 URL 补 `.ts` 虚拟后缀修复 ffmpeg `allowed_segment_extensions` 白名单拦截（`/hls-r/{fid}/{*rest}` 忽略尾部 `.ts`），NAS 直接更新到 `0.1.41` / `latest` 即可一次拿到全部改动；v0.1.42 设置页「播放方式」改 3 段式分段选择器 `.seg-group/.seg-item/.seg-desc`（PLAY_MODES 定义在 app.js pageSettings 前），刮削页/网盘二级目录去掉「重新刮削」只留「刮削」，刮削页右上角新增 `.check-chip` 勾选项「覆盖已有元数据（重新刮削）」（`state.scrape.force`，localStorage `qs.scrape.force`，勾选时 `/api/scrape/run`、`/refresh`、`/folder`、`/folders` 传 `force:true`，`/match` 恒 force）；修复 Jellyfin 设置保存：`jellyfin_clear_key` 同时置 `jellyfin_notify=false`、`ensure_scheme` 对 `jellyfin_url`/`public_base_url` 缺 `http://` 自动补全、`saveScrapeSettings`/`clearScrapeKey`/`clearJellyfinKey` 只回填各自字段不重置未保存编辑、`reloadConfig` 仅在非设置页时 `syncSettingsFromConfig()`、`saveSettings` 以 DOM 选中的 `play_mode` 为准）；v0.2.0 图标重做（折角文档+播放三角+星芒，assets/logo.svg、logo.png、app.js logoSvg、index.html favicon 四处同步）、侧栏去掉「网盘」入口（`VIEWS` 仍含 `files`，无 `state.files.libCtx` 时 `applyRoute` 重定向到 `#/libraries`，`enterLibraryFolder` 以 `[{fid:lib.remote_fid,name:lib.name,path:lib.remote_path}]` 为栈根、面包屑不出库根，`ownerLibrary` 循环改为含索引 0，`filesPathOf` 用 `stack[0].path` 拼夸克绝对路径）、目录页「刷新」移入 `.files-card` 顶部行最右、媒体库页去掉详细布局/全部生成STRM/每行生成STRM（删除 `libsCompactPref`/`scanAll`/`toggle-lib-layout`/`scan-lib` 按钮，添加媒体库按钮放到标题旁）、设置页多设备一致性（进入设置页 `loadSettingsFresh()` 重新 GET `/api/config` 回填；`state.settings.snap` 快照 + `saveSettings`/`saveScrapeSettings` 只提交改动字段；`/api/*` 响应 `cache-control: no-store`；密钥框 `autocomplete=new-password`）。二进制版本优先级：编译期环境变量 `QSTRM_VERSION` > `CARGO_PKG_VERSION`。
- 行为对齐与定向需求并行：UI 与明确业务规则按用户拍板执行并同步文档。
- **发包边界（当前仅 Docker）**：只构建并发布 Docker 镜像 `ghcr.io/cczhao12/quarkstrm-rs:{latest,<version>}`，不再发布 Linux/Windows 独立二进制包，不打 `v*` 正式 tag、不发 GitHub Release。
  - 触发方式：修改 `.github/workflows/docker-only.yml`（含默认 `version`）后 push 到 `main` 自动触发；或 Actions 手动 `workflow_dispatch` 指定 `version`。
  - `docker-only.yml` 开头 Python 步骤会自动取消 `build.yml` 所有 in_progress / queued run（因此每次发版必须同步改 `docker-only.yml` 里的版本号，让本次 push 触发 `docker-only`）；构建 `linux/amd64` 推 `:latest` 与 `:<version>`；结尾匿名拉取 `latest` 与 `version` 的 GHCR manifest 并把结果写入 `DOCKER_REPORT.json` 强推到 `docker-report` 分支。
  - 验收发版不能只看 Actions 绿勾，需核对 `docker-report` 分支 `DOCKER_REPORT.json`：`docker_build_outcome == "success"`、`tags.latest.http == 200`、`tags.<version>.http == 200`。

## 2. 技术栈

- 运行时：Tokio（full）。
- HTTP：axum 0.8（集中 `Router` + `/api/{*path}` 分发到 `server::api::dispatch`）。
- HTTP 客户端：reqwest 0.12，`default-features = false` + `rustls-tls` + `stream/json/cookies/socks`。
- XML：xmltree 0.11。⚠️ **重要坑点**：`xmltree::Element::parse` 底层（xml-rs 默认配置）允许同一文档出现多个顶层元素，不报错而是返回第一个顶层元素——对早期无根 NFO（`<title>..</title><plot>..</plot>`）会返回 `<title>` 根。因此项目内统一使用 `scrape::nfo::parse_nfo_root(bytes)`（遍历 `Element::parse_all`，要求恰好 1 个顶层元素节点），禁止直接用 `Element::parse` 判定 NFO 合法性。
- 持久化与加密：serde / serde_json、AES-256-GCM、HMAC-SHA256、subtle 常量时间比较。
- 参数解析：clap（`src/main.rs::normalized_args` 将 `-port`、`-data`、`-strm` 单横线参数转成 `--`）。
- 前端：无 npm 构建；`web/` 内 4 个文件（`index.html`、`app.js`、`style.css`、`vendor/qrcode.js`）通过 `include_bytes!` 内嵌（v0.1.36 改了 `app.js` 网盘列表列：`sortedFilesEntries` 支持 `file_count` 排序，`pageFiles` 按 `hasDirectVideo` 切换「大小」/「文件数」列；v0.1.38 在 `app.js` 实现非阻塞文件数补齐：`loadFiles(fid, refreshCounts)` 带 `reqSeq` 防旧响应覆盖新目录、`countToken` 作废上一目录补数循环；首屏渲染后调 `loadFileCounts(fid, forceRefresh)` 循环请求 `/api/files/file-counts`，批次间隔 300ms，`batch===1 && forceRefresh` 时带 `refresh=1`；用 `td[data-fc-fid]` 原地更新文本不闪动、不丢勾选/滚动，仅在按 `file_count` 排序或批次全部结束时 `renderApp()` 并恢复 `window.scrollY`；离开当前目录、切出 `files` 视图或 `cooldown=true` / `remaining<=0` / 超过 60 批即停止，切回 `files` 视图在 `hashchange` 自动续补；「刷新」按钮 `files-refresh` 调 `loadFiles(curFid, true)` 强制重算文件数；未返回数字的目录在统计中显示 `…`，结束后显示 `—`）。`assets/logo.svg` 与 `assets/logo.png` 通过 `include_bytes!` 内嵌。

## 3. 模块地图

- `src/store.rs`：`Config`/`Library`/`ScrapeRecord`/`RenameBatch`/`TrailItem` 等结构；`config.json`、`state.json`、`renames.json` 与 AES-GCM Cookie 持久化。密钥文件 `secret.key`（32 字节随机，Unix 0600）。`ManifestEntry` 字段为 `fid / name / size / updated_at`（`name` 是网盘原始文件名，`fid` 为文件 ID）。
- `src/quark/mod.rs`：夸克 API（account、file/sort、download、rename、delete、批量 delete）、Cookie 轮换与回写、CDN 重定向解析（HEAD 失败回退 `GET bytes=0-0` 探测）、扫码登录流程；实现 `strm::Lister`。
  - `list_page(dir_fid, page) -> QResult<(Vec<QFile>, Option<usize>)>`（v0.1.38 新增）：只拉单页（`_size=100`），返回本页列表及 `data.total`（若上游返回）；`list(dir_fid)` 重构为循环调用 `list_page`（`n < 100` 或累计达到 `total` 即停），行为与旧版一致。
  - `wait_turn()`：客户端全局 `throttle` 互斥锁保证所有 `do_request` 请求间隔 **≥120ms**，所有并发探测/补数天然受此全局限速约束，不能绕过。
- `src/strm.rs`：`sanitize_segment`、`subtree_rel`、`safe_join`（先挂虚拟根 `/` 做 Clean，结果必须仍位于 root 内）、`sync_library` / `sync_subtree`（幂等跳过未变化 STRM、空目录清理、子树合并 manifest、批量消失熔断保护）。
- `src/rename.rs`：剧名清理、`parse_episode_full(name) -> (season, ep, end_ep, matched)`（`parse_episode_pub` 为其包装，支持多集范围结束集 `end`）、`dir_season_number(name) -> Option<i32>`（支持 `S01`、`Season 2`、`第12季`/`第一季`（含中文数字）、`Specials`/`Season 0`/`S00` → `Some(0)`、长度 ≤2 的纯数字 `1..=99` 目录，其余返回 `None`）、`series_from_folder`、`format_name`、`build_plan`、`extension`。
- `src/scrape/`：
  - `tmdb.rs`：TMDB search/details/season/episode extra/images 请求、图片下载（15MiB 上限）、代理配置与代理错误提示；`parse_translations` 兼容 translations/results 对象或数组结构；`ensure_external_tmdb_id` 在 `tv_details_in` / `movie_details_in` 返回前把当前 `id` 写入 `external_ids.tmdb_id`（保证 NFO `<tmdbid>` / `<uniqueid type="tmdb">` 有值）。
  - `nfo.rs`：
    - 根节点与标记：`NFO_HEADER`（`<?xml version="1.0" encoding="UTF-8" standalone="yes"?>` + `<!--generated by QuarkStrm v2-->`），内部 `wrap_nfo(root, body)` 统一包裹 `<tvshow>` / `<episodedetails>` / `<season>` / `<movie>`；`is_own_nfo` 校验 `"generated by QuarkStrm"`；`parse_nfo_root` 严格单根校验。
    - 构建函数：保留原签名包装 `build_tvshow_nfo(d, now)`、`build_episode_nfo(d, season, ep, now)`、`build_movie_nfo(d, now)`（默认填 TMDB 远程图 URL）；推荐调用带本地图引用的 `build_tvshow_nfo_art(d, now, poster_ref, fanart_ref, logo_ref)`、`build_episode_nfo_art(d, season, ep, now, thumb_ref)`、`build_movie_nfo_art(d, now, poster_ref, fanart_ref, logo_ref)` 与 `build_season_nfo(sd, show_name, season_num, poster_ref, now)`；`poster_path_of` / `backdrop_path_of` 在主字段为空时从 `images.posters` / `images.backdrops` 兜底。
    - ID 规则：TV `<id>` 仅 `tvdb_id > 0` 时写 TVDb id，`<uniqueid type="tmdb" default="true">` 为默认 ID，imdb/tvdb `default="false"`；单集不写数字 `<id>`，写 `<tmdbid>` + `<uniqueid type="tmdb" default="true">`；电影 `<id>` 写 imdbid（非空时）。
    - 字段规则：预告片 Kodi `plugin://plugin.video.youtube/?action=play_video&videoid=<key>`；国家/地区优先 `production_countries[].name`（本地化名称），缺失回退 `origin_country` 37 国映射（电影同样改用 `production_countries`，修掉原来电影误用 `origin_country` 导致国家为空）；`runtime` 仅 >0 输出；TV 演员上限 50（`aggregate_credits` 不足用 `credits` 补）、导演纯文本 `<director>`、`<writer>`；单集 `<writer>`（Writing 类 job）、`guest_stars` 写 `<actor>`（上限 30）、`<mpaa>`（继承剧集分级）；电影 `<set>` 与 `<collectionnumber>`（`belongs_to_collection`）；`sorttitle`、`enddate`、`<releasedate>`；移除 `tvshow.nfo` 中多个 `season=` 的 `<thumb>`（保留 `namedseason`/`seasonplot` 兼容标签）。
    - 合并与覆盖辅助：`is_placeholder_ep_title` 支持 `第1集` / `第 01 集` / `第1话` / `Episode 12`（大小写不敏感、允许空格）；`merge_own_nfo(existing, incoming)` 在非覆盖模式下合并自有 NFO（`MULTI_SIMPLE` 按文本去重追加，`uniqueid` 按 `type`、`thumb` 按 `aspect`、`actor` 按 `<name>` 补子字段、`fanart` 子 `<thumb>` 与 `ratings` 补缺，其余单值用 `need_fill` 仅补空值/占位标题/runtime=0；旧 NFO 非严格单根 XML 或根标签与 incoming 不同则返回完整替换 `Some((incoming.to_vec(), true))`）。
  - `engine.rs`：
    - `write_nfo(out_root, rel, content, force, merge)`：`force == true` 无条件整份重写任何已存在 NFO（含 TMM/非 QS 标记 NFO），并用 `preserve_dateadded` 保留旧 `<dateadded>`；`!force` 时仅当 `merge && is_own_nfo(old)` 走 `merge_own_nfo`（`None` 或无效 XML 重写为合法新 NFO），非 own 旧 NFO 非覆盖返回 `Ok(false)` 跳过。写盘走 `atomic_write`（`.qstrm-tmp` 临时文件 rename）。
    - `save_image(..., force)` 契约：返回 `Ok` 表示**本地图片已就绪**（本次写入成功、非 force 本地已存在、或本次下载/写入失败但本地已有可用旧图），`Err` 表示本地无可用图。调用方据 `is_ok()` 决定 NFO 里写本地文件名还是远程 URL 兜底。
    - `scrape_tv`：`collect_ep_files` 收集本地 `EpFile`（`rel` 各段经 `safe_seg` sanitize、与磁盘 `.strm` 目录一致；含 `sxe_season` / `dir_season` / `ep` / `end`）；目标季 = TMDB `seasons` ∪ 本地季号，只拉本地有候选文件的季详情（S00 仅在有本地特辑文件时拉且排最后）；`ep_eff_season` 优先级 `sxe_season` > `dir_season` > `fallback_season`（默认优先第 1 季，否则最小正季号），严格不跨季串配；支持 `ep..=end` 多集匹配，多集合并文件只在 `ep_num == f.ep` 写一次 NFO/剧照。
      - 翻译/英文兜底：单集为占位标题或 overview 为空时调 `episode_extra` → `apply_ep_translations`（中文标题 zh-CN > zh-SG > 其他中文变体；overview 补 translations）；标题仍占位时用 `en_name` 替换，再空才落 `第 {ep_num} 集`。
      - 落盘文件：剧集根 `tvshow.nfo`（末尾用完整数据一次写出，`runtime` 用匹配剧集正片长均值回填）、`poster.jpg`、`fanart.jpg`、`logo.png`；各匹配季的非空 `dir_rel` 目录写 `season.nfo` 与季 `poster.jpg`；单集 `<stem>.nfo` 与 `<stem>-thumb.jpg`（`stem` 为 STRM 文件 stem）。`out.message` 汇总写入/跳过数、未匹配本地文件示例（前 3 个）与 `season_details` 失败季号。
    - `scrape_movie`：年份搜索无结果时去年份重试；`fill_movie_from_en` 补英文 overview/tagline/海报/背景/images/videos/`english_title`/`belongs_to_collection`（`fill_tv_from_en` 同样补海报/背景/images 与季 `poster_path`）；`find_movie_files` 取目录内直接视频（>1 时过滤 sample/trailer/预告片），为每个电影文件写 `<stem>.nfo`、`<stem>-poster.jpg`、`<stem>-fanart.jpg`，文件夹写一次 `logo.png`，NFO 优先引用本地图片。
- `src/server/`：
  - `mod.rs`：中间件 CSRF（非 GET/HEAD/OPTIONS `/api/` 校验 `X-Requested-With: quarkstrm`）与安全响应头、静态资源内嵌、链接缓存、播放会话区间合并与 `begin_play` / `PlayGuard` 进度回调。`AppState` 缓存与限流字段：`links`（直链缓存）+ `link_fetch_mu: tokio::sync::Mutex<()>`（v0.1.39 新增，`fetch_link`/`refresh_link` 的单飞锁，跨 `.await` 持有以串行化 `download_url` 调用并做锁内缓存复查）、`probes`（子目录 `has_video`，TTL 300s）、`level2_cache`（目录 `level2` 结果，TTL 300s）、`dir_children`（目录子文件夹 fid 有序列表，TTL 60s）、`file_counts`（文件数缓存，新鲜 TTL 600s / 旧值展示上限 1800s）、`file_count_inflight: Arc<Mutex<HashSet<String>>>`（文件数统计单飞去重）、`file_count_fail: Mutex<HashMap<String, FileFailEntry>>`（失败冷却，`long` 决定 45s / 180s）、`probe_sem: Arc<tokio::sync::Semaphore>`（容量 3，子目录探测与文件数统计共享并发上限）。
  - `api.rs`：全部业务 API、配置部分更新校验（v0.1.42 起 `ensure_scheme` 为缺 scheme 的 `public_base_url` / `jellyfin_url` 自动补 `http://`；`jellyfin_clear_key` 同时关闭 `jellyfin_notify`）、Cookie 临时客户端验证、`ensureBaseURL`、STRM 扫描、重命名与撤销、Jellyfin 通知。
    - `/api/files`（GET）：拉当前目录列表并排序、写 `dir_children` 缓存；`probe != 0` 时调 `is_level2`（`level2_cache` 命中直返；已知 `probes` 有含视频子目录直判 true 零请求；否则最多 12 个未缓存子目录用 `buffer_unordered(3)` + `StreamExt::any` 并发短路径探测，`probe_child_has_video` 先只拉第 1 页、找到视频或页不满即停，第 1 页满 100 无视频才继续翻页；探测失败不写 `probes` 缓存；一旦找到含视频立即短路取消其余在途/节流排队请求）。非一级目录（无直接视频）只调 `fill_cached_file_counts` 填内存缓存（含 10–30 分钟旧值），**绝不在主请求里同步拉子文件夹文件数**；`probe=0` 完全跳过探测与缓存填充（`file_count` 全为 `null`）。
    - `/api/files/file-counts`（GET，v0.1.38 新增）：参数 `fid`（默认 `0`）、`refresh=1`（强制刷新，不受 10 分钟新鲜缓存跳过限制）、`limit`（默认 12，夹取 1..=16）。子文件夹列表优先取 60s `dir_children` 缓存（无缓存才 `list(fid)` 一次并回写）；返回 `counts` 始终包含所有缓存中 30 分钟内的值（含本次新统计出的值）；拉取条件排除 inflight 中、失败冷却期内的项，普通模式只选缺失或超过 10 分钟的项，最多 `limit` 个；用 RAII `InflightGuard` 注册 `file_count_inflight`（客户端断连/axum future drop 也自动清理），`buffer_unordered(2)` 并发统计，每个分页请求持 `probe_sem` permit；`count_child_files` 按页统计 `f.file` 数量（不含子文件夹），`n < 100` 或 `page*100 >= total` 停页（上限 100 页）。失败分类：`is_risk_or_auth`（NoCookie / Unauthorized / status 或 code 429 / message 含「频繁」「验证」「风险」「too many」）记入 180s 冷却并置共享 `risk_stop: AtomicBool` 让尚未发出的同批任务直接返回 `Skipped`（不写失败缓存）；普通失败记 45s 冷却。响应 `{"fid", "counts", "remaining", "cooldown"}`：`remaining` 为仍无 10 分钟新鲜缓存且不在冷却期内的子目录数，`cooldown=true`（发生风控/登录失效）时恒为 `0` 以终止前端自动循环。`file_counts` 超 2000 条先淘汰过期再淘汰最旧 500 条，不再 `clear()`。
  - `scrape_jobs.rs`：刮削任务队列与互斥（409）、TMDB Key 预检（412）与 404/400 预检顺序。v0.1.42 起 `run_api` / `refresh_api` / `folder_api` 均从 body 读 `force`（默认 false）写入 `Job.force`；`match_api` 恒 `force:true`；一键全量/批量刮削是否覆盖由前端按刮削页「覆盖已有元数据」勾选状态传 `force`。
    - `run_job`：`opt.force_overwrite` 使用真实 `job.force`（修复旧代码恒写 `false`）；先 `expand_targets` 把 `target_keys` 每个基准 key 展开为具体刮削目标 `(ck, lib)` 去重后执行；`job.force` 时对具体 `key` 及未覆盖基准 `bk` 各执行一次 `cleanup_record_files`；`manual_id` / `qtext` 在具体 key 的 `prev` 为空时回退 `root_prev`（`job.only_key` 旧记录），避免手动指定 TMDB ID 在目录展开后丢失。
    - `target_keys` / `expand_targets`：`job.only_key` 为空且库根直接含 STRM 时返回库根 `sub` 交由 `expand_targets` 展开。`expand_targets` 规则：末尾段是季目录名且含父路径 → 递归上溯父目录；无子目录 → `[key]`；存在季命名子目录 → 保持 `[key]` 不拆季；直接 STRM 含集数标记 → 保持 `[key]`；纯容器（直接 STRM 数 0）或「库根且无季子目录」→ 递归展开各含 STRM 子目录（空结果兜底 `[key]`）；其余保持 `[key]`。
    - `detect_movie`：直接视频无集数标记；子目录是季目录名、含集数标记视频或含 ≥2 个纯数字集名视频 → TV；根目录平铺且 ≥2 个纯数字名文件过半 → TV；其余判 movie。
    - `LocalLister::fill_map`：`.strm` 虚拟 `file_name` 改为 `{本地磁盘 .strm stem}{网盘原始扩展名}`（无 manifest 时 `{local_stem}.mkv`），保证 NFO `<stem>.nfo` / `<stem>-thumb.jpg` 与磁盘 STRM 文件名完全一致，不再用云端含特殊字符/超长 `m.name` 做 stem。`ScrapeRecord.files` 相对 `rec.key`；`cleanup_record_files` 只删除记录内带 `generated by QuarkStrm` 标记的 NFO（非 QS 标记文件不会被清理误删，覆盖模式则通过 `write_nfo` 直接重写覆盖）。
  - `stream.rs`：302、HEAD/GET 直连与分块代理、严格封闭 Range、Retry-After 退避（内置始终生效，封顶 30s；旧文档写的 `QSTRM_STREAM_RETRY_AFTER` 环境变量代码中并不存在，勿再写进文档）。
    - **拉流路由（v0.1.39）**：`handle_stream` 中 `redirect`（302）、`HEAD`（`proxy_head`）、`rg.fallback`（多段 Range / `bytes=-N` 后缀等）走 `proxy_single` 均保持不变；`parallel = env_i64("QSTRM_STREAM_PARALLEL", 3, 1, 16)`，`parallel > 1` 走新的 **`proxy_concurrent`**（默认 3 路真并发），`parallel == 1` 走 `proxy_chunked`（单路顺序自适应分块，作为退路保留）。
    - **转码 HLS 模式（v0.1.40，hls.rs）**：`play_mode == "hls"` 时在 `fetch_link` 之前分流到 `hls::serve_playlist`（不调 `download_url`，不触发下载接口限速），返回 `Content-Type: application/vnd.apple.mpegurl`。上游为 `QuarkClient::play_streams`（`POST /file/v2/play`，body `fid` + `resolutions` + `supports=fmp4_av,m3u8,dolby_vision`；注意 `/file/v2/play/project` 后缀非本平台调用会报 `plf_invalid`，非会员传 `origin`/`4kz` 档位会报 `video query resolution invalid`）。默认优先 `4k` 档并跳过 `finish=false`，分片及标签内 `URI="..."` 统一改写为 `{base}/hls-r/{fid}/{sig}/{idx}.ts?u=<encoded>`，由 `hls::handle_segment` 校验 `valid_sig` + `.quark.cn` 域名白名单后经 `QuarkClient::do_hls_cdn`（带 Cookie + 浏览器 UA，手动跟随重定向 ≤5 次）流式转发。playlist 缓存 2h（TTL 硬编码 `PLAYLIST_TTL`，key 含 Cookie hash），分片 403/410/412 时调 `invalidate_playlist_cache` 清缓存。`stream_url` 在 `hls` 模式下生成的链接以 `.m3u8` 结尾，但服务端对旧 `/s/...mp4` 链接同样直接返回 playlist（用户无需重建 STRM）。HLS 分片经本地 QS 实测端到端约 2.0 MiB/s（下载直链同时被限速在 0.29 MiB/s）。
    - **旧假并发已删除**：旧 `proxy_parallel` 把 `async move` future 存进 `BTreeMap` 后每次 `pop_first().await`（Rust future 惰性，未 spawn/poll 不执行，其余 future 根本没跑，实为串行，且整块 `r.bytes()` 收完才发、重试不读 `Retry-After`、失败静默断流），v0.1.39 已整体删除替换。
    - **真并发有序流式管道（`proxy_concurrent` / `run_concurrent_pipe` / `conc_worker` / `conc_fetch_block`）**：
      - 响应前先 `probe_total` + `open_chunk` 首块确认 `206`（`Content-Range` 起点匹配），拿到准确的 `content-type`/`etag`/`last-modified`，`start >= total` 返回 `416`；随后返回 `200`（无 Range）或 `206`（带 Range）与精确 `content-length`/`content-range`，`Body::from_stream(ReceiverStream)` 对外流式输出。
      - **区间分配**：第 0 块 `[start, first_end]` 固定交给 worker 0 并直接使用已打开的 `first.resp`（避免多 worker 争抢首块导致 `first.resp` 与偏移错位）；其余分块由所有 worker 通过共享 `next_fetch: AtomicI64`（初值为 `first_end + 1`）`fetch_add(chunk_size)` 原子领取互不重叠的 `[cs, ce]` 封闭区间，`chunk_size` 默认 4MiB（`QSTRM_STREAM_PARALLEL_CHUNK_MB`，2–32MiB）。
      - **有序流式下发**：`ConcShared` 含 `map: StdMutex<BTreeMap<i64, Bytes>>`（key 为片段精确起始字节偏移）、`buffered: AtomicI64`（已入 map 未交付字节数）、`notify: Notify`、`fatal: StdMutex<Option<String>>`。worker 内 `while pos <= ce` 边 `resp.chunk()` 边以精确 `pos` 插入 `map`（插入内存不阻塞客户端），推进局部 `pos`。`run_concurrent_pipe`（在单个 `tokio::spawn` 中）维护 `deliver_pos`：只弹出 `map.pop_first()` 且 key `== deliver_pos` 的片段，防御性 key 不符时塞回并等待；`out_tx`（mpsc 容量 8）`send` 成功后才扣减 `buffered` 并 `notify_waiters()` 唤醒等窗口的 worker，同时在发送侧调 `guard.progress(deliver_pos, n)`（按交付顺序连续推进播放统计）。
      - **预读窗口背压**：worker 在**领新块之前**循环检查 `buffered >= readahead_bytes`（默认 32MiB，`QSTRM_STREAM_READAHEAD_MB` 4–512MiB），满则 `select!(notify.notified(), sleep(200ms))` 等待。因按块粒度领新，最大驻留内存上界为 `readahead_bytes + nconn × chunk_size`（默认 `32 + 3×4 ≈ 44MiB`）。播放器暂停时窗口一满即停止拉新数据，绝不把整部影片拉下来。
      - **取消安全（防后台偷跑流量）**：所有 worker 放进 `tokio::task::JoinSet`（句柄归 `run_concurrent_pipe` 独占持有）；发送循环等待时 `select!` 同时监听 `tx.closed()`，且 `tx.send` 在客户端断开时立即返回 `Err`。无论正常读完、客户端断开还是 `fatal` 出错，循环退出后统一 `workers.abort_all()` 并 `join_next` 排空所有任务——`reqwest::Response` 随 future drop 立即关闭全部上游 CDN 连接。
      - **看门狗与纯网络计时**：单路 `read_chunk_stream` 与并发 `conc_fetch_block` 都把 `Instant` 包在单次 `timeout(500ms, resp.chunk())` 上累加 `net_dur` / `win_net_dur`，并在**每一轮循环末尾**（不论本轮收到数据还是 500ms 超时）检查：首字节 >10s 无数据、有数据后 >5s 无数据、或 `win_net_dur >= 3s` 时窗口速度 `< slow_abort_bps`（默认 `QSTRM_STREAM_ABORT_KBPS=512` KB/s，设 0 关闭慢速中断）→ 立即结束当前连接并**从当前断点 `pos` 重拉**（已写入的字节绝不重下/重发）。这同时修掉了旧代码只在 `Err(_)`（500ms 超时）分支查速度导致细水长流绕过看门狗的问题，以及把 `tx.send` 客户端背压时间计入块耗时/`next_chunk_size` 的口径错误。封闭 Range 提前 `Ok(None)` 或读流 `Err` 也视为未完成中断，从 `pos` 断点续拉。
      - **重试与失败兜底**：`open_chunk` 单块最多 5 次尝试，优先用 `Retry-After`（`retry_delay` 封顶 30s，无 hint 走 `chunk_retry_delay` 200ms→2s 退避）。`conc_fetch_block` 断点重拉按「零进展次数」累计 `fail_streak`（有任何字节推进即清零），连续 8 次零进展才置 `fatal` 由协调器向客户端发送 `Err(io::Error)` 显式终止响应（让播放器感知断流并自行重试 Range，而不是静默截断冒充 EOF）；`fail_streak >= 2` 时主动 `refresh_link` 换直链。
      - **直链单飞与轮换**：`fetch_link(state, fid, false)` 读共享 `state.links`（TTL `LINK_TTL_SECS=120s`），缓存未命中/过期时拿 `state.link_fetch_mu`（tokio Mutex）并在锁内二次检查缓存后调 `download_url`；`refresh_link` 同样拿 `link_fetch_mu` 并先检查缓存里是否已存在 `url != old.url` 的新直链（有则直接复用不调 API）。因此多 worker 同时遇到过期/401/403/410 只会产生一次 `download_url` 请求，且同一播放会话内部每 120s 也会自动轮换新直链（worker 每次开新块调 `fetch_link(false)` 获取当前共享直链）。`download_url` API 仍走 `quark/mod.rs` 的 `wait_turn()` ≥120ms 节流（CDN `do_cdn` 本身不走 `wait_turn`）。
      - **日志字段兼容**：仍打 `tracing::info!(fid, pos, written, elapsed_ms, aborted, speed_mbps, "代理分块拉流")`（`should_log_chunk`：`QSTRM_STREAM_LOG_ALL=1` 或 `aborted` 或 `written<=0` 或速度低于 `QSTRM_STREAM_SLOW_LOG_KBPS`（默认 800KB/s）时记录）。注意 `speed_mbps` 字段名是历史遗留，打印值 `speed / 1048576.0` 实际单位为 **MiB/s**；`elapsed_ms` 为 `net_dur`（纯网络耗时）。

## 4. 已完成验证（Windows MSVC，v0.1.39 本地实测）

- `cargo fmt --check`：通过。
- `cargo clippy --all-targets --locked -- -D warnings`：零警告通过。
- `node --check web/app.js`：JS 语法检查通过。
- `cargo test --locked`：**20 个单元测试 + 1 个完整 HTTP 集成测试 `tests/integration.rs` + 3 个真 TCP 拉流并发集成测试 `tests/stream_concurrency.rs` 全部通过**。
  - 原有 `tests/integration.rs` 在默认 `QSTRM_STREAM_PARALLEL=3`（未显式设环境变量）下直接跑过全部 `/s/` 断言（200/206、`content-length`、`content-range`、精确字节、所有 CDN Range 均为封闭区间、同一播放只记 1 条 `recent_plays`）。
  - 新增 `tests/stream_concurrency.rs`（`ENV_LOCK` 串行化环境变量修改，起真实 localhost TCP QS 服务 + 可控限速/429/403/慢流 mock 夸克服务，用 `reqwest` 真实 HTTP 流读取）：
    1. `concurrent_true_parallel_order_and_link_dedup`：32MiB Range（2MiB 分块、3 路）验证**同时在飞 CDN 连接 `max_active >= 3`**（证明真并发）、32MiB 输出字节与伪随机模式逐字节一致；模拟缓存的 v1 直链全部返回 `403` 后多路并发重试，**全程 `download_url` 调用 ≤3 次**（验证 `link_fetch_mu` 单飞去重）且流恢复完整正确；注入一次 `429 + Retry-After: 1` 验证客户端确实等待 ≥0.95s 后才收到完整数据。
    2. `readahead_window_pauses_and_disconnect_aborts_upstream`：128MiB 文件 + `READAHEAD_MB=8`，客户端先读 1MiB 后暂停，稳定后连续观察 1s 上游新拉字节增量 ≤4MiB（排除初始填充与内核 socket 缓冲残留）且已拉总量远小于全片（未无限预读）；恢复读取后完整收满 128MiB 且逐字节正确；另起请求读 512KiB 后直接 `drop` 响应断开连接，验证上游活跃 CDN 连接在 4s 内降到 **0** 且 `served_bytes` 完全停止增长。
    3. `trickle_slow_worker_does_not_block_others_and_recovers`：6MiB 偏移处首条连接按每 150ms 发 12KiB（约 80KB/s，远小于 500ms 超时阈值但低于 512KB/s 慢速阈值）细水长流，验证客户端未读数据情况下 1.2s 时上游最大已拉偏移 ≥10MiB（证明其它 worker 已越过 `[6,8)` 慢块并发拉取后续区间）、最终 24MiB 字节严格正确、且总 Range 请求数 ≥14（证明慢连接确实被看门狗掐断并发生了断点重连）。
  - v0.1.38 及之前的功能测试覆盖回顾：
  - 刮削相关覆盖：4 种 NFO 构建器严格单根 XML 与字段/trailer 反转义断言、本地图引用、非覆盖补缺合并、无根旧 NFO 整份替换、覆盖模式覆盖 TMM NFO 并保留 `dateadded`、占位标题、目录季号、跨季隔离、英文兜底与翻译、电影兜底、`expand_targets` 与 `LocalLister` stem/类型判定。
  - 文件数与风控覆盖（mock `/file/sort` 已升级为支持 `_page`/`_size` 真实切片分页并记录请求日志 `sort_calls`）：
    - `/api/files` 冷缓存返回 `file_count=null` 不阻塞，`level2=true`；调 `/api/files/file-counts` 后返回精确 counts 且主请求再次读取时能带出缓存；
    - 120 条大目录 `d_big` 在 `level2` 探测中**只请求 1 页**（`sort_count("d_big")==1`），而 `file-counts` 能翻全两页得出精确 `120`；`d_small`（3 文件 + 1 子目录）统计结果为 `3`（不含子文件夹）；
    - `limit=1` 小批次第一次 `remaining=1`、第二次带出全部值且 `remaining=0`；
    - 10 分钟缓存新鲜期内重复请求 `file-counts` **0 新增** `/file/sort` 请求；重复进入已缓存 `level2` 目录只拉主目录自身 1 次列表、**0 子目录探测**；
    - 子目录返回 `code=429` 时 `/api/files` 仍 200 且 `level2=true`；`file-counts` 返回 `cooldown=true`、`remaining=0`，冷却期内重复请求不再向 429 子目录发起任何请求（`sort_count` 不变）。
- v0.1.37 云端 `docker-only` run `52555469376` 已 `success`，GHCR `:0.1.37` manifest 匿名拉取核验 HTTP 200（仅作中间版本，合并发包用 `0.1.38`）。

## 5. 环境变量与运行参数

- 启动参数：`QSTRM_PORT`（默认 28090）、`QSTRM_DATA`（默认 `data`）、`QSTRM_STRM_DIR`（默认 `strm`）。
- 拉流：`QSTRM_STREAM_PARALLEL`（v0.1.39 起**默认 `3`**，范围 1–16；`>=2` 走真并发有序预取，设为 `1` 退回单路 `proxy_chunked` 顺序分块）、`QSTRM_STREAM_READAHEAD_MB`（默认 `32`，4–512 MiB，预读窗口）、`QSTRM_STREAM_PARALLEL_CHUNK_MB`（默认 `4`，2–32 MiB，并发块大小）、`QSTRM_STREAM_ABORT_KBPS`（默认 `512`，慢速中断阈值 KB/s，0 关闭）、`QSTRM_STREAM_CHUNK_MB`（默认 `16` MiB，仅单路模式）、`QSTRM_STREAM_SLOW_LOG_KBPS`（默认 `800`，慢块日志阈值）、`QSTRM_STREAM_LOG_ALL`（默认 `0` 关）。`Retry-After` 内置默认生效（封顶 30s），不存在 `QSTRM_STREAM_RETRY_AFTER` 环境变量。
- HLS 模式：`QSTRM_HLS_RESOLUTION`（默认 `auto` 按 `4k > 2k > super > high > normal > low` 优先级自动选，可指定 `4k` / `2k` / `super` / `high` / `normal` / `low`），仅 `play_mode="hls"` 生效。
- 刮削开关与选项沿用配置/任务接口：`scrape`（TMDB 刮削默认关闭，需配置 TMDB Key 开启）、`force_overwrite` / 任务 `force`（覆盖模式）、`pick_images`（下载图片）、手动 TMDB ID / 搜索词等。

## 6. 已知边界 / NAS 实测与使用注意

1. **语言策略不变**：仍为「中文优先、英文兜底」——中文标题优先（zh-CN > zh-SG > 其他中文），单集中文为占位时落英文标题，英文也空才落 `第 N 集`；简介中文缺失时英文兜底。
2. **非覆盖模式仍不动 TMM/手工 NFO**：按用户明确口径，非 QS 标记 NFO 只在「覆盖模式」下才允许直接覆盖；要把已被 TMM 刮过的库换成 QS 的完整 NFO，需在 QS 里执行一次**覆盖重新刮削**（或先清理自有 NFO 再普通刮削，但清理只删带 QS 标记的 NFO，TMM NFO 需用覆盖模式处理）。早期无根节点 QS 自有 NFO 即使在非覆盖模式下也会被识别为非法 XML 并整份替换为合法 NFO。
3. **本地图片与 NFO 引用关系**：NFO 里的本地图片引用在下载/本地已存在图片时写入；Jellyfin 官方规则中 NFO 的图片 URL 优先于文件夹内图片，因此图片未就绪时才写 TMDB URL。TMDB 没有 banner 宽高比图片，只落 `poster.jpg` / `fanart.jpg` / `logo.png` / `season.nfo` 季海报 / `<文件名>-thumb.jpg`，不造 `banner`（`poster`/`fanart`/`logo` 文件名均对齐 Jellyfin 官方本地图片命名表）。
4. **多集合并文件与季目录布局**：单个文件对应多集（如 `S01E01-E02`）时只写起始集元数据到该文件对应的 `<stem>.nfo`；季目录命名支持常见中英文/Sxx 形式，特别冷门的自定义季目录名会回退到 `fallback_season`，若遇到个别季配错可手动指定 TMDB ID 或在文件名中补 `SxxExx`。
5. **Jellyfin 端生效**：QS 写好 NFO/图片后，需要在 Jellyfin 对该媒体库执行「扫描媒体库文件」并在需要时「刷新元数据」（Jellyfin 规则中本地 NFO 与本地图片始终优先于 TMDB 远程 provider）。
6. **跨平台路径**：`Store::set_strm_dir` 用当前 OS `Path::is_absolute()` 判断，Windows 下不接收 Linux 风格 `/strm2`（无盘符）为绝对路径；Linux/NAS 上 `/vol1/...` 正常。
7. **构建环境**：本机无 Docker/WSL，Dockerfile 由 GitHub Actions `docker-only.yml` 云端原生构建（Alpine musl + `build-base` 编译 `ring`），本地验证用 Windows MSVC（VS2022 BuildTools）。
8. **非目标**：不要引入 OpenSSL；不要恢复发布 Linux/Windows 独立二进制包、`v*` 正式 tag 或 GitHub Release。
9. **文件数列已知边界（v0.1.38）**：
   - 文件数统计口径仍是「子文件夹内直接包含的文件数（`file==true`，不含子文件夹）」。为了精确数文件，单个子文件夹仍需翻完所有分页（100 条/页）——但由于放到主请求之外、2 路并发 + 全局 120ms 节流 + 每批最多 12 个 + 批间隔 300ms，统计会在后台几十秒内平滑填完，主页面始终秒开。
   - 夸克 `/file/sort` 未使用未经验证的 `file_type` 过滤参数（避免参数不支持导致结果失真）；分页终止优先用 `data.total` 上界 + `n < 100`。
   - 缓存新鲜期 10 分钟内，网盘里手动增删文件不会立即反映在文件数上（旧值最长展示 30 分钟后台刷新）；点右上角「刷新」立即强制重算（`refresh=1`）。
   - 用户正在按「文件数」排序时，每批数字回填后列表会重排一次（保留窗口纵向滚动位置）；按名称/修改时间排序时只原地改单元格文字，不重排不闪动。
   - 不要改回在 `/api/files` 里同步 `await` 文件数统计（那正是 v0.1.36 首屏慢的根源）。
10. **拉流并发实测背景与边界（v0.1.39）**：
    - 用户 NAS（非夸克 SVIP）实测：单路冷区间约 3.2–4.3 MiB/s，同一条长会话持续拉流会被压到约 0.3–0.4 MiB/s，热区间重拉约 12 MiB/s（夸克侧边缘缓存变热，非 QS 缓存——QS 磁盘上**不存任何视频数据**，`/app/data` 只有 `secret.key`/`config.json`/`state.json`/`renames.json`）；3 路并发拉不同冷区间实测聚合约 11.24 MiB/s 不摊薄。夸克具体限速策略与阈值为实测推断，不要对用户说成官方公开规则。
    - 用户观看端为 Jellyfin ATV 客户端；日志里 `ua: "Lavf/62.12.103"` 是 FFmpeg/libavformat（可能来自 Infuse 内嵌 FFmpeg 或 Jellyfin 服务端 ffmpeg 拉流/转码，不要对用户断言死具体哪一个），部分记录也有 `okhttp`/`libmpv`。
    - 新管道峰值内存上界约为 `QSTRM_STREAM_READAHEAD_MB + nconn × QSTRM_STREAM_PARALLEL_CHUNK_MB`（默认约 44MiB/播放会话，加上 `out_tx` 通道 8 段与少量内核缓冲）；`begin_play` 按 fid 归并播放会话（6h 内非从头重播复用 session），并发 worker 的 `guard.progress` 统一在协调器按序交付时调用，播放完成度口径不变。
    - 若 NAS 实测个别线路对默认并发更敏感（如出现 429 频率升高），先保持 `Retry-After` 与单飞节流不动，可将 compose 里 `QSTRM_STREAM_PARALLEL` 调为 `"2"`（`"1"` 为单路退路）。
