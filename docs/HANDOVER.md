# QuarkStrm Rust 重写交接说明

## 1. 目标与边界

- 源仓库：`https://github.com/cczhao12/quarkstrm`（原版 Go 标准库实现，纯标准库无第三方 Go 包）。
- 目标仓库：`https://github.com/cczhao12/quarkstrm-rs`。
- 版本号：Cargo 包版本 `0.1.35`（对齐重写启动时的 Go 当前版本线）。二进制版本优先级：编译期环境变量 `QSTRM_VERSION` > `CARGO_PKG_VERSION`。
- 行为对齐优先，不擅自做 UI 改版或架构产品化重设计。
- **发包边界**：代码推送与发包严格解耦。push `main` 不推镜像、不发 Release；只有 `v*` tag 或手动 `workflow_dispatch` 且 `inputs.release=true` 才执行 `release` 与 `docker` job。

## 2. 技术栈

- 运行时：Tokio（full）。
- HTTP：axum 0.8（集中 `Router` + `/api/{*path}` 分发到 `server::api::dispatch`）。
- HTTP 客户端：reqwest 0.12，`default-features = false` + `rustls-tls` + `stream/json/cookies/socks`。
- 持久化与加密：serde / serde_json、AES-256-GCM、HMAC-SHA256、subtle 常量时间比较。
- 参数解析：clap（`src/main.rs::normalized_args` 将原版 `-port`、`-data`、`-strm` 单横线参数转成 `--`）。
- 前端：无 npm 构建；`web/` 内 4 个文件（`index.html`、`app.js`、`style.css`、`vendor/qrcode.js`）从原版逐字节复制（SHA256 已核对一致），通过 `include_bytes!` 内嵌，`assets/logo.svg` 直接内嵌；`assets/logo.png` 原字节无损切分存为文本 `assets/logo.1..6.b64part`，由 `build.rs` 按序拼接、去空白并在编译期解码到 `OUT_DIR/logo.png` 后内嵌（解码后 SHA256 与原版 PNG 完全一致），方便走纯文本 API 推送且不影响 CI/Docker 构建。

## 3. 模块地图

- `src/store.rs`：`Config`/`Library`/`ScrapeRecord`/`RenameBatch`/`TrailItem` 等结构；`config.json`、`state.json`、`renames.json` 与 AES-GCM Cookie 持久化。密钥文件 `secret.key`（32 字节随机，Unix 0600）。所有落盘写操作走原子替换或同步写保护。
- `src/quark/mod.rs`：夸克 API（account、file/sort、download、rename、delete、批量 delete）、Cookie 轮换与回写、CDN 重定向解析（HEAD 失败回退 `GET bytes=0-0` 探测）、扫码登录流程；实现 `strm::Lister`。
- `src/strm.rs`：`sanitize_segment`、`subtree_rel`、`safe_join`（与 Go `SafeJoin` 同样先挂虚拟根 `/` 做 Clean，结果必须仍位于 root 内）、`sync_library` / `sync_subtree`（幂等跳过未变化 STRM、空目录清理、子树合并 manifest、批量消失熔断保护）。
- `src/rename.rs`：剧名清理、季/集识别、`series_from_folder`、`format_name`、`build_plan`。
- `src/scrape/`：
  - `tmdb.rs`：TMDB search/details/season/episode extra/images 请求、图片下载（15MiB 上限）、代理配置与代理错误提示；`parse_translations` 兼容 translations/results 对象或数组结构。
  - `nfo.rs`：tvshow / episode / movie NFO 构建、占位标题识别、`is_own_nfo` 标记校验、自有 NFO XML 合并（已有非空值与手改内容保留，空简介/runtime=0/占位标题可补，输出时保留标记）。
  - `engine.rs`：候选与匹配、TV/Movie 刮削、en-US 详情/分季/单集补齐、translations 中文标题补齐（CN > SG > 空 > 其他）、剧照兜底、原子写入（`.qstrm-tmp` 后 rename）、图片不覆盖已存在文件。
- `src/server/`：
  - `mod.rs`：中间件 CSRF（非 GET/HEAD/OPTIONS `/api/` 校验 `X-Requested-With: quarkstrm`）与安全响应头、静态资源内嵌、链接缓存、播放会话区间合并与 `begin_play` / `PlayGuard` 进度回调。
  - `api.rs`：全部业务 API、配置部分更新校验、Cookie 临时客户端验证成功后才替换全局会话、`ensureBaseURL`（未设置 `public_base_url` 时按请求推断并保存）、STRM 扫描、重命名与撤销、Jellyfin 通知配置校验。
  - `scrape_jobs.rs`：刮削任务队列与互斥（409）、TMDB Key 预检（412）与原版的 404/400 预检顺序、`LocalLister` 将本地 `.strm` 目录映射为相对目录树供 Engine 使用（NFO 落在对应视频相对目录下，`ScrapeRecord.files` 相对 `rec.key`，与 `cleanup_record_files` 拼接一致）、清理时只删除记录内 NFO 且校验标记。
  - `stream.rs`：302、HEAD/GET 直连与分块代理、严格封闭 Range（杜绝夸克对开放 Range 或越界块尾回 200 全文件）、慢连接/空闲中断续传、Retry-After 退避、默认顺序自适应块 + 可选 `QSTRM_STREAM_PARALLEL>1` 批次预取。

## 4. 已完成验证（Windows MSVC）

- `cargo fmt --all -- --check`
- `cargo clippy --all-targets --locked -- -D warnings`（零警告）
- `cargo test`：8 个单元测试（Cookie 规范化、AES 往返持久化、重命名规则、路径清理、STRM 幂等与批量删除保护、Range/Retry-After 解析、NFO 合并保护、TMDB 翻译/英文补齐）+ 1 个完整 HTTP 集成测试（本地模拟夸克 API 与 CDN：CSRF 403、配置 400、Cookie 错误 400/正确 200、level2、媒体库 201/409/排序、STRM 生成、HMAC 签名错误 403、全量 200 与 4 组 Range 206/Content-Range、封闭 Range 核验、HEAD、观看去重、重命名 apply/undo、刮削 412/400/404、302 直连）。

## 5. 环境变量与运行参数

- 启动参数：`QSTRM_PORT`（默认 28090）、`QSTRM_DATA`（默认 `data`）、`QSTRM_STRM_DIR`（默认 `strm`）。
- 拉流：`QSTRM_STREAM_PARALLEL`（默认 `1`）、`QSTRM_STREAM_RETRY_AFTER`（默认开）、`QSTRM_STREAM_LOG_ALL`（默认关）。

## 6. 与原版已知差异 / 后续 NAS 实测关注项

1. **刮削候选自动发现细节**：服务端刮削主要走用户选择的媒体库/目录 `key`（`scrape_jobs` 的 `target_keys`），不像 Go `Discover` 对纯本地无网盘上下文的递归目录扫描做那么细的季目录归并启发；在本地 `LocalLister` 映射树中 `collect_episodes` 深度为 2 层（视频根 + 季目录），多级嵌套更深的季子目录需在 NAS 实测确认是否需扩展。
2. **跨平台绝对路径**：`Store::set_strm_dir` 用当前 OS `Path::is_absolute()` 判断，因此 Windows 下不接收 Linux 风格 `/strm2`（无盘符）为绝对路径；跨平台单测路径应使用 `PathBuf` 按本机构造。部署在 Linux/NAS 上 `/vol1/...` 行为与 Go 一致。
3. **Dockerfile 未在本机 Docker 实构建**：本机按讨论未装 Docker/WSL。Linux musl 编译由 CI `build-linux`（`x86_64-unknown-linux-musl` + `musl-tools`）验证；Dockerfile 内 Alpine musl 原生构建依赖 `build-base` 编译 `ring` C 汇编。
4. **非目标**：不要引入 OpenSSL、不要修改 `web/` 字节内容、不要开启 push `main` 自动推 GHCR 镜像。
