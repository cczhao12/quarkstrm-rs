use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{Method, Request, header},
    response::Response,
    routing::any,
};
use quarkstrm::quark::Endpoints;
use quarkstrm::server::{AppState, Options, build_router};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
};
use std::time::{Duration, Instant};

const MIB: i64 = 1024 * 1024;
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn pat_byte(i: i64) -> u8 {
    ((i.wrapping_mul(2_654_435_761).wrapping_add(123_456_789) >> 17) & 0xff) as u8
}
fn pat_bytes(start: i64, len: usize) -> Vec<u8> {
    (0..len).map(|k| pat_byte(start + k as i64)).collect()
}
fn assert_pattern_range(data: &[u8], abs_start: i64) {
    for (idx, b) in data.iter().enumerate() {
        let want = pat_byte(abs_start + idx as i64);
        assert_eq!(
            *b,
            want,
            "byte mismatch at abs offset {}",
            abs_start + idx as i64
        );
    }
}

struct CdnStats {
    active: AtomicI64,
    max_active: AtomicI64,
    served_bytes: AtomicI64,
    max_offset: AtomicI64,
    range_requests: AtomicI64,
    download_url_calls: AtomicI64,
}

struct ActiveGuard {
    stats: Arc<CdnStats>,
}
impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.stats.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct MockCfg {
    base: String,
    size: i64,
    piece_bytes: i64,
    delay_ms: u64,
    // 测试 3：首个覆盖 trickle_marker 的连接细水长流慢速，重连后恢复全速
    trickle_marker: AtomicI64,
    trickled_once: AtomicBool,
    // 测试 4：模拟直链版本失效与 Retry-After
    expire_v1: AtomicBool,
    remaining_429: AtomicI64,
    stats: Arc<CdnStats>,
}

struct CdnStreamState {
    pos: i64,
    end: i64,
    piece: i64,
    delay: Duration,
    stats: Arc<CdnStats>,
    _guard: ActiveGuard,
}

async fn mock_handler(State(cfg): State<Arc<MockCfg>>, req: Request<Body>) -> Response {
    let path = req.uri().path().to_string();
    if path == "/account/info" {
        let cookie = req
            .headers()
            .get("cookie")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !cookie.contains("__pus=good") {
            return Response::builder()
                .status(401)
                .header("content-type", "application/json")
                .body(Body::from(r#"{"code":401}"#))
                .unwrap();
        }
        return ok_json(
            json!({"code":"0","status":200,"success":true,"data":{"nickname":"test","uid":"u1"}}),
        );
    }
    if path == "/1/clouddrive/file/download" {
        let _ = axum::body::to_bytes(req.into_body(), 1024).await;
        let n = cfg.stats.download_url_calls.fetch_add(1, Ordering::SeqCst) + 1;
        return ok_json(json!({
            "code": 0,
            "data": [{"download_url": format!("{}/cdn/u1?v={n}", cfg.base)}]
        }));
    }
    if let Some(fid) = path.strip_prefix("/cdn/") {
        let _ = fid;
        let query = req.uri().query().unwrap_or("");
        let ver: i64 = query
            .split('&')
            .find_map(|kv| kv.strip_prefix("v="))
            .and_then(|v| v.parse().ok())
            .unwrap_or(1);

        if ver == 1 && cfg.expire_v1.load(Ordering::SeqCst) {
            return Response::builder()
                .status(403)
                .body(Body::from("expired token"))
                .unwrap();
        }
        if cfg.remaining_429.load(Ordering::SeqCst) > 0 {
            cfg.remaining_429.fetch_sub(1, Ordering::SeqCst);
            return Response::builder()
                .status(429)
                .header("Retry-After", "1")
                .body(Body::from("rate limit"))
                .unwrap();
        }

        let range = req
            .headers()
            .get("range")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if range.is_empty() || method_is_head(&req) {
            return Response::builder()
                .status(200)
                .header("content-length", cfg.size.to_string())
                .body(Body::from(pat_bytes(0, cfg.size.min(1024 * 1024) as usize)))
                .unwrap();
        }
        let spec = range.trim_start_matches("bytes=");
        let (a, b) = spec.split_once('-').unwrap_or(("0", ""));
        let start: i64 = a.parse().unwrap_or(0);
        if start >= cfg.size {
            return Response::builder()
                .status(416)
                .header("content-range", format!("bytes */{}", cfg.size))
                .body(Body::empty())
                .unwrap();
        }
        let end: i64 = if b.is_empty() {
            cfg.size - 1
        } else {
            b.parse::<i64>().unwrap_or(cfg.size - 1).min(cfg.size - 1)
        };

        let tm = cfg.trickle_marker.load(Ordering::SeqCst);
        let is_trickle = if tm >= 0 && start <= tm && end >= tm {
            !cfg.trickled_once.swap(true, Ordering::SeqCst)
        } else {
            false
        };
        let (piece, delay_ms) = if is_trickle {
            (12 * 1024, 150u64) // 约 80KB/s，每 150ms 出字节（<500ms），细水长流
        } else {
            (cfg.piece_bytes, cfg.delay_ms)
        };

        cfg.stats.range_requests.fetch_add(1, Ordering::SeqCst);
        let cur_active = cfg.stats.active.fetch_add(1, Ordering::SeqCst) + 1;
        cfg.stats.max_active.fetch_max(cur_active, Ordering::SeqCst);
        let stats = cfg.stats.clone();
        let guard = ActiveGuard {
            stats: stats.clone(),
        };
        let st = CdnStreamState {
            pos: start,
            end,
            piece,
            delay: Duration::from_millis(delay_ms),
            stats,
            _guard: guard,
        };
        let stream = futures_util::stream::unfold(st, |mut st| async move {
            if st.pos > st.end {
                return None;
            }
            if !st.delay.is_zero() {
                tokio::time::sleep(st.delay).await;
            }
            let n = st.piece.min(st.end - st.pos + 1) as usize;
            let chunk = Bytes::from(pat_bytes(st.pos, n));
            st.stats.served_bytes.fetch_add(n as i64, Ordering::SeqCst);
            st.stats
                .max_offset
                .fetch_max(st.pos + n as i64, Ordering::SeqCst);
            st.pos += n as i64;
            Some((Ok::<Bytes, Infallible>(chunk), st))
        });
        return Response::builder()
            .status(206)
            .header(header::CONTENT_TYPE, "video/x-matroska")
            .header("content-range", format!("bytes {start}-{end}/{}", cfg.size))
            .header("content-length", (end - start + 1).to_string())
            .body(Body::from_stream(stream))
            .unwrap();
    }
    Response::builder()
        .status(404)
        .body(Body::from("nf"))
        .unwrap()
}

fn method_is_head<B>(req: &Request<B>) -> bool {
    *req.method() == Method::HEAD
}
fn ok_json(v: Value) -> Response {
    Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(Body::from(v.to_string()))
        .unwrap()
}

struct TestRig {
    base: String,
    path_for_fid: String,
    stats: Arc<CdnStats>,
    cfg: Arc<MockCfg>,
    _dir: tempfile::TempDir,
}

async fn spawn_rig(size: i64, piece_bytes: i64, delay_ms: u64, trickle_marker: i64) -> TestRig {
    let std_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mock_addr = std_l.local_addr().unwrap();
    std_l.set_nonblocking(true).unwrap();
    let mock_base = format!("http://{mock_addr}");
    let stats = Arc::new(CdnStats {
        active: AtomicI64::new(0),
        max_active: AtomicI64::new(0),
        served_bytes: AtomicI64::new(0),
        max_offset: AtomicI64::new(0),
        range_requests: AtomicI64::new(0),
        download_url_calls: AtomicI64::new(0),
    });
    let cfg = Arc::new(MockCfg {
        base: mock_base.clone(),
        size,
        piece_bytes,
        delay_ms,
        trickle_marker: AtomicI64::new(trickle_marker),
        trickled_once: AtomicBool::new(false),
        expire_v1: AtomicBool::new(false),
        remaining_429: AtomicI64::new(0),
        stats: stats.clone(),
    });
    let app_mock = Router::new()
        .fallback(any(mock_handler))
        .with_state(cfg.clone());
    let l_mock = tokio::net::TcpListener::from_std(std_l).unwrap();
    tokio::spawn(async move {
        axum::serve(l_mock, app_mock).await.unwrap();
    });

    let std_qs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let qs_addr = std_qs.local_addr().unwrap();
    std_qs.set_nonblocking(true).unwrap();
    let qs_base = format!("http://{qs_addr}");
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(
        AppState::new(Options {
            data_dir: dir.path().join("data"),
            strm_dir: dir.path().join("strm"),
            version: "test".into(),
            quark_endpoints: Endpoints {
                pc: mock_base.clone(),
                pan: mock_base.clone(),
                uop: mock_base,
            },
            disable_auto_sync: true,
        })
        .unwrap(),
    );
    let sig = state.stream_sig("u1");
    let path_for_fid = format!("/s/u1/{sig}/test.mkv");
    let app = build_router(state);
    let l_qs = tokio::net::TcpListener::from_std(std_qs).unwrap();
    tokio::spawn(async move {
        axum::serve(l_qs, app).await.unwrap();
    });

    let hc = reqwest::Client::builder().no_proxy().build().unwrap();
    let r = hc
        .post(format!("{qs_base}/api/account/cookie"))
        .header("x-requested-with", "quarkstrm")
        .header("host", "qstrm.test:28090")
        .json(&json!({"cookie": "Cookie: __pus=good; __kps=x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "cookie setup failed");
    let r = hc
        .put(format!("{qs_base}/api/config"))
        .header("x-requested-with", "quarkstrm")
        .header("host", "qstrm.test:28090")
        .json(&json!({"public_base_url": qs_base, "play_mode": "proxy"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "config setup failed");
    // Cookie 校验依赖初始 mock 请求头 host 不严格，上面 host 已固定

    TestRig {
        base: qs_base,
        path_for_fid,
        stats,
        cfg,
        _dir: dir,
    }
}

fn set_stream_env(nconn: &str, chunk_mb: &str, readahead_mb: &str) {
    // SAFETY: 全部测试通过 ENV_LOCK 串行执行，不会与其它线程并发读写环境变量
    unsafe {
        std::env::set_var("QSTRM_STREAM_PARALLEL", nconn);
        std::env::set_var("QSTRM_STREAM_PARALLEL_CHUNK_MB", chunk_mb);
        std::env::set_var("QSTRM_STREAM_READAHEAD_MB", readahead_mb);
        std::env::set_var("QSTRM_STREAM_ABORT_KBPS", "512");
        std::env::set_var("QSTRM_STREAM_LOG_ALL", "0");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_true_parallel_order_and_link_dedup() {
    let _lock = ENV_LOCK.lock().await;
    set_stream_env("3", "2", "8");
    // 32MiB Range，每连接约 128KiB/25ms ≈ 5MiB/s；3 路应并行跑满并严格按序输出
    let rig = spawn_rig(64 * MIB, 128 * 1024, 25, -1).await;
    let hc = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("{}{}", rig.base, rig.path_for_fid);

    let t0 = Instant::now();
    let resp = hc
        .get(&url)
        .header("range", format!("bytes=0-{}", 32 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 206);
    assert_eq!(
        resp.headers()
            .get("content-length")
            .unwrap()
            .to_str()
            .unwrap(),
        (32 * MIB).to_string()
    );
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.len() as i64, 32 * MIB);
    assert_pattern_range(&body, 0);
    assert!(
        rig.stats.max_active.load(Ordering::SeqCst) >= 3,
        "预期至少 3 路同时在飞的 CDN 连接，实测 max_active={}",
        rig.stats.max_active.load(Ordering::SeqCst)
    );
    let api_calls = rig.stats.download_url_calls.load(Ordering::SeqCst);
    assert!(
        api_calls <= 2,
        "一次播放的直链请求次数应极少，实际 {api_calls}"
    );
    let elapsed = t0.elapsed().as_secs_f64();

    // 测试 4a：直链突然全部 403 失效，多 worker 并发 refresh 应单飞去重，且最终字节仍完整正确
    rig.stats.download_url_calls.store(0, Ordering::SeqCst);
    rig.cfg.expire_v1.store(true, Ordering::SeqCst);
    // 先把缓存里旧的 v=1 清掉不可得（私有），直接靠新请求去 refresh：当前缓存 url 是 v=1
    let resp = hc
        .get(&url)
        .header("range", format!("bytes={}-{}", 4 * MIB, 20 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 206);
    let body2 = resp.bytes().await.unwrap();
    assert_eq!(body2.len() as i64, 16 * MIB);
    assert_pattern_range(&body2, 4 * MIB);
    let refresh_calls = rig.stats.download_url_calls.load(Ordering::SeqCst);
    assert!(
        refresh_calls <= 3,
        "多路并发遇到直链 403 时换链未去重：调了 {refresh_calls} 次 download_url"
    );

    // 测试 4b：Retry-After: 1 生效且不破坏流完整性
    rig.stats.download_url_calls.store(0, Ordering::SeqCst);
    rig.cfg.remaining_429.store(1, Ordering::SeqCst);
    let t1 = Instant::now();
    let resp = hc
        .get(&url)
        .header("range", format!("bytes=0-{}", 4 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 206);
    let b3 = resp.bytes().await.unwrap();
    assert_eq!(b3.len() as i64, 4 * MIB);
    assert_pattern_range(&b3, 0);
    assert!(
        t1.elapsed() >= Duration::from_millis(950),
        "应遵守 Retry-After: 1（封顶 30s）退避后再重试，实际耗时 {:?}",
        t1.elapsed()
    );
    let _ = elapsed;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readahead_window_pauses_and_disconnect_aborts_upstream() {
    let _lock = ENV_LOCK.lock().await;
    set_stream_env("3", "2", "8");
    // 128MiB 文件，单连接限速约 256KiB/15ms ≈ 16MiB/s
    let rig = spawn_rig(128 * MIB, 256 * 1024, 15, -1).await;
    let hc = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let url = format!("{}{}", rig.base, rig.path_for_fid);

    let mut resp = hc.get(&url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    // 先消费 1MiB 模拟播放器起播后暂停
    let mut first_buf = Vec::new();
    while (first_buf.len() as i64) < MIB {
        match resp.chunk().await.unwrap() {
            Some(c) => first_buf.extend_from_slice(&c),
            None => panic!("unexpected EOF before first 1MiB"),
        }
    }
    assert_pattern_range(&first_buf, 0);
    // 等窗口填满后观察静止 1s 期间是否还在持续拉流
    tokio::time::sleep(Duration::from_millis(500)).await;
    let s1 = rig.stats.served_bytes.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1000)).await;
    let s2 = rig.stats.served_bytes.load(Ordering::SeqCst);
    assert!(
        s2 - s1 <= 4 * MIB,
        "客户端暂停 1s 期间不应持续拉流（s1={s1}, s2={s2}, 增量={}MiB）",
        (s2 - s1) as f64 / MIB as f64
    );
    assert!(
        s2 < 64 * MIB,
        "预读窗口应限制在 8MiB 量级（外加在途块），实际已拉 {}MiB",
        s2 as f64 / MIB as f64
    );

    // 恢复读取直到完整收满 128MiB，验证预读背压恢复后字节不重不漏
    let mut rest = Vec::with_capacity((128 * MIB) as usize);
    rest.extend_from_slice(&first_buf);
    while let Some(c) = resp.chunk().await.unwrap() {
        rest.extend_from_slice(&c);
    }
    assert_eq!(rest.len() as i64, 128 * MIB);
    assert_pattern_range(&rest, 0);
    // 等连接自然收尾
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(rig.stats.active.load(Ordering::SeqCst), 0);

    // 客户端读一半直接断开连接：QS 应立即取消上游 CDN 连接，不后台偷跑流量
    let mut resp2 = hc
        .get(&url)
        .header("range", format!("bytes={}-", 32 * MIB))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), 206);
    let mut got = 0i64;
    while got < MIB / 2 {
        if let Some(c) = resp2.chunk().await.unwrap() {
            got += c.len() as i64;
        } else {
            break;
        }
    }
    drop(resp2);
    let mut waited_ms = 0u32;
    while rig.stats.active.load(Ordering::SeqCst) > 0 && waited_ms < 4000 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        waited_ms += 100;
    }
    assert_eq!(
        rig.stats.active.load(Ordering::SeqCst),
        0,
        "客户端断开后上游仍有 {} 条活跃 CDN 连接未关闭",
        rig.stats.active.load(Ordering::SeqCst)
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let d1 = rig.stats.served_bytes.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let d2 = rig.stats.served_bytes.load(Ordering::SeqCst);
    assert_eq!(d1, d2, "客户端断开后后台仍在下载数据");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trickle_slow_worker_does_not_block_others_and_recovers() {
    let _lock = ENV_LOCK.lock().await;
    set_stream_env("3", "2", "8");
    // 6MiB 偏移处首条连接细水长流（约 80KB/s），看门狗 512KB/s 应抓出重连；其他路不受影响
    let marker = 6 * MIB;
    let rig = spawn_rig(48 * MIB, 128 * 1024, 8, marker).await;
    let hc = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    let url = format!("{}{}", rig.base, rig.path_for_fid);

    let t0 = Instant::now();
    let mut resp = hc
        .get(&url)
        .header("range", format!("bytes=0-{}", 24 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 206);

    // 起播后 1.2s 时（客户端暂停读会触发 8MiB 预读窗口停拉，预期拉到 12MiB 左右停住；
    // 但若单路串行卡在 [6,8)MiB 慢块上，按 ~80KB/s 此时最多只到 6.1MiB）
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let max_off_at_12s = rig.stats.max_offset.load(Ordering::SeqCst);
    assert!(
        max_off_at_12s >= 10 * MIB,
        "慢路不应拖死其它并发路：1.2s 时上游最大已拉偏移仅 {}MiB，预期越过 8MiB 到达 >=10MiB",
        max_off_at_12s as f64 / MIB as f64
    );

    let mut all = Vec::with_capacity((24 * MIB) as usize);
    while let Some(c) = resp.chunk().await.unwrap() {
        all.extend_from_slice(&c);
    }
    let dur = t0.elapsed();
    assert_eq!(all.len() as i64, 24 * MIB);
    assert_pattern_range(&all, 0);
    assert!(
        rig.cfg.trickled_once.load(Ordering::SeqCst),
        "预期慢速首连已触发"
    );
    let reqs = rig.stats.range_requests.load(Ordering::SeqCst);
    assert!(
        reqs >= 14,
        "细水长流慢块应被看门狗掐断并发生断点重连（24MiB 最少 12 块 + 1 探测 = 13 次请求，实测 {reqs} 次）"
    );
    // 若不被看门狗掐断重连，24MiB 里含一个 2MiB 块按 80KB/s 会拖超过 25s；这里应在正常秒级完成
    assert!(
        dur < Duration::from_secs(18),
        "慢块重连恢复太慢或未被中断，总耗时 {dur:?}"
    );
}
