use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Method, Request, header},
    response::Response,
    routing::any,
};
use quarkstrm::quark::Endpoints;
use quarkstrm::server::{AppState, Options, build_router};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

const VIDEO: &[u8] = b"0123456789abcdefghij";

struct Env {
    app: Router,
    dir: tempfile::TempDir,
    ranges: Arc<Mutex<Vec<String>>>,
    sort_calls: Arc<Mutex<Vec<String>>>,
}

async fn setup() -> Env {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std_listener.local_addr().unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let base = format!("http://{addr}");
    let ranges = Arc::new(Mutex::new(Vec::<String>::new()));
    let sort_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let mock = mock_quark(base.clone(), ranges.clone(), sort_calls.clone());
    let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();
    tokio::spawn(async move {
        axum::serve(listener, mock).await.unwrap();
    });

    let dir = tempfile::tempdir().unwrap();
    let st = AppState::new(Options {
        data_dir: dir.path().join("data"),
        strm_dir: dir.path().join("strm"),
        version: "test-1".into(),
        quark_endpoints: Endpoints {
            pc: base.clone(),
            pan: base.clone(),
            uop: base,
        },
        disable_auto_sync: true,
    })
    .unwrap();
    Env {
        app: build_router(Arc::new(st)),
        dir,
        ranges,
        sort_calls,
    }
}

async fn req(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
    csrf: bool,
) -> (u16, HeaderMap, Vec<u8>) {
    let mut b = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "qstrm.test:28090");
    if csrf {
        b = b.header("x-requested-with", "quarkstrm");
    }
    let r = match body {
        Some(v) => b
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(v.to_string()))
            .unwrap(),
        None => b.body(Body::empty()).unwrap(),
    };
    let resp: Response = app.clone().oneshot(r).await.unwrap();
    let st = resp.status().as_u16();
    let h = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), 32 * 1024 * 1024)
        .await
        .unwrap()
        .to_vec();
    (st, h, bytes)
}
fn j(b: &[u8]) -> Value {
    serde_json::from_slice(b).unwrap()
}

async fn mock_server_handler(
    req: Request<Body>,
    base: String,
    ranges: Arc<Mutex<Vec<String>>>,
    sort_calls: Arc<Mutex<Vec<String>>>,
) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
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
                .body(Body::from(r#"{"status":401,"code":401}"#))
                .unwrap();
        }
        return ok_json(
            json!({"code":"0","status":200,"success":true,"data":{"nickname":"测试账号","avatar":"a.png","uid":"u1"}}),
        );
    }
    if path == "/1/clouddrive/file/sort" {
        let q: HashMap<String, String> = req.uri().query().unwrap_or("").pipe(|s| {
            url::form_urlencoded::parse(s.as_bytes())
                .into_owned()
                .collect()
        });
        let pdir = q.get("pdir_fid").map(String::as_str).unwrap_or("0");
        sort_calls.lock().unwrap().push(pdir.to_string());
        let dir = |fid: &str, name: &str| json!({"fid":fid,"file_name":name,"dir":true,"file":false,"size":0,"updated_at":1700000000000i64});
        let vid = |fid: &str, name: &str| json!({"fid":fid,"file_name":name,"dir":false,"file":true,"size":20,"updated_at":1700000001000i64});
        if pdir == "d_risk_bad" {
            return ok_json(json!({"code":429,"status":429,"message":"too many requests"}));
        }
        let list = match pdir {
            "0" => vec![
                dir("d_tv", "电视剧"),
                dir("d_movie", "电影"),
                dir("d_cat", "分类库"),
            ],
            "d_tv" => vec![dir("d_drama", "庆余年"), dir("d_drama2", "繁花")],
            "d_cat" => vec![dir("d_mid", "国产")],
            "d_mid" => vec![dir("d_drama", "庆余年")],
            "d_drama" => vec![vid("f1", "01.mp4"), vid("f2", "第02集.mp4")],
            "d_drama2" => vec![vid("f9", "01.mkv")],
            "d_movie" => vec![vid("f3", "流浪地球.mp4")],
            "d_perf" => vec![dir("d_big", "大目录"), dir("d_small", "小目录")],
            "d_big" => (0..120)
                .map(|i| vid(&format!("vb{i}"), &format!("v{i:03}.mp4")))
                .collect(),
            "d_small" => vec![
                vid("s1", "01.mp4"),
                vid("s2", "02.mp4"),
                vid("s3", "03.mp4"),
                dir("d_subx", "子季目录"),
            ],
            "d_subx" => vec![vid("sx1", "01.mp4")],
            "d_risk" => vec![dir("d_risk_bad", "限流子库"), dir("d_risk_ok", "正常子库")],
            "d_risk_ok" => vec![
                vid("rk1", "1.mp4"),
                vid("rk2", "2.mp4"),
                vid("rk3", "3.mp4"),
            ],
            _ => vec![],
        };
        let size: usize = q.get("_size").and_then(|s| s.parse().ok()).unwrap_or(100);
        let page: usize = q
            .get("_page")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1)
            .max(1);
        let total_all = list.len();
        let start = (page - 1).saturating_mul(size);
        let page_items: Vec<Value> = if start >= total_all {
            Vec::new()
        } else {
            list[start..std::cmp::min(start + size, total_all)].to_vec()
        };
        return ok_json(
            json!({"code":0,"status":200,"data":{"list":page_items,"total":total_all}}),
        );
    }
    if path == "/1/clouddrive/file/download" {
        let b = to_bytes(req.into_body(), 1024).await.unwrap();
        let v: Value = serde_json::from_slice(&b).unwrap();
        let fid = v["fids"][0].as_str().unwrap_or("");
        return ok_json(json!({"code":0,"data":[{"download_url":format!("{base}/cdn/{fid}")}]}));
    }
    if path == "/1/clouddrive/file/rename" || path == "/1/clouddrive/file/delete" {
        return ok_json(json!({"code":0,"status":200,"data":{}}));
    }
    if let Some(fid) = path.strip_prefix("/cdn/") {
        if method == Method::HEAD {
            return Response::builder().status(403).body(Body::empty()).unwrap();
        }
        let range = req
            .headers()
            .get("range")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        ranges.lock().unwrap().push(format!("{fid}:{range}"));
        if range.is_empty() {
            return Response::builder()
                .status(200)
                .header("content-type", "video/mp4")
                .header("content-length", VIDEO.len().to_string())
                .body(Body::from(VIDEO))
                .unwrap();
        }
        let spec = range.trim_start_matches("bytes=");
        if let Some(tail) = spec.strip_prefix('-') {
            let n: usize = tail.parse().unwrap_or(0);
            let start = VIDEO.len().saturating_sub(n);
            return ranged(start as i64, VIDEO.len() as i64 - 1, &VIDEO[start..]);
        }
        let (a, b) = spec.split_once('-').unwrap_or(("0", ""));
        let start: i64 = a.parse().unwrap_or(0);
        if start >= VIDEO.len() as i64 {
            return Response::builder()
                .status(416)
                .header("content-range", format!("bytes */{}", VIDEO.len()))
                .body(Body::empty())
                .unwrap();
        }
        let req_end: i64 = if b.is_empty() {
            VIDEO.len() as i64 - 1
        } else {
            b.parse().unwrap_or(0)
        };
        // 模拟夸克对超出文件末尾封闭区间的特殊行为：返回 200 全文件，迫使客户端发严格界内区间
        if req_end >= VIDEO.len() as i64 {
            return Response::builder()
                .status(200)
                .body(Body::from(VIDEO))
                .unwrap();
        }
        return ranged(start, req_end, &VIDEO[start as usize..=req_end as usize]);
    }
    Response::builder()
        .status(404)
        .body(Body::from("nf"))
        .unwrap()
}
fn ranged(start: i64, end: i64, body: &[u8]) -> Response {
    Response::builder()
        .status(206)
        .header("content-type", "video/mp4")
        .header(
            "content-range",
            format!("bytes {start}-{end}/{}", VIDEO.len()),
        )
        .header("content-length", body.len().to_string())
        .body(Body::from(body.to_vec()))
        .unwrap()
}
fn ok_json(v: Value) -> Response {
    Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(Body::from(v.to_string()))
        .unwrap()
}
fn mock_quark(
    base: String,
    ranges: Arc<Mutex<Vec<String>>>,
    sort_calls: Arc<Mutex<Vec<String>>>,
) -> Router {
    let h = move |req: Request<Body>| {
        let b = base.clone();
        let r = ranges.clone();
        let sc = sort_calls.clone();
        async move { mock_server_handler(req, b, r, sc).await }
    };
    Router::new().fallback(any(h))
}
trait Pipe: Sized {
    fn pipe<R>(self, f: impl FnOnce(Self) -> R) -> R {
        f(self)
    }
}
impl<T> Pipe for T {}

#[tokio::test]
async fn full_http_strm_stream_rename_and_scrape_contract() {
    let e = setup().await;
    let (st, _, body) = req(&e.app, Method::GET, "/", None, false).await;
    assert_eq!(st, 200);
    assert!(String::from_utf8_lossy(&body).contains("QuarkStrm"));

    let (st, _, _) = req(&e.app, Method::POST, "/api/scan", Some(json!({})), false).await;
    assert_eq!(st, 403, "无自定义头写请求应被 CSRF 防护拒绝");

    let base_url = "http://qstrm.test:28090";
    let (st, _, b) = req(
        &e.app,
        Method::PUT,
        "/api/config",
        Some(json!({"public_base_url":base_url,"play_mode":"proxy","scan_interval_min":30})),
        true,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    for bad in [
        json!({"play_mode":"bad"}),
        json!({"scan_interval_min":2000}),
        json!({"strm_dir":"relative/path"}),
        json!({"jellyfin_notify":true}),
    ] {
        assert_eq!(
            req(&e.app, Method::PUT, "/api/config", Some(bad), true)
                .await
                .0,
            400
        );
    }

    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/account/cookie",
            Some(json!({"cookie":"__pus=bad"})),
            true
        )
        .await
        .0,
        400
    );
    let (st, _, b) = req(
        &e.app,
        Method::POST,
        "/api/account/cookie",
        Some(json!({"cookie":"Cookie: __pus=good; __kps=x"})),
        true,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert_eq!(j(&b)["account"]["nickname"], "测试账号");

    let sort_count = |fid: &str| {
        e.sort_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|x| x.as_str() == fid)
            .count()
    };
    let total_sort = || e.sort_calls.lock().unwrap().len();

    // /api/files 主请求不再同步拉取子文件夹文件数：冷缓存下 file_count 为 null，秒开主列表
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=0", None, false).await;
    assert_eq!(j(&b)["level2"], true);
    let find_entry = |b: &[u8], fid: &str| -> Value {
        let v = j(b);
        v["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["fid"] == fid)
            .unwrap()
            .clone()
    };
    assert_eq!(find_entry(&b, "d_movie")["file_count"], Value::Null);
    assert_eq!(find_entry(&b, "d_tv")["file_count"], Value::Null);

    // 分批补数接口返回准确文件数；随后主请求从缓存直接带出 file_count
    let (st, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=0",
        None,
        false,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let c0 = j(&b);
    assert_eq!(c0["counts"]["d_movie"], 1);
    assert_eq!(c0["counts"]["d_tv"], 0);
    assert_eq!(c0["counts"]["d_cat"], 0);
    assert_eq!(c0["remaining"], 0);
    assert_eq!(c0["cooldown"], false);
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=0", None, false).await;
    assert_eq!(find_entry(&b, "d_movie")["file_count"], 1);
    assert_eq!(find_entry(&b, "d_tv")["file_count"], 0);

    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_drama", None, false).await;
    assert_eq!(j(&b)["level2"], false);
    assert_eq!(j(&b)["entries"][0]["file_count"], Value::Null);
    assert_eq!(j(&b)["entries"][0]["size"], 20);
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_tv", None, false).await;
    assert_eq!(j(&b)["level2"], true);
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_tv",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["counts"]["d_drama"], 2);
    assert_eq!(j(&b)["counts"]["d_drama2"], 1);
    assert_eq!(j(&b)["remaining"], 0);
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_tv", None, false).await;
    assert_eq!(find_entry(&b, "d_drama")["file_count"], 2);
    assert_eq!(find_entry(&b, "d_drama2")["file_count"], 1);
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_cat", None, false).await;
    assert_eq!(j(&b)["level2"], false);
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_cat",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["counts"]["d_mid"], 0);
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_cat", None, false).await;
    assert_eq!(find_entry(&b, "d_mid")["file_count"], 0);
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files?fid=d_tv&probe=0",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["level2"], false);
    assert_eq!(j(&b)["entries"][0]["file_count"], Value::Null);

    // 性能与准确性验证：120 条大目录在 level2 探测中只拉第 1 页（1 次请求而非全量分页），
    // 分批统计再拉全两页得到精确 120 文件；小目录含 3 文件 + 1 子文件夹 → file_count=3 不含子文件夹。
    let (st, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_perf", None, false).await;
    assert_eq!(st, 200);
    assert_eq!(j(&b)["level2"], true);
    assert_eq!(
        sort_count("d_big"),
        1,
        "level2 第1页快路径应只请求 1 页 d_big，不应翻全 120 条"
    );

    // limit=1 小批次：第一次只补一个子目录，返回 remaining=1；第二次补齐剩余并带出缓存值
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_perf&limit=1",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["counts"]["d_big"], 120);
    assert_eq!(j(&b)["remaining"], 1);
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_perf&limit=1",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["counts"]["d_big"], 120);
    assert_eq!(j(&b)["counts"]["d_small"], 3, "文件数不含子文件夹");
    assert_eq!(j(&b)["remaining"], 0);

    // 缓存新鲜期（10 分钟）内再次请求零新增夸克 /file/sort 请求
    let before_cache_hit = total_sort();
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_perf",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["counts"]["d_big"], 120);
    assert_eq!(
        total_sort(),
        before_cache_hit,
        "缓存命中不应再调用夸克列表接口"
    );

    // level2 目录级缓存命中后重复进入同一目录零子目录探测请求
    let before_lvl2_hit = total_sort();
    let (_, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_perf", None, false).await;
    assert_eq!(j(&b)["level2"], true);
    assert_eq!(
        total_sort(),
        before_lvl2_hit + 1,
        "重复进入仅拉主目录自身 1 次列表，不再探测子目录"
    );

    // 风控/限流防护：子目录返回 429 时主列表照常 200 秒开（level2 依然判定 true），
    // 补数接口标记 cooldown=true 停止自动重试，冷却期内重复请求不再打失败的子目录接口。
    let (st, _, b) = req(&e.app, Method::GET, "/api/files?fid=d_risk", None, false).await;
    assert_eq!(st, 200);
    assert_eq!(j(&b)["level2"], true);
    // 首次补数触发 429 → cooldown=true、remaining=0，失败子目录确实被请求过至少 1 次
    // （level2 阶段若已被正常子目录短路取消排队中的 429 探测，则其请求数可为 0，属正常的省请求行为）
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_risk",
        None,
        false,
    )
    .await;
    assert_eq!(j(&b)["cooldown"], true);
    assert_eq!(j(&b)["remaining"], 0);
    let bad_calls_after_batch = sort_count("d_risk_bad");
    assert!(bad_calls_after_batch >= 1, "首次补数应实际请求过限流子目录");
    let (_, _, b) = req(
        &e.app,
        Method::GET,
        "/api/files/file-counts?fid=d_risk",
        None,
        false,
    )
    .await;
    assert_eq!(
        sort_count("d_risk_bad"),
        bad_calls_after_batch,
        "失败冷却期内不得重复请求限流子目录"
    );
    assert_eq!(j(&b)["remaining"], 0);

    let (st, _, b) = req(
        &e.app,
        Method::POST,
        "/api/libraries",
        Some(json!({"fid":"d_tv","path":"/电视剧","trail":[{"fid":"d_tv","name":"电视剧"}]})),
        true,
    )
    .await;
    assert_eq!(st, 201);
    let lib = j(&b);
    let lib_id = lib["id"].as_str().unwrap();
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/libraries",
            Some(json!({"fid":"d_tv","path":"/电视剧"})),
            true
        )
        .await
        .0,
        409
    );
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/libraries/reorder",
            Some(json!({"ids":[lib_id,"no-such"]})),
            true
        )
        .await
        .0,
        200
    );

    let (st, _, b) = req(
        &e.app,
        Method::POST,
        &format!("/api/libraries/{lib_id}/scan"),
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert_eq!(j(&b)["summary"]["added"], 3);
    assert!(
        e.dir.path().join("strm/电视剧/01.strm").exists()
            || walk_strm_count(&e.dir.path().join("strm")) >= 3
    );

    // 播放流：直接按 HMAC 生成 URL，校验签名、Range、HEAD 和单次观看去重
    let dir = tempfile::tempdir().unwrap();
    drop(dir);
    let (st, _, b) = req(
        &e.app,
        Method::GET,
        "/api/stream-url?fid=f1&name=01.mp4",
        None,
        false,
    )
    .await;
    assert_eq!(st, 200);
    let surl = j(&b)["url"].as_str().unwrap().to_string();
    let u = url::Url::parse(&surl).unwrap();
    let spath = format!("{}?{}", u.path(), u.query().unwrap_or(""))
        .trim_end_matches('?')
        .to_string();
    assert_eq!(
        req(
            &e.app,
            Method::GET,
            "/s/f1/000000000000000000000000/01.mp4",
            None,
            false
        )
        .await
        .0,
        403
    );
    let (st, h, body) = req(&e.app, Method::GET, &spath, None, false).await;
    assert_eq!(st, 200);
    assert_eq!(&body[..], b"0123456789abcdefghij");
    assert_eq!(h.get("content-length").unwrap(), "20");
    for (rng, want, cr) in [
        ("bytes=-2", "ij", "bytes 18-19/20"),
        ("bytes=14-100", "efghij", "bytes 14-19/20"),
        ("bytes=6-", "6789abcdefghij", "bytes 6-19/20"),
        ("bytes=0-4", "01234", "bytes 0-4/20"),
    ] {
        let r = e
            .app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(&spath)
                    .header("range", rng)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), 206, "range={rng}");
        assert_eq!(r.headers().get("content-range").unwrap(), cr);
        let b = to_bytes(r.into_body(), 1024).await.unwrap();
        assert_eq!(std::str::from_utf8(&b).unwrap(), want);
    }
    // 范围请求
    let r1 = Request::builder()
        .method(Method::GET)
        .uri(&spath)
        .header("range", "bytes=6-13")
        .body(Body::empty())
        .unwrap();
    let r = e.app.clone().oneshot(r1).await.unwrap();
    assert_eq!(r.status(), 206);
    let body = to_bytes(r.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"6789abcd");
    // HEAD 探测
    let rh = e
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(&spath)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rh.status(), 200);
    assert_eq!(rh.headers().get("content-length").unwrap(), "20");
    // 所有代理区间都应为严格封闭 Range，绝不发 bytes=N- 开放区间
    {
        let rs = e.ranges.lock().unwrap();
        assert!(!rs.is_empty());
        for r in rs.iter() {
            let r = r.split_once(':').unwrap().1;
            if !r.is_empty() && r.starts_with("bytes=") {
                assert!(r.contains('-') && !r.ends_with('-'), "开放区间: {r}");
            }
        }
    }
    let plays = req(&e.app, Method::GET, "/api/config", None, false).await;
    assert_eq!(
        j(&plays.2)["recent_plays"].as_array().unwrap().len(),
        1,
        "同一观看的探测+分段请求应归并为一条"
    );

    // 智能重命名与撤销
    let (st, _, b) = req(
        &e.app,
        Method::POST,
        "/api/rename/preview",
        Some(json!({"fid":"d_drama","folder_name":"庆余年"})),
        true,
    )
    .await;
    assert_eq!(st, 200);
    let items = j(&b)["plan"]["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 2);
    let target = items.iter().find(|x| x["fid"] == "f1").unwrap();
    let new_name = target["new_name"].as_str().unwrap();
    let (st, _, b) = req(&e.app, Method::POST, "/api/rename/apply", Some(json!({"folder_fid":"d_drama","series":"庆余年","items":[{"fid":"f1","dir_fid":"d_drama","old_name":"01.mp4","new_name":new_name}]})), true).await;
    assert_eq!(st, 200);
    assert_eq!(j(&b)["ok"], 1);
    let bid = j(&b)["batch_id"].as_str().unwrap().to_string();
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/rename/undo",
            Some(json!({"id":bid})),
            true
        )
        .await
        .0,
        200
    );
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/rename/undo",
            Some(json!({"id":bid})),
            true
        )
        .await
        .0,
        400
    );

    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/files/rename",
            Some(json!({"fid":"f5","old_name":"x.mp4","new_name":"a/b.mp4","is_dir":false})),
            true
        )
        .await
        .0,
        400
    );
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/files/delete",
            Some(json!({"fids":[]})),
            true
        )
        .await
        .0,
        400
    );

    // 刮削 API 状态码契约
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/scrape/run",
            Some(json!({})),
            true
        )
        .await
        .0,
        412
    );
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/scrape/cleanup",
            Some(json!({})),
            true
        )
        .await
        .0,
        400
    );
    req(
        &e.app,
        Method::PUT,
        "/api/config",
        Some(json!({"scrape_api_key":"fake-key"})),
        true,
    )
    .await;
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/scrape/match",
            Some(json!({"key":"TVs/x","tmdb_id":-1})),
            true
        )
        .await
        .0,
        400
    );
    assert_eq!(
        req(
            &e.app,
            Method::POST,
            "/api/scrape/refresh",
            Some(json!({"key":"Other/不存在"})),
            true
        )
        .await
        .0,
        404
    );

    // 302 直连模式
    assert_eq!(
        req(
            &e.app,
            Method::PUT,
            "/api/config",
            Some(json!({"play_mode":"redirect"})),
            true
        )
        .await
        .0,
        200
    );
    req(
        &e.app,
        Method::POST,
        "/api/plays/clear",
        Some(json!({})),
        true,
    )
    .await;
    let (st, h, _) = req(&e.app, Method::GET, &spath, None, false).await;
    assert_eq!(st, 302);
    assert!(
        h.get("location")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("/cdn/f1")
    );
}

fn walk_strm_count(p: &std::path::Path) -> usize {
    let mut n = 0;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            if e.path().is_dir() {
                n += walk_strm_count(&e.path());
            } else if e.path().extension().is_some_and(|x| x == "strm") {
                n += 1;
            }
        }
    }
    n
}
