use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;
use trackdock_api::{build_router, AppState};
use trackdock_core::{MetadataStore, TrackdockConfig};
use trackdock_store_sqlite::SqliteStore;
use trackdock_worker::ShardedIngestDispatcher;
use uuid::Uuid;

async fn setup_app_with_auth(require_auth: bool) -> (axum::Router, String, Uuid) {
    let store = Arc::new(
        SqliteStore::open_in_memory()
            .await
            .expect("sqlite in-memory")
            .with_anonymous_dashboard(!require_auth),
    );
    let client = store
        .ensure_default_project()
        .await
        .expect("default project");

    let config = TrackdockConfig::from_lookup(|k| {
        if !require_auth && k == "TRACKDOCK_REQUIRE_AUTH" {
            Some("false".to_string())
        } else {
            None
        }
    })
    .expect("default l0 config");

    let dispatcher = ShardedIngestDispatcher::spawn_with_meta(
        store.clone(),
        Some(store.clone()),
        2,
        1024,
        100,
        Duration::from_millis(25),
    );

    let cache = trackdock_api::cache::build_cache(&config.cache);
    let realtime =
        trackdock_api::realtime::build_realtime_broker(&config.queue, &dispatcher).await;

    let auth_secret = trackdock_api::resolve_or_create_auth_secret(&(store.clone() as Arc<dyn MetadataStore>))
        .await
        .expect("auth secret");

    let crawler_ranges = trackdock_ingest::CrawlerRanges::default();
    crawler_ranges
        .update(
            &["OAI-SearchBot"],
            br#"{"prefixes":[{"ipv4Prefix":"192.0.2.0/24"},{"ipv6Prefix":"2001:db8::/48"}]}"#,
        )
        .unwrap();
    let router = build_router(AppState {
        config: Arc::new(config),
        meta: store.clone(),
        events: store,
        dispatcher,
        geoip: trackdock_ingest::GeoIpResolver::disabled(),
        asn: Default::default(),
        crawler_ranges,
        cache,
        realtime,
        auth_secret,
    });

    (router, client.client_id, client.project_id)
}

async fn setup_app() -> (axum::Router, String, Uuid) {
    setup_app_with_auth(false).await
}

async fn send_json(
    router: &axum::Router,
    method: Method,
    uri: &str,
    client_id: &str,
    content_type: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("trackdock-client-id", client_id);
    if !content_type.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    let body_bytes = match body {
        Some(v) => serde_json::to_vec(&v).unwrap(),
        None => Vec::new(),
    };
    let req = builder.body(Body::from(body_bytes)).unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, parsed)
}

#[tokio::test]
async fn anonymous_dashboard_uses_a_separate_client_from_the_sdk() {
    let (app, cid, _) = setup_app().await;
    let (_, projects) = send_json(&app, Method::GET, "/v1/projects", "", "", None).await;
    let project = &projects["projects"][0];
    assert_eq!(project["default_client_id"], cid);
    let sdk = project["sdk_client_id"].as_str().expect("SDK write client");
    assert_ne!(sdk, cid);
    let (status, _) = send_json(&app, Method::GET, "/v1/clients", sdk, "", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, clients) = send_json(&app, Method::GET, "/v1/clients", &cid, "", None).await;
    assert_eq!(status, StatusCode::OK);
    let root = clients["clients"]
        .as_array()
        .unwrap()
        .iter()
        .find(|client| client["client_id"] == cid)
        .unwrap();
    let rotate = format!("/v1/clients/{}/rotate", root["id"].as_str().unwrap());
    let (status, _) = send_json(&app, Method::POST, &rotate, &cid, "", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let write = clients["clients"]
        .as_array()
        .unwrap()
        .iter()
        .find(|client| client["client_id"] == sdk)
        .unwrap();
    assert_eq!(write["mode"], "write");

    let path = format!("/v1/clients/{}", write["id"].as_str().unwrap());
    let (status, _) = send_json(
        &app,
        Method::PATCH,
        &path,
        &cid,
        "application/json",
        Some(json!({"disabled":true, "expires_at":null, "cors_origins":[]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (_, projects) = send_json(&app, Method::GET, "/v1/projects", "", "", None).await;
    assert_eq!(projects["projects"][0]["default_client_id"], cid);
    assert_eq!(
        projects["projects"][0].get("sdk_client_id"),
        Some(&Value::Null)
    );
}

#[tokio::test]
async fn reports_duplicate_event_ids_without_counting_retries() {
    let (app, cid, _) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();
    let events = json!([
        {"type":"revenue","payload":{"eventId":"synth_purchase_1","timestamp":now - 2_000,"revenue":12,"currency":"USD"}},
        {"type":"revenue","payload":{"eventId":"synth_purchase_1","timestamp":now - 1_000,"revenue":24,"currency":"USD"}},
        {"type":"track","payload":{"eventId":"synth_purchase_1","timestamp":now,"name":"synth_signup"}},
        {"type":"track","payload":{"timestamp":now,"name":"synth_confirmation"}}
    ]);
    let (status, reply) = send_json(&app, Method::POST, "/track", &cid, "application/json", Some(events)).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(reply, json!({"accepted":3,"duplicates":1}));
    let mut count = 0;
    for _ in 0..20 {
        let (status, page) = send_json(&app, Method::POST, "/v1/query/events", &cid, "application/json", Some(json!({
            "range":{"start_ms":now-10_000,"end_ms":now+10_000}, "limit":10
        }))).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        let rows = page["events"].as_array().unwrap();
        count = rows.len();
        if count >= 3 {
            let purchase = rows.iter().find(|row| row["name"] == "$revenue").unwrap();
            assert_eq!(purchase["revenue"], 12.0);
            assert_eq!(purchase["created_at_ms"], now - 2_000);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(count, 3);
}

#[tokio::test]
async fn event_ids_are_isolated_by_verified_ingest_credentials() {
    let (app, cid, _) = setup_app().await;
    let (status, key) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &cid,
        "application/json",
        Some(json!({"name":"Synthetic reporter","mode":"write"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let client = key["client"]["client_id"].as_str().unwrap();
    let secret = key["client_secret"].as_str().unwrap();
    let event = json!({"type":"track","payload":{
        "name":"synth_signup","eventId":"synth_signup_1","source":"server"
    }});

    let (status, reply) = send_json(
        &app,
        Method::POST,
        "/track",
        client,
        "application/json",
        Some(event.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(reply, json!({"accepted": 1}));

    for (header, credential, expected_status, expected_reply) in [
        (
            "openpanel-client-secret",
            secret,
            StatusCode::ACCEPTED,
            Some(json!({"accepted": 1})),
        ),
        (
            "trackdock-client-secret",
            "synthetic-invalid",
            StatusCode::UNAUTHORIZED,
            None,
        ),
        (
            "trackdock-client-secret",
            secret,
            StatusCode::ACCEPTED,
            Some(json!({"accepted": 0, "duplicates": 1})),
        ),
    ] {
        let request = Request::post("/track")
            .header("trackdock-client-id", client)
            .header(header, credential)
            .body(Body::from(event.to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), expected_status);
        if let Some(expected) = expected_reply {
            let reply: Value = serde_json::from_slice(
                &response.into_body().collect().await.unwrap().to_bytes(),
            )
            .unwrap();
            assert_eq!(reply, expected);
        }
    }
}

#[tokio::test]
async fn end_to_end_ingest_sessions_queries_export_and_gdpr() {
    let (app, cid, _pid) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let t0 = now_ms - 180_000;
    let t1 = now_ms - 60_000;
    let t2 = now_ms - 30_000;

    // 1. Send zero-preflight text/plain batch simulating browser sendBeacon:
    // anonymous screen_view -> identify -> signup -> increment counter
    let batch = json!([
        {
            "type": "track",
            "payload": {
                "name": "screen_view",
                "deviceId": "synth_dev_alpha",
                "asn": "AS64500",
                "network_provider": "Untrusted",
                "path": "/pricing",
                "referrer": "https://chatgpt.com/",
                "timestamp": t0,
                "properties": { "plan": "pro", "seats": 5 }
            }
        },
        {
            "type": "identify",
            "payload": {
                "deviceId": "synth_dev_alpha",
                "profileId": "synth_user_alpha",
                "email": "alpha@example.test",
                "timestamp": t1,
                "properties": { "tier": "pro" }
            }
        },
        {
            "type": "track",
            "payload": {
                "name": "signup",
                "deviceId": "synth_dev_alpha",
                "profileId": "synth_user_alpha",
                "path": "/signup",
                "timestamp": t2,
                "properties": { "plan": "pro", "seats": 5 }
            }
        },
        {
            "type": "increment",
            "payload": {
                "profileId": "synth_user_alpha",
                "property": "logins",
                "value": 3,
                "timestamp": t2
            }
        }
    ]);

    let (status, body) = send_json(&app, Method::POST, "/track", &cid, "text/plain", Some(batch)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body={body}");
    assert_eq!(body["accepted"], 4);

    // Wait for sharded worker flush
    tokio::time::sleep(Duration::from_millis(120)).await;

    let range = json!({
        "start_ms": t0 - 60_000,
        "end_ms": now_ms + 60_000,
        "timezone": "UTC"
    });

    // 2. Metrics with JSON property filter + stitched 30m session duration
    let (status, metrics) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "project_id": Uuid::nil(),
            "range": range,
            "filters": [
                { "field": { "kind": "prop", "name": "plan" }, "op": "eq", "value": "pro" }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "metrics={metrics}");
    assert_eq!(metrics["total_events"], 2);
    assert_eq!(
        metrics["unique_visitors"], 1,
        "anonymous + identified visitor must count as 1 unique visitor: {metrics}"
    );
    assert_eq!(metrics["total_sessions"], 1);
    assert!(
        metrics["avg_session_duration_ms"].as_f64().unwrap() >= 149_000.0,
        "expected stitched session duration ~150s, got {metrics}"
    );

    // 3. Funnel query (screen_view -> signup within 10 minutes)
    let (status, funnel) = send_json(
        &app,
        Method::POST,
        "/v1/query/funnel",
        &cid,
        "application/json",
        Some(json!({
            "project_id": Uuid::nil(),
            "range": range,
            "steps": [
                { "label": "View Pricing", "event_name": "screen_view", "filters": [] },
                { "label": "Signed Up", "event_name": "signup", "filters": [] }
            ],
            "window_seconds": 600,
            "order": "loose"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "funnel={funnel}");
    assert_eq!(funnel["steps"][0]["users"], 1);
    assert_eq!(
        funnel["steps"][1]["users"], 1,
        "anonymous screen_view should stitch via identity_map to identified signup: {funnel}"
    );
    assert!((funnel["steps"][1]["conversion_rate"].as_f64().unwrap() - 100.0).abs() < 0.01);

    // 4. Retention query
    let (status, ret) = send_json(
        &app,
        Method::POST,
        "/v1/query/retention",
        &cid,
        "application/json",
        Some(json!({
            "project_id": Uuid::nil(),
            "range": range,
            "start_event": { "label": "View", "event_name": "screen_view", "filters": [] },
            "return_event": { "label": "Signup", "event_name": "signup", "filters": [] },
            "period": "day",
            "periods": 3
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "retention={ret}");
    assert!(!ret["cohorts"].as_array().unwrap().is_empty());

    // 5. Profile timeline stitches anonymous history & returns counter
    let (status, timeline) = send_json(
        &app,
        Method::GET,
        "/v1/query/profiles/synth_user_alpha/timeline?include_anonymous=true&limit=20",
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "timeline={timeline}");
    assert_eq!(timeline["events"].as_array().unwrap().len(), 2);
    for event in timeline["events"].as_array().unwrap() {
        assert_eq!(event["asn"], "");
        assert_eq!(event["network_provider"], "");
    }
    assert_eq!(timeline["counters"][0][0], "logins");
    assert_eq!(timeline["counters"][0][1], 3.0);

    // 6. Export NDJSON
    let export_uri = format!(
        "/v1/export/events?start_ms={}&end_ms={}&limit=10",
        t0 - 60_000,
        now_ms + 60_000
    );
    let req = Request::builder()
        .method(Method::GET)
        .uri(&export_uri)
        .header("trackdock-client-id", &cid)
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(ct.starts_with("application/x-ndjson"));
    let ndjson_text = String::from_utf8(
        resp.into_body().collect().await.unwrap().to_bytes().to_vec(),
    )
    .unwrap();
    let lines: Vec<&str> = ndjson_text.lines().collect();
    assert_eq!(lines.len(), 2);
    for line in lines {
        let parsed: Value = serde_json::from_str(line).expect("valid json line");
        assert!(parsed["event_id"].is_string());
    }

    // 7. GDPR Delete Profile wipes both identified and aliased device events
    let (status, del) = send_json(
        &app,
        Method::DELETE,
        "/v1/profiles/synth_user_alpha",
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "del={del}");
    assert_eq!(del["deleted_events"], 2);

    let (status, after_timeline) = send_json(
        &app,
        Method::GET,
        "/v1/query/profiles/synth_user_alpha/timeline",
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(after_timeline["events"].as_array().unwrap().len(), 0);
    assert_eq!(after_timeline["counters"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn geo_crawler_ingest_and_summary_endpoint() {
    let (app, cid, _pid) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();

    let payload = json!({
        "hits": [
            {
                "path": "/docs/quickstart",
                "client_ip": "192.0.2.5",
                "verification": "verified",
                "network": "AS64500 Synthetic",
                "status_code": 200,
                "latency_ms": 42,
                "user_agent": "Mozilla/5.0 (compatible; OAI-SearchBot/1.0; +https://openai.com/searchbot)",
                "timestamp": now_ms - 10_000
            },
            {
                "path": "/pricing",
                "status_code": 503,
                "latency_ms": 180,
                "user_agent": "Mozilla/5.0 (compatible; PerplexityBot/1.0)",
                "timestamp": now_ms - 5_000
            },
            {
                "path": "/ignored-human",
                "status_code": 200,
                "user_agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/130.0"
            }
        ]
    });

    let (status, ingest_res) = send_json(
        &app,
        Method::POST,
        "/v1/ingest/crawlers",
        &cid,
        "application/json",
        Some(payload),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "res={ingest_res}");
    assert_eq!(ingest_res["accepted"], 2);
    assert_eq!(ingest_res["ignored"], 1);

    tokio::time::sleep(Duration::from_millis(120)).await;

    let (status, summary) = send_json(
        &app,
        Method::POST,
        "/v1/geo/crawlers/summary",
        &cid,
        "application/json",
        Some(json!({
            "range": {
                "start_ms": now_ms - 60_000,
                "end_ms": now_ms + 60_000,
                "timezone": "UTC"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "summary={summary}");
    assert_eq!(summary["total_hits"], 2);
    assert_eq!(summary["error_hits"], 1);
    assert_eq!(summary["by_bot"].as_array().unwrap().len(), 2);
    let rows = summary["by_source"].as_array().expect("source breakdown");
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r["verification"] == "unverified" && r["network"] == ""));
    assert!(!summary.to_string().contains("192.0.2.5"));
}

#[tokio::test]
async fn geo_pages_matrix_trends_and_path_detail_endpoints() {
    let (app, cid, _pid) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();

    // 1. Ingest AI crawler hits on /docs/quickstart (ok) and /pricing (blocked 403)
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/v1/ingest/crawlers",
        &cid,
        "application/json",
        Some(json!({
            "hits": [
                {
                    "path": "/docs/quickstart",
                    "status_code": 200,
                    "latency_ms": 35,
                    "user_agent": "Mozilla/5.0 (compatible; OAI-SearchBot/1.0)",
                    "timestamp": now_ms - 30_000
                },
                {
                    "path": "/pricing",
                    "status_code": 403,
                    "latency_ms": 15,
                    "user_agent": "Mozilla/5.0 (compatible; PerplexityBot/1.0)",
                    "timestamp": now_ms - 20_000
                }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // 2. Track an AI-referred session landing on /docs/quickstart followed by a conversion & revenue
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!([
            {
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "profileId": "synth_geo_buyer",
                    "path": "/docs/quickstart",
                    "referrer": "https://chatgpt.com/",
                    "timestamp": now_ms - 15_000
                }
            },
            {
                "type": "track",
                "payload": {
                    "name": "signup",
                    "profileId": "synth_geo_buyer",
                    "path": "/signup",
                    "referrer": "https://chatgpt.com/",
                    "timestamp": now_ms - 10_000
                }
            },
            {
                "type": "revenue",
                "payload": {
                    "profileId": "synth_geo_buyer",
                    "path": "/checkout",
                    "revenue": 49.0,
                    "currency": "USD",
                    "timestamp": now_ms - 5_000
                }
            }
        ])),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(160)).await;

    let range = json!({
        "start_ms": now_ms - 3_600_000,
        "end_ms": now_ms + 60_000,
        "timezone": "UTC"
    });

    // 3. Query /v1/geo/pages
    let (status, matrix) = send_json(
        &app,
        Method::POST,
        "/v1/geo/pages",
        &cid,
        "application/json",
        Some(json!({ "range": range, "limit": 20 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "matrix={matrix}");
    let pages = matrix["pages"].as_array().expect("pages array");
    let docs = pages
        .iter()
        .find(|p| p["path"] == "/docs/quickstart")
        .expect("docs row");
    assert_eq!(docs["crawler_hits"], 1);
    assert_eq!(docs["ai_sessions"], 1);
    assert_eq!(docs["status"], "performing");
    assert_eq!(docs["ai_revenue_events"], 1);
    assert_eq!(docs["ai_revenue"], 49.0);

    let pricing = pages
        .iter()
        .find(|p| p["path"] == "/pricing")
        .expect("pricing row");
    assert_eq!(pricing["status"], "blocked");

    // 4. Query /v1/geo/trends
    let (status, trends) = send_json(
        &app,
        Method::POST,
        "/v1/geo/trends",
        &cid,
        "application/json",
        Some(json!({ "range": range, "bucket": "hour" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "trends={trends}");
    let si_sum: f64 = trends["search_index_hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["value"].as_f64())
        .sum();
    let ai_sum: f64 = trends["ai_sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["value"].as_f64())
        .sum();
    assert_eq!(si_sum, 2.0);
    assert_eq!(ai_sum, 1.0);

    // 5. Query /v1/geo/pages/detail
    let (status, detail) = send_json(
        &app,
        Method::POST,
        "/v1/geo/pages/detail",
        &cid,
        "application/json",
        Some(json!({ "range": range, "path": "/docs/quickstart" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "detail={detail}");
    assert_eq!(detail["path"], "/docs/quickstart");
    assert_eq!(detail["bots"].as_array().unwrap().len(), 1);
    assert_eq!(detail["engines"].as_array().unwrap().len(), 1);
    assert!(detail["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["event_name"] == "signup"));

    // 6. Query /v1/geo/search-engines (organic + AI engines)
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!([{
            "type": "track",
            "payload": {
                "name": "screen_view",
                "profileId": "synth_seo_reader",
                "path": "/docs/quickstart",
                "referrer": "https://www.google.com/search?q=trackdock",
                "timestamp": now_ms - 4_000
            }
        }])),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(120)).await;

    let (status, se) = send_json(
        &app,
        Method::POST,
        "/v1/geo/search-engines",
        &cid,
        "application/json",
        Some(json!({ "range": range, "limit": 20 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "search_engines={se}");
    assert_eq!(se["total_organic_sessions"], 1);
    assert_eq!(se["total_ai_sessions"], 1);
    let engines = se["engines"].as_array().unwrap();
    assert!(engines
        .iter()
        .any(|e| e["category"] == "organic_search" && e["engine"] == "google"));
    assert!(engines
        .iter()
        .any(|e| e["category"] == "ai_search" && e["engine"] == "chatgpt"));

    // 7. /v1/geo/audit rejects private/loopback SSRF targets
    for bad_origin in [
        "http://127.0.0.1:8080",
        "http://169.254.169.254",
        "http://localhost:3000",
    ] {
        let (status, err) = send_json(
            &app,
            Method::POST,
            "/v1/geo/audit",
            &cid,
            "application/json",
            Some(json!({ "range": range, "origin": bad_origin })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "expected SSRF reject for {bad_origin}, got {err}");
    }

    // 8. GEO/SEO anomaly alert kinds accepted by /v1/alerts
    for (name, kind, cond) in [
        (
            "GEO Crawler Error Spike",
            "geo_crawler_error_spike",
            json!({ "threshold": 20, "min_hits": 5, "window_minutes": 60 }),
        ),
        (
            "AI Search Traffic Drop",
            "geo_referral_drop",
            json!({ "channel": "ai_search", "threshold": 40, "min_previous_sessions": 5, "window_minutes": 1440 }),
        ),
    ] {
        let (status, created) = send_json(
            &app,
            Method::POST,
            "/v1/alerts",
            &cid,
            "application/json",
            Some(json!({
                "name": name,
                "kind": kind,
                "condition_spec": cond,
                "channels_spec": [],
                "cooldown_seconds": 300
            })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "alert={created}");
        assert_eq!(created["kind"], kind);
    }
}

#[tokio::test]
async fn dashboards_and_custom_charts_crud_enforces_ownership() {
    let (app, cid, _pid) = setup_app().await;

    // Create dashboard
    let (status, dash) = send_json(
        &app,
        Method::POST,
        "/v1/dashboards",
        &cid,
        "application/json",
        Some(json!({
            "name": "Growth Executive",
            "description": "Synthetic KPIs and GEO funnels"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "dash={dash}");
    let dash_id = dash["id"].as_str().unwrap().to_string();

    // Create chart under owned dashboard
    let (status, chart) = send_json(
        &app,
        Method::POST,
        &format!("/v1/dashboards/{dash_id}/charts"),
        &cid,
        "application/json",
        Some(json!({
            "name": "AI Referrals Trend",
            "chart_type": "linear",
            "query_spec": { "bucket": "day", "breakdown": "ai_engine" }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "chart={chart}");
    let chart_id = chart["id"].as_str().unwrap().to_string();

    // Reject unsupported chart_type with 400 Bad Request
    let (status, _) = send_json(
        &app,
        Method::POST,
        &format!("/v1/dashboards/{dash_id}/charts"),
        &cid,
        "application/json",
        Some(json!({
            "name": "Invalid Chart Type",
            "chart_type": "sparkle",
            "query_spec": {}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Reject chart creation against unknown/unowned dashboard
    let (status, _) = send_json(
        &app,
        Method::POST,
        &format!("/v1/dashboards/{}/charts", Uuid::now_v7()),
        &cid,
        "application/json",
        Some(json!({
            "name": "Orphan Chart",
            "chart_type": "bar",
            "query_spec": {}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // List dashboards returns nested charts
    let (status, listed) = send_json(&app, Method::GET, "/v1/dashboards", &cid, "", None).await;
    assert_eq!(status, StatusCode::OK, "listed={listed}");
    let dashboards = listed["dashboards"].as_array().unwrap();
    let created_entry = dashboards
        .iter()
        .find(|d| d["id"].as_str() == Some(dash_id.as_str()))
        .expect("dashboard in list");
    assert_eq!(created_entry["charts"].as_array().unwrap().len(), 1);
    assert_eq!(created_entry["charts"][0]["id"], chart_id);

    // Update chart in place via PATCH /v1/charts/{id}
    let (status, updated_chart) = send_json(
        &app,
        Method::PATCH,
        &format!("/v1/charts/{chart_id}"),
        &cid,
        "application/json",
        Some(json!({
            "name": "AI Referrals Trend v2",
            "chart_type": "bar",
            "query_spec": { "bucket": "day", "breakdown": "channel" }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "updated={updated_chart}");
    assert_eq!(updated_chart["name"], "AI Referrals Trend v2");
    assert_eq!(updated_chart["chart_type"], "bar");

    // Delete chart -> 204, second delete -> 404
    let (status, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/v1/charts/{chart_id}"),
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/v1/charts/{chart_id}"),
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn openpanel_parity_projects_clients_shares_alerts_webhooks_replay_ai_and_mcp() {
    let (app, cid, _pid) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();

    // 1. Projects & Clients CRUD + ClientMode & Secret enforcement
    let (status, proj_res) = send_json(
        &app,
        Method::POST,
        "/v1/projects",
        &cid,
        "application/json",
        Some(json!({ "name": "Second App", "domain": "second.example.test" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "proj={proj_res}");

    let (status, write_client_res) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &cid,
        "application/json",
        Some(json!({ "name": "Browser Write Key", "mode": "write" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "client={write_client_res}");
    let write_cid = write_client_res["client"]["client_id"].as_str().unwrap().to_string();

    // Write-only client must be rejected on read query endpoints
    let (status, _) = send_json(&app, Method::GET, "/v1/query/live", &write_cid, "", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Read client with secret requires trackdock-client-secret header
    let (status, read_client_res) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &cid,
        "application/json",
        Some(json!({ "name": "BI Read Key", "mode": "read" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let read_cid = read_client_res["client"]["client_id"].as_str().unwrap().to_string();
    let read_sec = read_client_res["client_secret"].as_str().unwrap().to_string();
    let (status, _) = send_json(&app, Method::GET, "/v1/query/live", &read_cid, "", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let req = Request::builder()
        .method(Method::GET)
        .uri("/v1/query/live")
        .header("trackdock-client-id", &read_cid)
        .header("trackdock-client-secret", &read_sec)
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 2. Real-time Alert CRUD + Live Trigger on Stripe Webhook + Test-Fire
    let (status, alert) = send_json(
        &app,
        Method::POST,
        "/v1/alerts",
        &cid,
        "application/json",
        Some(json!({
            "name": "Enterprise Paid",
            "kind": "event_realtime",
            "condition_spec": { "event_name": "$revenue", "min_revenue": 50.0 },
            "channels_spec": [{ "type": "webhook", "url": "https://hooks.example.test/rev" }],
            "cooldown_seconds": 60
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "alert={alert}");
    let alert_id = alert["id"].as_str().unwrap().to_string();

    let (status, wh_res) = send_json(
        &app,
        Method::POST,
        "/v1/webhooks/stripe",
        &write_cid,
        "application/json",
        Some(json!({
            "id": "evt_synth_live_1",
            "type": "checkout.session.completed",
            "created": now_ms / 1000,
            "data": {
                "object": {
                    "id": "cs_synth_1",
                    "amount_total": 9900,
                    "currency": "usd",
                    "metadata": { "profileId": "synth_payer_1", "plan": "enterprise" }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "wh={wh_res}");

    // Track $ai_generation event too
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &write_cid,
        "text/plain",
        Some(json!({
            "type": "track",
            "payload": {
                "name": "$ai_generation",
                "deviceId": "synth_ai_dev",
                "profileId": "synth_payer_1",
                "timestamp": now_ms - 5_000,
                "properties": {
                    "model": "claude-3.7-sonnet",
                    "provider": "anthropic",
                    "input_tokens": 800,
                    "output_tokens": 250,
                    "cost_usd": 0.0062,
                    "latency_ms": 910
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    tokio::time::sleep(Duration::from_millis(120)).await;

    // Verify alert was automatically triggered by the $revenue webhook event
    let (status, alerts_list) = send_json(&app, Method::GET, "/v1/alerts", &cid, "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!alerts_list.to_string().contains("hooks.example.test"));
    let deliveries = alerts_list["deliveries"].as_array().unwrap();
    assert!(
        !deliveries.is_empty(),
        "expected realtime alert delivery, got {alerts_list}"
    );
    assert!(
        !deliveries[0]["message"].as_str().unwrap_or("").is_empty(),
        "delivery message should remain human-readable after URL redaction: {deliveries:?}"
    );

    let (status, test_del) = send_json(
        &app,
        Method::POST,
        &format!("/v1/alerts/{alert_id}/test"),
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "test_del={test_del}");
    assert_eq!(test_del["status"], "test");

    // 3. AI Observability endpoint
    let (status, ai_obs) = send_json(
        &app,
        Method::POST,
        "/v1/query/ai",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000 }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ai={ai_obs}");
    assert_eq!(ai_obs["total_calls"], 1);
    assert_eq!(ai_obs["by_model"][0]["model"], "claude-3.7-sonnet");

    // 4. Session Replay ingest & query
    let (status, rep_in) = send_json(
        &app,
        Method::POST,
        "/v1/ingest/replay",
        &write_cid,
        "application/json",
        Some(json!({
            "session_id": "sess_rep_1",
            "profile_id": "synth_payer_1",
            "seq": 0,
            "started_at_ms": now_ms - 15_000,
            "ended_at_ms": now_ms - 2_000,
            "events": [{ "type": 2, "data": { "node": "dom_snapshot" } }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "rep={rep_in}");

    let (status, segs) = send_json(
        &app,
        Method::GET,
        "/v1/query/replays/sess_rep_1",
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(segs.as_array().unwrap().len(), 1);

    // 5. Public Share Link (password protected)
    let (status, share) = send_json(
        &app,
        Method::POST,
        "/v1/shares",
        &cid,
        "application/json",
        Some(json!({ "password": "synth-share-pass", "expires_in_hours": 24 })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "share={share}");
    let token = share["token"].as_str().unwrap().to_string();

    // Missing password -> 401
    let req = Request::builder()
        .method(Method::GET)
        .uri(&format!("/v1/public/share/{token}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);

    // Valid password -> 200 with metrics
    let req = Request::builder()
        .method(Method::GET)
        .uri(&format!("/v1/public/share/{token}"))
        .header("x-share-password", "synth-share-pass")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 6. Streamable HTTP MCP Server (`tools/list` + `tools/call`)
    let (status, mcp_list) = send_json(
        &app,
        Method::POST,
        "/v1/mcp",
        &cid,
        "application/json",
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(mcp_list["result"]["tools"].as_array().unwrap().len() >= 8);

    let (status, mcp_call) = send_json(
        &app,
        Method::POST,
        "/v1/mcp",
        &cid,
        "application/json",
        Some(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "query_metrics", "arguments": { "hours": 24 } }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "mcp={mcp_call}");
    let text = mcp_call["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: Value = serde_json::from_str(text).unwrap();
    assert!((parsed["total_revenue"].as_f64().unwrap() - 99.0).abs() < 0.01);

    // 7. Local Owner Auth (register once -> login -> status)
    let (status, reg) = send_json(
        &app,
        Method::POST,
        "/v1/auth/register",
        &cid,
        "application/json",
        Some(json!({
            "email": "admin@example.test",
            "name": "Local Owner",
            "password": "synthetic-password-123"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "reg={reg}");
    assert!(reg["token"].is_string());

    let (status, login) = send_json(
        &app,
        Method::POST,
        "/v1/auth/login",
        &cid,
        "application/json",
        Some(json!({
            "email": "admin@example.test",
            "password": "synthetic-password-123"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "login={login}");
    let owner_token = login["token"].as_str().unwrap().to_string();

    // 8. CSV export (authenticated with Owner Bearer token after owner account exists)
    let req = Request::builder()
        .method(Method::GET)
        .uri(&format!(
            "/v1/export/events?start_ms={}&end_ms={}&format=csv",
            now_ms - 60_000,
            now_ms + 60_000
        ))
        .header("trackdock-client-id", &cid)
        .header("authorization", format!("Bearer {owner_token}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let csv = String::from_utf8(
        resp.into_body().collect().await.unwrap().to_bytes().to_vec(),
    )
    .unwrap();
    assert!(csv.starts_with("event_id,created_at_ms,name,"));
    assert!(csv.lines().count() >= 3);
}

async fn send_authed_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    client_id: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    if let Some(cid) = client_id {
        builder = builder.header("trackdock-client-id", cid);
    }
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&b).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

#[tokio::test]
async fn default_config_enforces_auth_before_first_owner_setup() {
    // Use real default config (no env overrides) -> must lock dashboard before any user registers.
    let (app, default_cid, _default_pid) = setup_app_with_auth(true).await;

    let (status, auth_status) =
        send_authed_json(&app, Method::GET, "/v1/auth/status", None, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(auth_status["require_auth"], json!(true));
    assert_eq!(auth_status["has_owner"], json!(false));
    assert_eq!(auth_status["authenticated"], json!(false));
    assert_eq!(auth_status["orgs"].as_array().unwrap().len(), 0);

    let (status, boot) =
        send_authed_json(&app, Method::GET, "/v1/bootstrap", None, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(boot["auth_required"], json!(true));
    assert_eq!(boot["has_owner"], json!(false));
    assert!(boot["default_client_id"].is_null());

    // Unauthenticated dashboard & analytics endpoints must be blocked before first owner setup.
    let (status, _) =
        send_authed_json(&app, Method::GET, "/v1/projects", None, None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send_authed_json(
        &app,
        Method::GET,
        "/v1/query/live",
        None,
        Some(&default_cid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Public SDK ingestion remains open via client_id.
    let (status, _) = send_authed_json(
        &app,
        Method::POST,
        "/track",
        None,
        Some(&default_cid),
        Some(json!({ "type": "track", "payload": { "name": "screen_view", "path": "/" } })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // Registering the first Owner account unlocks the workspace immediately.
    let (status, reg) = send_authed_json(
        &app,
        Method::POST,
        "/v1/auth/register",
        None,
        None,
        Some(json!({
            "email": "first-owner@example.test",
            "name": "First Owner",
            "password": "synthetic-owner-pass",
            "org_name": "Primary Workspace"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "reg={reg}");
    let token = reg["token"].as_str().unwrap().to_string();

    let query_request = Request::get(format!("/v1/live/stream?cid={default_cid}&token={token}"))
        .body(Body::empty()).unwrap();
    assert_eq!(app.clone().oneshot(query_request).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    let header_request = Request::get("/v1/live/stream")
        .header("trackdock-client-id", &default_cid)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty()).unwrap();
    assert_eq!(app.clone().oneshot(header_request).await.unwrap().status(), StatusCode::OK);

    let (status, projects) =
        send_authed_json(&app, Method::GET, "/v1/projects", Some(&token), None, None).await;
    assert_eq!(status, StatusCode::OK);
    let proj_list = projects["projects"].as_array().unwrap();
    assert!(!proj_list.is_empty());
    assert!(!proj_list[0]["slug"].as_str().unwrap_or_default().is_empty());

    let (status, clients) = send_authed_json(
        &app,
        Method::GET,
        "/v1/clients",
        Some(&token),
        Some(&default_cid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(clients["clients"].as_array().unwrap().len(), 1);
    assert_eq!(clients["clients"][0]["mode"], "write");
    assert_eq!(proj_list[0]["sdk_client_id"], default_cid);

    let id = clients["clients"][0]["id"].as_str().unwrap();
    let rotate = format!("/v1/clients/{id}/rotate");
    let (status, _) =
        send_authed_json(&app, Method::POST, &rotate, None, Some(&default_cid), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, rotated) = send_authed_json(
        &app,
        Method::POST,
        &rotate,
        Some(&token),
        Some(&default_cid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let new_cid = rotated["client"]["client_id"].as_str().unwrap();
    assert_ne!(new_cid, default_cid);
    assert_eq!(rotated["client"]["mode"], "write");
    assert!(!rotated["client_secret"].as_str().unwrap().is_empty());
    let (_, projects) =
        send_authed_json(&app, Method::GET, "/v1/projects", Some(&token), None, None).await;
    assert_eq!(projects["projects"][0]["default_client_id"], new_cid);
    assert_eq!(projects["projects"][0]["sdk_client_id"], new_cid);
    for (cid, expected) in [
        (default_cid.as_str(), StatusCode::UNAUTHORIZED),
        (new_cid, StatusCode::OK),
    ] {
        let (status, _) = send_authed_json(
            &app,
            Method::GET,
            "/v1/clients",
            Some(&token),
            Some(cid),
            None,
        )
        .await;
        assert_eq!(status, expected);
    }

    // OpenPanel-style project slug generation: clean first, random suffix only on collision.
    let (status, p1) = send_authed_json(
        &app,
        Method::POST,
        "/v1/projects",
        Some(&token),
        None,
        Some(json!({ "name": "Web App", "domain": "app.example.test" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "p1={p1}");
    assert_eq!(p1["project"]["slug"], json!("web-app"));
    assert_eq!(p1["client"]["mode"], "write");
    assert_eq!(p1["client"]["has_secret"], false);
    let public_id = p1["client"]["client_id"].as_str().unwrap();
    let (status, _) = send_json(&app, Method::GET, "/v1/clients", public_id, "", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, root) = send_authed_json(
        &app,
        Method::POST,
        "/v1/clients",
        Some(&token),
        Some(public_id),
        Some(json!({"name":"Synthetic admin","mode":"root"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (_, projects) =
        send_authed_json(&app, Method::GET, "/v1/projects", Some(&token), None, None).await;
    let project = projects["projects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == p1["project"]["id"])
        .unwrap();
    assert_eq!(project["default_client_id"], root["client"]["client_id"]);
    assert_eq!(project["sdk_client_id"], public_id);

    let (status, p2) = send_authed_json(
        &app,
        Method::POST,
        "/v1/projects",
        Some(&token),
        None,
        Some(json!({ "name": "Web App", "domain": "app2.example.test" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "p2={p2}");
    let p2_slug = p2["project"]["slug"].as_str().unwrap();
    assert!(p2_slug.starts_with("web-app-") && p2_slug != "web-app", "p2_slug={p2_slug}");
}

#[tokio::test]
async fn multi_tenancy_org_isolation_invitations_and_rbac() {
    let (app, default_cid, default_pid) = setup_app_with_auth(true).await;

    // 1. First user registers -> claims bootstrapped default org as owner
    let (status, reg_a) = send_authed_json(
        &app,
        Method::POST,
        "/v1/auth/register",
        None,
        None,
        Some(json!({
            "email": "alice@tenant-a.test",
            "name": "Alice Owner",
            "password": "synthetic-password-a",
            "org_name": "Tenant A Corp"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "reg_a={reg_a}");
    let token_a = reg_a["token"].as_str().unwrap().to_string();
    let org_a_id = reg_a["orgs"][0]["org"]["id"].as_str().unwrap().to_string();
    assert_eq!(reg_a["orgs"][0]["org"]["name"], "Tenant A Corp");
    assert_eq!(reg_a["orgs"][0]["role"], "owner");

    // 2. Once a user exists, anonymous reads to /v1/projects and /v1/query/live are blocked,
    //    while public SDK ingestion (/track) continues to work without a user session!
    let (status, _) =
        send_authed_json(&app, Method::GET, "/v1/projects", None, None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send_authed_json(
        &app,
        Method::GET,
        "/v1/query/live",
        None,
        Some(&default_cid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send_authed_json(
        &app,
        Method::POST,
        "/track",
        None,
        Some(&default_cid),
        Some(json!({ "type": "track", "payload": { "name": "screen_view", "properties": { "path": "/" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // 3. Second user registers independently -> gets their own isolated organization & project
    let (status, reg_b) = send_authed_json(
        &app,
        Method::POST,
        "/v1/auth/register",
        None,
        None,
        Some(json!({
            "email": "bob@tenant-b.test",
            "name": "Bob Owner",
            "password": "synthetic-password-b",
            "org_name": "Tenant B Labs"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "reg_b={reg_b}");
    let token_b = reg_b["token"].as_str().unwrap().to_string();
    let org_b_id = reg_b["orgs"][0]["org"]["id"].as_str().unwrap().to_string();
    assert_ne!(org_a_id, org_b_id);

    // 4. Cross-tenant isolation: Bob only sees Org B projects and CANNOT read Org A data
    let (status, projs_b) =
        send_authed_json(&app, Method::GET, "/v1/projects", Some(&token_b), None, None).await;
    assert_eq!(status, StatusCode::OK);
    let b_list = projs_b["projects"].as_array().unwrap();
    assert_eq!(b_list.len(), 1);
    assert_eq!(b_list[0]["org_id"], org_b_id);
    assert_ne!(b_list[0]["id"].as_str().unwrap(), default_pid.to_string());

    // Bob trying to query Alice's project using Alice's client_id must be rejected!
    let (status, _) = send_authed_json(
        &app,
        Method::GET,
        "/v1/query/live",
        Some(&token_b),
        Some(&default_cid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Bob trying to inspect Alice's org members must be rejected!
    let (status, _) = send_authed_json(
        &app,
        Method::GET,
        &format!("/v1/orgs/{org_a_id}/members"),
        Some(&token_b),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 5. Organization Invitations + RBAC progression (read -> write -> admin)
    let invites_path = format!("/v1/orgs/{org_a_id}/invites");
    let (status, invite) = send_authed_json(
        &app,
        Method::POST,
        &invites_path,
        Some(&token_a),
        None,
        Some(json!({ "email": "carol@tenant-a.test", "role": "read" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "invite={invite}");
    let invite_token = invite["token"].as_str().unwrap().to_string();

    // Public invite preview works without auth
    let (status, preview) = send_authed_json(
        &app,
        Method::GET,
        &format!("/v1/invites/{invite_token}"),
        None,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview["org_name"], "Tenant A Corp");
    assert_eq!(preview["role"], "read");
    assert_eq!(preview["accepted"], false);

    // Carol registers via invite token -> joins Tenant A as `read`
    let (status, reg_c) = send_authed_json(
        &app,
        Method::POST,
        "/v1/auth/register",
        None,
        None,
        Some(json!({
            "email": "carol@tenant-a.test",
            "name": "Carol Viewer",
            "password": "synthetic-password-c",
            "invite_token": invite_token
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "reg_c={reg_c}");
    let token_c = reg_c["token"].as_str().unwrap().to_string();
    let user_c_id = reg_c["user"]["id"].as_str().unwrap().to_string();
    assert_eq!(reg_c["orgs"][0]["org"]["id"], org_a_id);
    assert_eq!(reg_c["orgs"][0]["role"], "read");

    let (status, rejected) = send_authed_json(
        &app,
        Method::POST,
        &invites_path,
        Some(&token_a),
        None,
        Some(json!({ "email": "  CAROL@tenant-a.test ", "role": "admin" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(
        rejected["error"],
        "invalid input: user is already a member of this organization"
    );
    let (status, pending) =
        send_authed_json(&app, Method::GET, &invites_path, Some(&token_a), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pending["invites"], json!([]));

    // Carol (`read`) CAN query Tenant A analytics
    let (status, _) = send_authed_json(
        &app,
        Method::GET,
        "/v1/query/live",
        Some(&token_c),
        Some(&default_cid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Carol (`read`) CANNOT create dashboards or projects
    let (status, _) = send_authed_json(
        &app,
        Method::POST,
        "/v1/dashboards",
        Some(&token_c),
        Some(&default_cid),
        Some(json!({ "name": "Blocked Board" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send_authed_json(
        &app,
        Method::POST,
        "/v1/projects",
        Some(&token_c),
        None,
        Some(json!({ "org_id": org_a_id, "name": "Blocked Project" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Alice promotes Carol to `write` -> Carol CAN create dashboards, still CANNOT create projects
    let (status, _) = send_authed_json(
        &app,
        Method::PATCH,
        &format!("/v1/orgs/{org_a_id}/members/{user_c_id}"),
        Some(&token_a),
        None,
        Some(json!({ "role": "write" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = send_authed_json(
        &app,
        Method::POST,
        "/v1/dashboards",
        Some(&token_c),
        Some(&default_cid),
        Some(json!({ "name": "Carol Analytics Board" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, _) = send_authed_json(
        &app,
        Method::POST,
        "/v1/projects",
        Some(&token_c),
        None,
        Some(json!({ "org_id": org_a_id, "name": "Still Blocked Project" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Alice promotes Carol to `admin` -> Carol CAN create projects in Tenant A
    let (status, _) = send_authed_json(
        &app,
        Method::PATCH,
        &format!("/v1/orgs/{org_a_id}/members/{user_c_id}"),
        Some(&token_a),
        None,
        Some(json!({ "role": "admin" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, created_proj) = send_authed_json(
        &app,
        Method::POST,
        "/v1/projects",
        Some(&token_c),
        None,
        Some(json!({
            "org_id": org_a_id,
            "name": "Admin Created App",
            "timezone": "Asia/Shanghai",
            "project_type": "app",
            "domain": "com.example.mobile"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "created_proj={created_proj}");
    assert_eq!(created_proj["project"]["org_id"], org_a_id);
    assert_eq!(created_proj["project"]["project_type"], "app");

    assert_eq!(created_proj["project"]["timezone"], "Asia/Shanghai");
    let path = format!(
        "/v1/projects/{}",
        created_proj["project"]["id"].as_str().unwrap()
    );
    let cid = created_proj["client"]["client_id"].as_str();
    for (zone, expected) in [
        ("Invalid/Zone", StatusCode::BAD_REQUEST),
        ("America/New_York", StatusCode::OK),
    ] {
        let (status, body) = send_authed_json(
            &app,
            Method::PATCH,
            &path,
            Some(&token_c),
            cid,
            Some(json!({"name":"Synthetic App","timezone":zone})),
        )
        .await;
        assert_eq!(status, expected, "{body}");
        if status == StatusCode::OK {
            assert_eq!(body["timezone"], zone);
        }
    }
    let (_, saved) = send_authed_json(
        &app,
        Method::PATCH,
        &path,
        Some(&token_c),
        cid,
        Some(json!({"name":"Synthetic App"})),
    )
    .await;
    assert_eq!(saved["timezone"], "America/New_York");
    // Backend / API project type round-trip
    let (status, backend_proj) = send_authed_json(
        &app,
        Method::POST,
        "/v1/projects",
        Some(&token_c),
        None,
        Some(json!({
            "org_id": org_a_id,
            "name": "Billing API",
            "project_type": "backend",
            "domain": "api.example.test"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "backend_proj={backend_proj}");
    assert_eq!(backend_proj["project"]["project_type"], "backend");
    assert_eq!(backend_proj["project"]["timezone"], "UTC");
    assert_eq!(backend_proj["project"]["slug"], "billing-api");

    // 6. Alice creates a second organization cleanly
    let (status, org2) = send_authed_json(
        &app,
        Method::POST,
        "/v1/orgs",
        Some(&token_a),
        None,
        Some(json!({ "name": "Alice Side Studio" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "org2={org2}");
    let (status, alice_orgs) =
        send_authed_json(&app, Method::GET, "/v1/orgs", Some(&token_a), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(alice_orgs["orgs"].as_array().unwrap().len(), 2);

    // 7. Embedded drop-in tracker script (/td.js and OpenPanel-compatible /op1.js alias)
    for path in ["/td.js", "/op1.js"] {
        let req = Request::builder()
            .method(Method::GET)
            .uri(path)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path={path}");
        let ct = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.contains("javascript"), "ct={ct}");
        let body = String::from_utf8(
            resp.into_body().collect().await.unwrap().to_bytes().to_vec(),
        )
        .unwrap();
        assert!(body.contains("screen_view") && body.contains("data-client-id"));
    }
}

#[tokio::test]
async fn webhook_revenue_backfills_last_touch_ai_attribution_and_handles_refunds() {
    let (app, cid, _project_id) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();

    // 1. Anonymous visitor arrives from ChatGPT with UTM campaign, then identifies as `geo_buyer_42`
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!([
            {
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "deviceId": "anon_dev_geo_42",
                    "path": "/pricing",
                    "referrer": "https://chatgpt.com/",
                    "utmSource": "chatgpt",
                    "utmCampaign": "geo-spring",
                    "timestamp": now_ms - 5_000
                }
            },
            {
                "type": "identify",
                "payload": {
                    "deviceId": "anon_dev_geo_42",
                    "profileId": "geo_buyer_42",
                    "email": "geo_buyer@example.test",
                    "timestamp": now_ms - 4_000
                }
            }
        ])),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 2. Stripe Checkout webhook arrives ($99.00) with NO browser referrer -> must backfill ChatGPT/ai_search
    let (status, _) = send_json(
        &app,
        Method::POST,
        &format!("/v1/webhooks/stripe?cid={cid}"),
        &cid,
        "application/json",
        Some(json!({
            "id": "evt_attr_charge_1",
            "type": "checkout.session.completed",
            "created": now_ms / 1000,
            "data": {
                "object": {
                    "id": "cs_attr_1",
                    "amount_total": 9900,
                    "currency": "usd",
                    "metadata": { "profileId": "geo_buyer_42", "plan": "pro" }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // 3. Partial Stripe Refund webhook arrives ($20.00) -> net revenue must become $79.00
    let (status, _) = send_json(
        &app,
        Method::POST,
        &format!("/v1/webhooks/stripe?cid={cid}"),
        &cid,
        "application/json",
        Some(json!({
            "id": "evt_attr_refund_1",
            "type": "charge.refunded",
            "created": (now_ms / 1000) + 1,
            "data": {
                "object": {
                    "id": "ch_attr_1",
                    "amount_refunded": 2000,
                    "currency": "usd",
                    "metadata": { "profileId": "geo_buyer_42", "plan": "pro" }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 4. Verify breakdown by ai_engine attributes net $79.00 to `chatgpt`
    let (status, ai_rev) = send_json(
        &app,
        Method::POST,
        "/v1/query/breakdown",
        &cid,
        "application/json",
        Some(json!({
            "project_id": "00000000-0000-0000-0000-000000000000",
            "event_name": "$revenue",
            "dimension": { "kind": "column", "name": "ai_engine" },
            "agg": "sum",
            "range": { "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000 },
            "filters": [],
            "limit": 10
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ai_rev={ai_rev}");
    let rows = ai_rev["rows"].as_array().unwrap();
    let chatgpt_row = rows
        .iter()
        .find(|r| r["key"].as_str() == Some("chatgpt"))
        .expect("expected Stripe webhook revenue attributed to chatgpt");
    assert!(
        (chatgpt_row["value"].as_f64().unwrap() - 79.0).abs() < 0.01,
        "expected net revenue 79.0 after $20 refund, got {chatgpt_row}"
    );
}

#[tokio::test]
async fn backend_and_app_projects_auto_resolve_event_source_and_session_policy() {
    let (app, cid, _pid) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();

    // Create a Backend / API project and an App project
    let (status, backend_res) = send_json(
        &app,
        Method::POST,
        "/v1/projects",
        &cid,
        "application/json",
        Some(json!({
            "name": "Orders API",
            "project_type": "backend",
            "domain": "api.example.test"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "backend={backend_res}");
    let backend_cid = backend_res["client"]["client_id"].as_str().unwrap().to_string();

    // Send event to Backend project WITHOUT explicit source -> must default to `server` and skip browser sessions
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &backend_cid,
        "application/json",
        Some(json!({
            "type": "track",
            "payload": {
                "name": "order_created",
                "profileId": "svc_user_1",
                "path": "/v1/orders",
                "timestamp": now_ms
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(120)).await;

    let (status, ev_page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &backend_cid,
        "application/json",
        Some(json!({
            "project_id": "00000000-0000-0000-0000-000000000000",
            "range": { "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000 },
            "filters": [],
            "limit": 10
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ev_page={ev_page}");
    let evs = ev_page["events"].as_array().unwrap();
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0]["source"], "server");
    assert_eq!(evs[0]["session_id"], "");
}

#[tokio::test]
async fn security_hardening_read_key_scope_ssrf_mcp_and_analytics_regressions() {
    let (app, root_cid, _pid) = setup_app().await;
    let now_ms = chrono::Utc::now().timestamp_millis();

    // 1. Mint a Read-only client key with secret
    let (status, read_res) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &root_cid,
        "application/json",
        Some(json!({ "name": "CI Reader", "mode": "read", "cors_origins": [] })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "read_res={read_res}");
    let read_cid = read_res["client"]["client_id"].as_str().unwrap().to_string();
    let read_secret = read_res["client_secret"].as_str().unwrap().to_string();

    // Read-only key MUST be rejected on management write endpoints (shares, alerts, dashboards)
    let req_share = Request::builder()
        .method(Method::POST)
        .uri("/v1/shares")
        .header("trackdock-client-id", &read_cid)
        .header("trackdock-client-secret", &read_secret)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"dashboard_id":null}"#))
        .unwrap();
    assert_eq!(app.clone().oneshot(req_share).await.unwrap().status(), StatusCode::UNAUTHORIZED);

    // Read-only key MUST be rejected on crawler ingestion
    let req_crawler = Request::builder()
        .method(Method::POST)
        .uri("/v1/ingest/crawlers")
        .header("trackdock-client-id", &read_cid)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"path":"/docs","user_agent":"GPTBot/1.0"}"#))
        .unwrap();
    assert_eq!(app.clone().oneshot(req_crawler).await.unwrap().status(), StatusCode::UNAUTHORIZED);

    // 2. SSRF URLs must be rejected on create_alert
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/v1/alerts",
        &root_cid,
        "application/json",
        Some(json!({
            "name": "Internal Probe",
            "kind": "event_realtime",
            "condition_spec": { "event_name": "$revenue" },
            "channels_spec": [{ "type": "webhook", "url": "http://169.254.169.254/latest/meta-data/" }],
            "cooldown_seconds": 60
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. Ingest synthetic events and verify `events_per_user`, `BreakdownQuery.agg_field`, and MCP `query_trends` without `project_id`
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &root_cid,
        "application/json",
        Some(json!([
            {
                "type": "track",
                "payload": {
                    "name": "api_call",
                    "profileId": "synth_u1",
                    "path": "/v1/search",
                    "timestamp": now_ms - 5_000,
                    "properties": { "plan": "pro", "latency_ms": 120 }
                }
            },
            {
                "type": "track",
                "payload": {
                    "name": "api_call",
                    "profileId": "synth_u1",
                    "path": "/v1/search",
                    "timestamp": now_ms - 4_000,
                    "properties": { "plan": "pro", "latency_ms": 280 }
                }
            }
        ])),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Breakdown with numeric agg_field (`avg(props.latency_ms)`)
    let (status, bd) = send_json(
        &app,
        Method::POST,
        "/v1/query/breakdown",
        &root_cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000 },
            "event_name": "api_call",
            "dimension": { "kind": "prop", "name": "plan" },
            "agg": "avg",
            "agg_field": { "kind": "prop", "name": "latency_ms" },
            "limit": 5
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bd={bd}");
    assert!((bd["rows"][0]["value"].as_f64().unwrap() - 200.0).abs() < 0.01);

    // MCP `query_trends` WITHOUT `project_id` and with `events_per_user`
    let (status, mcp) = send_json(
        &app,
        Method::POST,
        "/v1/mcp",
        &root_cid,
        "application/json",
        Some(json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": {
                "name": "query_trends",
                "arguments": {
                    "query": {
                        "range": { "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000 },
                        "bucket": "day",
                        "series": [{ "id": "epu", "event_name": "$all", "agg": "events_per_user", "agg_field": null, "filters": [] }]
                    }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "mcp={mcp}");
    assert_ne!(mcp["result"]["isError"], true, "mcp={mcp}");
    let text = mcp["result"]["content"][0]["text"].as_str().unwrap();
    let parsed: Value = serde_json::from_str(text).unwrap();
    let pts = parsed["series"][0]["points"].as_array().unwrap();
    assert!(pts.iter().any(|p| (p["value"].as_f64().unwrap() - 2.0).abs() < 0.01));

    // 4. Client CORS origin allowlist enforcement
    let (status, restricted) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &root_cid,
        "application/json",
        Some(json!({ "name": "Strict Web", "mode": "write", "cors_origins": ["https://allowed.example.test"] })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let strict_cid = restricted["client"]["client_id"].as_str().unwrap();
    let bad_origin_req = Request::builder()
        .method(Method::POST)
        .uri("/track")
        .header("trackdock-client-id", strict_cid)
        .header(header::ORIGIN, "https://evil.example.test")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"type":"track","payload":{"name":"screen_view"}}"#))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(bad_origin_req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn rejected_batch_does_not_commit_a_prefix() {
    let (app, cid, _) = setup_app().await;
    let body = json!([
        {"type":"track","payload":{"profileId":"synth_a","name":"first"}},
        {"type":"track","payload":{"path":"x".repeat(66000)}}
    ]);
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (_, result) = send_json(&app, Method::DELETE, "/v1/profiles/synth_a", &cid, "", None).await;
    assert_eq!(result["deleted_events"], 0);
}

#[tokio::test]
async fn shared_transport_or_device_preserves_other_identified_users() {
    for device in [None, Some("synth_shared")] {
        let (app, cid, _) = setup_app().await;
        for id in ["synth_a", "synth_b"] {
            let body = json!([
                {"type":"identify","payload":{"profileId":id,"deviceId":device}},
                {"type":"track","payload":{"profileId":id,"deviceId":device,"source":"server","name":"first"}}
            ]);
            let (status, _) = send_json(
                &app,
                Method::POST,
                "/track",
                &cid,
                "application/json",
                Some(body),
            )
            .await;
            assert_eq!(status, StatusCode::ACCEPTED);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        for id in ["synth_b", "synth_a"] {
            let (_, result) = send_json(
                &app,
                Method::DELETE,
                &format!("/v1/profiles/{id}"),
                &cid,
                "",
                None,
            )
            .await;
            assert_eq!(result["deleted_events"], 1);
        }
    }
}

#[tokio::test]
async fn erase_flushes_pending_events_and_forgets_session() {
    let (app, cid, _) = setup_app().await;
    for path in ["/before", "/after"] {
        let body = json!({"type":"track","payload":{"name":"screen_view","deviceId":"synth_dev","profileId":"synth_a","path":path}});
        send_json(
            &app,
            Method::POST,
            "/track",
            &cid,
            "application/json",
            Some(body),
        )
        .await;
        if path == "/before" {
            let (_, result) =
                send_json(&app, Method::DELETE, "/v1/profiles/synth_a", &cid, "", None).await;
            assert_eq!(result["deleted_events"], 1);
        }
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let now = chrono::Utc::now().timestamp_millis();
    let (_, m) = send_json(&app, Method::POST, "/v1/query/metrics", &cid, "application/json",
        Some(json!({"project_id":Uuid::nil(),"range":{"start_ms":now-10000,"end_ms":now,"timezone":"UTC"},"filters":[],"compare_previous":false}))).await;
    assert_eq!(m["total_events"], 1);
    assert_eq!(m["bounce_rate"], 100.0);
}

#[tokio::test]
async fn dashboard_share_does_not_disclose_project_metrics_or_query_spec() {
    let (app, cid, _) = setup_app().await;
    let post = |path: &'static str, body| {
        send_json(
            &app,
            Method::POST,
            path,
            &cid,
            "application/json",
            Some(body),
        )
    };
    let (_, dash) = post(
        "/v1/dashboards",
        json!({"name":"Synthetic","description":""}),
    )
    .await;
    let path = format!("/v1/dashboards/{}/charts", dash["id"].as_str().unwrap());
    let (status, _) = send_json(&app, Method::POST, &path, &cid, "application/json",
        Some(json!({"name":"Synthetic","chart_type":"metric","query_spec":{"filter":"synth_private"}}))).await;
    assert_eq!(status, StatusCode::CREATED);
    let (_, share) = post("/v1/shares", json!({"dashboard_id":dash["id"]})).await;
    let path = format!("/v1/public/share/{}", share["token"].as_str().unwrap());
    let (status, view) = send_json(&app, Method::GET, &path, "", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(view.get("metrics").is_none() && view.get("trends").is_none());
    assert_eq!(view["dashboard_view"]["charts"][0]["name"], "Synthetic");
    assert_eq!(view["project_type"], "web");
    assert!(!view.to_string().contains("synth_private"));
}

#[tokio::test]
async fn public_share_returns_project_type_for_web_app_and_backend() {
    let (app, cid, _) = setup_app().await;

    for (proj_type, domain) in [
        ("web", "web.example.test"),
        ("app", "com.example.synthapp"),
        ("backend", "api.example.test"),
    ] {
        let (status, created) = send_json(
            &app,
            Method::POST,
            "/v1/projects",
            &cid,
            "application/json",
            Some(json!({
                "name": format!("Synthetic {proj_type}"),
                "project_type": proj_type,
                "timezone": "Asia/Shanghai",
                "domain": domain,
            })),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "created={created}");
        let proj_cid = created["client"]["client_id"].as_str().unwrap().to_string();

        let (status, share) = send_json(
            &app,
            Method::POST,
            "/v1/shares",
            &proj_cid,
            "application/json",
            Some(json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "share={share}");
        let path = format!("/v1/public/share/{}", share["token"].as_str().unwrap());
        let (status, view) = send_json(&app, Method::GET, &path, "", "", None).await;
        assert_eq!(status, StatusCode::OK, "view={view}");
        assert_eq!(view["project_type"], proj_type);
        assert_eq!(view["timezone"], "Asia/Shanghai");
        let midnight = 20_000_i64 * 86_400_000 - 8 * 3_600_000;
        let (status, data) = send_json(
            &app,
            Method::POST,
            "/v1/query/trends",
            &proj_cid,
            "application/json",
            Some(json!({
                "range": {"start_ms": midnight, "end_ms": midnight + 86_400_000},
                "bucket": "day",
                "series": [{"id":"events", "agg":"count"}]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{data}");
        assert_eq!(data["series"][0]["points"][0]["bucket_ms"], midnight);
        assert!(view.get("metrics").is_some());
    }
}

#[tokio::test]
async fn metadata_guards_owner_and_expired_invites() {
    let store = SqliteStore::open_in_memory().await.unwrap();
    let user = store
        .create_user("synth@example.test", "Synthetic", "test")
        .await
        .unwrap();
    let (org, _, _) = store.create_org("Synthetic", user.id).await.unwrap();
    let inv = store
        .create_org_invite(
            org.id,
            "test@example.test",
            trackdock_core::OrgRole::Read,
            None,
            1,
        )
        .await
        .unwrap();
    assert!(!store.mark_org_invite_accepted(inv.id).await.unwrap());
    assert!(store.remove_org_member(org.id, user.id).await.is_err());
}

#[tokio::test]
async fn security_policy_checks_batches_and_excludes_networks() {
    let (app, cid, _) = setup_app().await;
    let send = async |method, path: &str, data| {
        send_json(&app, method, path, &cid, "application/json", Some(data)).await
    };
    let path = "/v1/security";
    let (status, mut policy) = send_json(&app, Method::GET, path, &cid, "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(policy["sensitive_fields"]
        .as_array()
        .unwrap()
        .contains(&json!("password")));
    policy["excluded_ips"] = json!(["invalid"]);
    assert_eq!(
        send(Method::PUT, path, policy.clone()).await.0,
        StatusCode::BAD_REQUEST
    );
    policy["excluded_ips"] = json!(["192.0.2.0/24", "2001:db8::1"]);
    policy["domains"] = json!(["app.example.test"]);
    policy["project"]["events"] = json!(2);
    assert_eq!(send(Method::PUT, path, policy).await.0, StatusCode::OK);
    let event = json!({"type":"track","payload":{"name":"example","path":"/"}});
    let req = Request::post("/track")
        .header("trackdock-client-id", &cid)
        .extension(axum::extract::ConnectInfo(
            "192.0.2.8:3030".parse::<std::net::SocketAddr>().unwrap(),
        ))
        .body(Body::from(event.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    assert_eq!(
        serde_json::from_slice::<Value>(&resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap()["accepted"],
        0
    );
    let mut bad = event.clone();
    bad["payload"]["path"] = json!("https://app.example.test.other.test/path");
    assert_eq!(
        send(Method::POST, "/track", json!([event, bad])).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(Method::POST, "/track", json!([event, event])).await.0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        send(Method::POST, "/track", event).await.0,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn security_limits_cover_replay_crawlers_and_openpanel() {
    let (app, cid, _) = setup_app().await;
    let (_, mut policy) = send_json(&app, Method::GET, "/v1/security", &cid, "", None).await;
    policy["key"]["requests"] = json!(1);
    let (status, _) = send_json(
        &app,
        Method::PUT,
        "/v1/security",
        &cid,
        "application/json",
        Some(policy),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let event = json!({"type":"track","payload":{"name":"synthetic"}});
    assert_eq!(op_send(&app, &cid, event).await.0, StatusCode::ACCEPTED);
    for (path, body) in [
        (
            "/v1/ingest/replay",
            json!({"session_id":"synth_session","events":[]}),
        ),
        ("/v1/ingest/crawlers", json!({"path":"/"})),
    ] {
        assert_eq!(
            send_json(
                &app,
                Method::POST,
                path,
                &cid,
                "application/json",
                Some(body)
            )
            .await
            .0,
            StatusCode::TOO_MANY_REQUESTS
        );
    }
}

#[tokio::test]
async fn security_scrubs_before_deriving_event_properties() {
    let (app, cid, pid) = setup_app().await;
    let (_, mut policy) = send_json(&app, Method::GET, "/v1/security", &cid, "", None).await;
    policy["sensitive_fields"] = json!(["model", "token"]);
    let (status, _) = send_json(
        &app,
        Method::PUT,
        "/v1/security",
        &cid,
        "application/json",
        Some(policy),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = json!({"type":"track","payload":{"name":"synth","properties":{"model":"synth_hidden","token":"synth_hidden","keep":1}}});
    assert_eq!(
        send_json(
            &app,
            Method::POST,
            "/track",
            &cid,
            "application/json",
            Some(body)
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let now = chrono::Utc::now().timestamp_millis();
    let query = json!({"project_id":pid,"range":{"start_ms":now-60000,"end_ms":now+60000,"timezone":"UTC"},"filters":[],"limit":10});
    let (_, page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &cid,
        "application/json",
        Some(query),
    )
    .await;
    assert_eq!(page["events"][0]["properties"]["keep"], 1);
    assert!(!page.to_string().contains("synth_hidden"));
}

#[tokio::test]
async fn security_client_lifecycle() {
    let (app, cid, _) = setup_app().await;
    let send = async |method, path: &str, data| {
        send_json(&app, method, path, &cid, "application/json", Some(data)).await
    };
    let (_, created) = send(
        Method::POST,
        "/v1/clients",
        json!({"name":"synthetic","mode":"write"}),
    )
    .await;
    let client = &created["client"];
    let key = client["client_id"].as_str().unwrap();
    let path = format!("/v1/clients/{}", client["id"].as_str().unwrap());
    let track = async |id: &str| {
        send_json(
            &app,
            Method::POST,
            "/track",
            id,
            "application/json",
            Some(json!({"type":"track","payload":{"name":"example"}})),
        )
        .await
        .0
    };
    let mut update =
        json!({"disabled":true,"expires_at":null,"cors_origins":["https://app.example.test"]});
    assert_eq!(
        send(Method::PATCH, &path, update.clone()).await.0,
        StatusCode::OK
    );
    assert_eq!(track(key).await, StatusCode::UNAUTHORIZED);
    update["disabled"] = json!(false);
    update["expires_at"] = json!(i64::MAX);
    assert_eq!(
        send(Method::PATCH, &path, update.clone()).await.0,
        StatusCode::BAD_REQUEST
    );
    update["expires_at"] = json!(1);
    assert_eq!(
        send(Method::PATCH, &path, update.clone()).await.0,
        StatusCode::OK
    );
    assert_eq!(track(key).await, StatusCode::UNAUTHORIZED);
    update["expires_at"] = Value::Null;
    assert_eq!(send(Method::PATCH, &path, update).await.0, StatusCode::OK);
    assert_eq!(track(key).await, StatusCode::ACCEPTED);
    let (status, rotated) = send(Method::POST, &format!("{path}/rotate"), json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(rotated["client_secret"], created["client_secret"]);
    assert_eq!(
        rotated["client"]["cors_origins"][0],
        "https://app.example.test"
    );
    assert_eq!(track(key).await, StatusCode::UNAUTHORIZED);
    let new_key = rotated["client"]["client_id"].as_str().unwrap();
    assert_eq!(track(new_key).await, StatusCode::ACCEPTED);
    assert_eq!(
        send_json(&app, Method::GET, "/v1/security", new_key, "", None)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn project_origins_restrict_default_client() {
    let (app, cid, project) = setup_app().await;
    let (status, _) = send_json(
        &app,
        Method::PATCH,
        &format!("/v1/projects/{project}"),
        &cid,
        "application/json",
        Some(json!({"name":"Synthetic","cors_origins":["https://allowed.example.test"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let req = Request::post("/track")
        .header("origin", "https://other.example.test")
        .header("trackdock-client-id", cid)
        .body(Body::from(r#"{"type":"track","payload":{"name":"synth"}}"#))
        .unwrap();
    assert_eq!(
        app.oneshot(req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn bootstrap_and_invitation_are_transactional() {
    let store = SqliteStore::open_in_memory().await.unwrap();
    store.ensure_default_project().await.unwrap();
    let (a, b) = tokio::join!(
        store.register_user("one@example.test", "One", "hash", None, false, None),
        store.register_user("two@example.test", "Two", "hash", None, false, None)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let (user, personal) = a.or(b).unwrap();
    assert!(!personal);
    let other = store
        .create_user("other@example.test", "Other", "hash")
        .await
        .unwrap();
    let (org, _, _) = store.create_org("Other", other.id).await.unwrap();
    let inv = store
        .create_org_invite(
            org.id,
            &user.email,
            trackdock_core::OrgRole::Read,
            None,
            chrono::Utc::now().timestamp_millis() + 60000,
        )
        .await
        .unwrap();
    assert!(store
        .register_user(&user.email, "Duplicate", "hash", Some(&inv), false, None)
        .await
        .is_err());
    // Membership can change between issuing an invitation and accepting it.
    store
        .upsert_org_member(org.id, user.id, trackdock_core::OrgRole::Owner)
        .await
        .unwrap();
    assert_eq!(
        store.accept_invite(&inv, &user).await.unwrap(),
        trackdock_core::OrgRole::Owner
    );
    assert!(store.accept_invite(&inv, &user).await.is_err());
}

#[tokio::test]
async fn erase_forgets_sessions_for_devices_with_an_existing_alias() {
    let (app, cid, _) = setup_app().await;
    let view = json!({"type":"track","payload":{"name":"screen_view","deviceId":"synth_anon"}});
    let identify =
        json!({"type":"identify","payload":{"profileId":"synth_user","deviceId":"synth_anon"}});
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!([identify, view])),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (_, deleted) = send_json(
        &app,
        Method::DELETE,
        "/v1/profiles/synth_user",
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(deleted["deleted_events"], 1);
    send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(view),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let now = chrono::Utc::now().timestamp_millis();
    let (_,m)=send_json(&app,Method::POST,"/v1/query/metrics",&cid,"application/json",
      Some(json!({"project_id":Uuid::nil(),"range":{"start_ms":now-10000,"end_ms":now,"timezone":"UTC"},"filters":[],"compare_previous":false}))).await;
    assert_eq!(m["total_events"], 1);
    assert_eq!(m["bounce_rate"], 100.0);
}

#[tokio::test]
async fn desktop_app_events_resolve_source_session_os_and_strip_app_scheme_referrer() {
    let (app, cid, _project_id) = setup_app().await;

    // 1. Desktop event sent from Electron main process / Tauri Rust (no browser UA, explicit source=desktop,
    //    persistent deviceId, app-scheme referrer tauri://localhost, runtime/os in properties)
    let req = Request::builder()
        .method(Method::POST)
        .uri("/track")
        .header("trackdock-client-id", &cid)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "source": "desktop",
                    "deviceId": "desktop_install_synth_01",
                    "path": "/workspace",
                    "origin": "tauri://localhost",
                    "referrer": "tauri://localhost/home",
                    "properties": {
                        "runtime": "Tauri",
                        "os": "macOS",
                        "os_arch": "arm64",
                        "app_version": "1.2.0"
                    }
                }
            })
            .to_string(),
        ))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    tokio::time::sleep(Duration::from_millis(120)).await;

    let now_ms = chrono::Utc::now().timestamp_millis();
    let (status, ev_page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000 },
            "limit": 10
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "ev_page={ev_page}");
    let ev = &ev_page["events"][0];
    assert_eq!(ev["source"], "desktop");
    assert_eq!(ev["device_id"], "desktop_install_synth_01");
    assert_eq!(ev["os"], "macOS");
    assert_eq!(ev["browser"], "Tauri");
    assert_eq!(ev["device"], "desktop");
    assert_eq!(ev["channel"], "direct");
    assert_eq!(ev["referrer"], "");
    assert!(!ev["session_id"].as_str().unwrap_or("").is_empty(), "desktop events must track sessions");
}

fn encode_base64_synth(input: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 { TABLE[((n >> 6) & 0x3f) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[(n & 0x3f) as usize] as char } else { '=' });
    }
    out
}

#[tokio::test]
async fn mcp_openpanel_parity_token_auth_rbac_tools_resources_and_prompts() {
    let (app, default_cid, _default_pid) = setup_app().await;

    // 1. Seed synthetic analytics data (web pageviews, AI referral, signup, revenue)
    let events = vec![
        json!({
            "type": "track",
            "payload": {
                "name": "screen_view",
                "profileId": "synth_user_1",
                "deviceId": "synth_dev_1",
                "path": "/pricing",
                "referrer": "https://chatgpt.com/",
                "properties": { "plan": "pro" }
            }
        }),
        json!({
            "type": "track",
            "payload": {
                "name": "signup_completed",
                "profileId": "synth_user_1",
                "deviceId": "synth_dev_1",
                "path": "/signup",
                "referrer": "https://chatgpt.com/"
            }
        }),
        json!({
            "type": "track",
            "payload": {
                "name": "$revenue",
                "profileId": "synth_user_1",
                "deviceId": "synth_dev_1",
                "path": "/checkout",
                "referrer": "https://chatgpt.com/",
                "revenue": 149.0,
                "currency": "USD",
                "properties": { "plan": "pro" }
            }
        }),
    ];
    for ev in events {
        let (st, _) = send_json(&app, Method::POST, "/track", &default_cid, "application/json", Some(ev)).await;
        assert_eq!(st, StatusCode::ACCEPTED);
    }
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 2. Create a second project in the same org to verify Read vs Root project scoping
    let (st, proj2) = send_json(
        &app,
        Method::POST,
        "/v1/projects",
        &default_cid,
        "application/json",
        Some(json!({ "name": "Synthetic Second App", "project_type": "app", "domain": "com.synth.app" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "proj2={proj2}");
    let proj2_slug = proj2["project"]["slug"].as_str().unwrap().to_string();

    // 3. Mint a dedicated `read` client and a dedicated `root` client on the default project
    let (st, read_cli) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &default_cid,
        "application/json",
        Some(json!({ "name": "Synth MCP Read", "mode": "read" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "read_cli={read_cli}");
    let read_token = encode_base64_synth(&format!(
        "{}:{}",
        read_cli["client"]["client_id"].as_str().unwrap(),
        read_cli["client_secret"].as_str().unwrap()
    ));

    let (st, root_cli) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &default_cid,
        "application/json",
        Some(json!({ "name": "Synth MCP Root", "mode": "root" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "root_cli={root_cli}");
    let root_token = encode_base64_synth(&format!(
        "{}:{}",
        root_cli["client"]["client_id"].as_str().unwrap(),
        root_cli["client_secret"].as_str().unwrap()
    ));

    // Helper for calling `/mcp` with OpenPanel-style Bearer token or `?token=` query param
    let call_mcp = |uri: String, bearer: Option<String>, body: Value| {
        let app = app.clone();
        async move {
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri(&uri)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::HOST, "analytics.synth.test");
            if let Some(b) = bearer {
                builder = builder.header(header::AUTHORIZATION, format!("Bearer {b}"));
            }
            let req = builder.body(Body::from(body.to_string())).unwrap();
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, json)
        }
    };

    // 4. Read client via `?token=` on `/mcp` alias: gets 30 read tools, blocked from write & other projects
    let (st, list_read) = call_mcp(
        format!("/mcp?token={read_token}"),
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "list_read={list_read}");
    let read_tools = list_read["result"]["tools"].as_array().unwrap();
    assert_eq!(read_tools.len(), 38, "read client should expose exactly 38 read tools");
    assert!(read_tools.iter().any(|t| t["name"] == "query_geo_pages"));
    assert!(read_tools.iter().any(|t| t["name"] == "query_geo_trends"));
    assert!(read_tools.iter().any(|t| t["name"] == "query_geo_path_detail"));
    assert!(read_tools.iter().any(|t| t["name"] == "query_search_engines"));
    assert!(read_tools.iter().any(|t| t["name"] == "query_gsc_overview"));
    assert!(read_tools.iter().any(|t| t["name"] == "query_gsc_queries"));
    assert!(read_tools.iter().any(|t| t["name"] == "query_gsc_pages"));
    assert!(!read_tools.iter().any(|t| t["name"] == "run_geo_site_audit"));
    assert!(!read_tools.iter().any(|t| t["name"] == "create_dashboard"));

    // Read client attempting write tool directly -> denied
    let (st, denied_write) = call_mcp(
        "/mcp".into(),
        Some(read_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "create_dashboard", "arguments": { "name": "Blocked" } }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(denied_write["result"]["isError"], true);

    // Read client list_projects only sees its own project (count == 1)
    let (_, lp_read) = call_mcp(
        "/mcp".into(),
        Some(read_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "list_projects", "arguments": {} }
        }),
    )
    .await;
    let lp_read_data: Value = serde_json::from_str(lp_read["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(lp_read_data["count"], 1);

    // 5. Root client via `Authorization: Bearer <base64>` on `/mcp`: gets 40 tools + org projects
    let (st, init_resp) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({ "jsonrpc": "2.0", "id": 10, "method": "initialize", "params": { "protocolVersion": "2025-03-26" } }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(init_resp["result"]["protocolVersion"], "2025-03-26");
    assert!(init_resp["result"]["capabilities"]["resources"].is_object());
    assert!(init_resp["result"]["capabilities"]["prompts"].is_object());

    let (st, list_root) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/list" }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_root["result"]["tools"].as_array().unwrap().len(), 49);

    // Root client sees both projects and can query second project by project_slug
    let (_, lp_root) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": { "name": "list_projects", "arguments": {} }
        }),
    )
    .await;
    let lp_root_data: Value = serde_json::from_str(lp_root["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(lp_root_data["count"], 2);

    let (_, proj2_urls) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": { "name": "get_dashboard_urls", "arguments": { "project_slug": proj2_slug } }
        }),
    )
    .await;
    assert_ne!(proj2_urls["result"]["isError"], true, "proj2_urls={proj2_urls}");
    let proj2_urls_data: Value = serde_json::from_str(proj2_urls["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(proj2_urls_data["urls"]["overview"].as_str().unwrap().starts_with("http://analytics.synth.test/"));

    // 6. Ergonomic analytics tools (revenue summary, AI referrals, top pages, flat-param funnel)
    let (_, rev_resp) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": { "name": "query_revenue_summary", "arguments": { "hours": 24 } }
        }),
    )
    .await;
    let rev_data: Value = serde_json::from_str(rev_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!((rev_data["total_revenue"].as_f64().unwrap() - 149.0).abs() < 0.01);
    assert_eq!(rev_data["paying_customers"], 1);

    let (_, ai_resp) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "tools/call",
            "params": { "name": "query_ai_referrals", "arguments": { "hours": 24 } }
        }),
    )
    .await;
    let ai_data: Value = serde_json::from_str(ai_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(ai_data["ai_visitors"], 1);

    let (_, funnel_resp) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 16,
            "method": "tools/call",
            "params": {
                "name": "query_funnel",
                "arguments": { "steps": ["screen_view", "signup_completed", "$revenue"], "hours": 24 }
            }
        }),
    )
    .await;
    let funnel_data: Value = serde_json::from_str(funnel_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(funnel_data["steps"].as_array().unwrap().len(), 3);
    assert_eq!(funnel_data["steps"][2]["users"], 1);

    // 7. Full Dashboard + Report + get_report_data + Alert SSRF guard lifecycle via MCP
    let (_, dash_resp) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 17,
            "method": "tools/call",
            "params": { "name": "create_dashboard", "arguments": { "name": "MCP AI Board", "description": "Created via MCP" } }
        }),
    )
    .await;
    let dash_data: Value = serde_json::from_str(dash_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let dash_id = dash_data["dashboard"]["id"].as_str().unwrap().to_string();

    let (_, chart_resp) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 18,
            "method": "tools/call",
            "params": {
                "name": "create_report",
                "arguments": {
                    "dashboard_id": dash_id,
                    "name": "AI Channel Split",
                    "chart_type": "bar",
                    "group": "AI Growth",
                    "breakdown": "ai_engine",
                    "events": ["$all"],
                    "agg": "count"
                }
            }
        }),
    )
    .await;
    let chart_data: Value = serde_json::from_str(chart_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let chart_id = chart_data["report"]["id"].as_str().unwrap().to_string();
    assert_eq!(chart_data["report"]["query_spec"]["group"], "AI Growth");

    let (_, run_report) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 19,
            "method": "tools/call",
            "params": { "name": "get_report_data", "arguments": { "chart_id": chart_id, "hours": 24 } }
        }),
    )
    .await;
    assert_ne!(run_report["result"]["isError"], true, "run_report={run_report}");
    let run_report_data: Value = serde_json::from_str(run_report["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(!run_report_data["data"]["rows"].as_array().unwrap().is_empty());

    // SSRF guard on create_alert blocks loopback webhook URL
    let (_, ssrf_alert) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": {
                "name": "create_alert",
                "arguments": {
                    "name": "Bad SSRF Alert",
                    "kind": "event_realtime",
                    "condition_spec": { "event_name": "$revenue" },
                    "channels_spec": [{ "type": "webhook", "url": "http://127.0.0.1:8080/hook" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(ssrf_alert["result"]["isError"], true);

    // 8. MCP Resources & Prompts
    let (_, res_list) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({ "jsonrpc": "2.0", "id": 21, "method": "resources/list" }),
    )
    .await;
    assert_eq!(res_list["result"]["resources"].as_array().unwrap().len(), 3);

    let (_, res_read) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 22,
            "method": "resources/read",
            "params": { "uri": "trackdock://project/dashboards" }
        }),
    )
    .await;
    let res_text = res_read["result"]["contents"][0]["text"].as_str().unwrap();
    assert!(res_text.contains("MCP AI Board"));

    let (_, prompts_list) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({ "jsonrpc": "2.0", "id": 23, "method": "prompts/list" }),
    )
    .await;
    assert_eq!(prompts_list["result"]["prompts"].as_array().unwrap().len(), 5);

    let (_, prompt_get) = call_mcp(
        "/mcp".into(),
        Some(root_token.clone()),
        json!({
            "jsonrpc": "2.0",
            "id": 24,
            "method": "prompts/get",
            "params": { "name": "ai_geo_report", "arguments": { "hours": "168" } }
        }),
    )
    .await;
    assert!(prompt_get["result"]["messages"][0]["content"]["text"].as_str().unwrap().contains("query_crawler_summary"));
}

#[tokio::test]
async fn query_sessions_lists_filters_and_paginates_visitor_sessions() {
    let (app, cid, _pid) = setup_app().await;

    // Session 1: engaged multi-event session (not bounce) from Google
    for (path, name) in [("/landing", "screen_view"), ("/pricing", "screen_view")] {
        let req = Request::builder()
            .method(Method::POST)
            .uri("/track")
            .header("trackdock-client-id", &cid)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::USER_AGENT, "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/128.0.0.0 Safari/537.36")
            .body(Body::from(
                json!({
                    "type": "track",
                    "payload": {
                        "name": name,
                        "deviceId": "synth_sess_dev_1",
                        "profileId": "usr_engaged",
                        "path": path,
                        "referrer": "https://www.google.com/search?q=trackdock"
                    }
                })
                .to_string(),
            ))
            .unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::ACCEPTED);
    }

    // Session 2: single-event anonymous bounce session
    let req = Request::builder()
        .method(Method::POST)
        .uri("/track")
        .header("trackdock-client-id", &cid)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::USER_AGENT, "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Firefox/129.0")
        .body(Body::from(
            json!({
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "deviceId": "synth_sess_dev_2",
                    "path": "/docs/quickstart"
                }
            })
            .to_string(),
        ))
        .unwrap();
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::ACCEPTED);

    tokio::time::sleep(Duration::from_millis(120)).await;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let range = json!({ "start_ms": now_ms - 60_000, "end_ms": now_ms + 60_000, "timezone": "UTC" });

    // Full list returns both sessions
    let (st, all) = send_json(
        &app,
        Method::POST,
        "/v1/query/sessions",
        &cid,
        "application/json",
        Some(json!({ "range": range, "limit": 20, "offset": 0 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "all={all}");
    assert_eq!(all["total"], 2);
    assert_eq!(all["sessions"].as_array().unwrap().len(), 2);

    // Bounce=true returns only the single-event anonymous session
    let (st, bounced) = send_json(
        &app,
        Method::POST,
        "/v1/query/sessions",
        &cid,
        "application/json",
        Some(json!({ "range": range, "bounce": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "bounced={bounced}");
    assert_eq!(bounced["total"], 1);
    assert_eq!(bounced["sessions"][0]["entry_path"], "/docs/quickstart");
    assert_eq!(bounced["sessions"][0]["is_bounce"], true);

    // Search by entry_path + OS filter returns engaged session
    let (st, filtered) = send_json(
        &app,
        Method::POST,
        "/v1/query/sessions",
        &cid,
        "application/json",
        Some(json!({ "range": range, "bounce": false, "search": "pricing" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "filtered={filtered}");
    assert_eq!(filtered["total"], 1);
    assert_eq!(filtered["sessions"][0]["entry_path"], "/landing");
    assert_eq!(filtered["sessions"][0]["exit_path"], "/pricing");
    assert_eq!(filtered["sessions"][0]["profile_id"], "usr_engaged");
    assert_eq!(filtered["sessions"][0]["is_bounce"], false);
}

async fn op_send(app: &axum::Router, cid: &str, event: Value) -> (StatusCode, Value) {
    let req = Request::post("/track")
        .header("openpanel-client-id", cid)
        .header("openpanel-sdk-name", "web")
        .header("openpanel-sdk-version", "1.5.0")
        .header("content-type", "application/json")
        .body(Body::from(event.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn openpanel_official_web_session_groups_revenue_and_replay() {
    let (app, cid, pid) = setup_app().await;
    let now = chrono::Utc::now();
    let stamp = (now - chrono::Duration::seconds(20)).to_rfc3339();
    let range =
        json!({"start_ms":now.timestamp_millis()-60000,"end_ms":now.timestamp_millis()+60000});
    let (status, first) = op_send(&app, &cid, json!({"type":"track","payload":{
        "name":"screen_view", "properties":{"__path":"https://app.example.test/docs?utm_source=synth&utm_campaign=a%20b&token=omit",
        "__referrer":"https://ref.example.test/", "__deviceId":"synth_dev","__timestamp":stamp, "__title":"Docs"}
    }})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");
    assert_eq!(first["deviceId"], "synth_dev");
    let sid = first["sessionId"].as_str().unwrap();
    assert!(!sid.is_empty());

    for event in [
        json!({"type":"group","payload":{"id":"org_demo","name":"Demo","type":"company","properties":{"tier":"demo"}}}),
        json!({"type":"identify","payload":{"profileId":42,"deviceId":"synth_dev","properties":{"plan":"demo"}}}),
        json!({"type":"assign_group","payload":{"profileId":42,"groupIds":["org_demo"]}}),
        json!({"type":"ai","payload":{"kind":"generation","profileId":42,"deviceId":"synth_dev","groups":["org_demo"],
            "model":"synth_model","traceId":"trace_demo","usage":{"inputTokens":32,"outputTokens":5},
            "cost":0.002,"latencyMs":300,"timestamp":now.to_rfc3339(),"privacyMode":true,"input":"omit"}}),
    ] {
        let (status, result) = op_send(&app, &cid, event).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{result}");
    }
    let (_, last) = op_send(&app,&cid,json!({"type":"track","payload":{"name":"revenue",
        "profileId":42,"groups":["org_demo"],"properties":{"__deviceId":"synth_dev","__revenue":2000}
    }})).await;
    assert_eq!(last["sessionId"], sid);
    let chunk = json!({"type":"replay","payload":{"sessionId":sid,"chunk_index":0,"events_count":1,
        "started_at":stamp,"ended_at":stamp,"payload":"[{\"type\":2,\"data\":{}}]"}});
    for _ in 0..2 {
        assert_eq!(
            op_send(&app, &cid, chunk.clone()).await.0,
            StatusCode::ACCEPTED
        );
    }
    let (_, segments) = send_json(
        &app,
        Method::GET,
        &format!("/v1/query/replays/{sid}"),
        &cid,
        "",
        None,
    )
    .await;
    assert_eq!(segments.as_array().unwrap().len(), 1);
    assert_eq!(segments[0]["payload"][0]["type"], 2);
    // Navigation restarts the recorder counter, even when the browsing session continues.
    for (index, seconds_ago) in [(1, 15), (0, 10)] {
        let mut next = chunk.clone();
        let time = (now - chrono::Duration::seconds(seconds_ago)).to_rfc3339();
        next["payload"]["chunk_index"] = json!(index);
        next["payload"]["started_at"] = json!(time);
        next["payload"]["ended_at"] = json!(time);
        assert_eq!(op_send(&app, &cid, next).await.0, StatusCode::ACCEPTED);
    }
    let (_, segments) = send_json(
        &app,
        Method::GET,
        &format!("/v1/query/replays/{sid}"),
        &cid,
        "",
        None,
    )
    .await;
    let order: Vec<_> = segments
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["seq"].as_u64().unwrap())
        .collect();
    assert_eq!(order, [0, 1, 0]);
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (_, page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &cid,
        "application/json",
        Some(json!({"project_id":pid,"range":range,"filters":[],"limit":20})),
    )
    .await;
    let rows = page["events"].as_array().unwrap();
    assert_eq!(rows.len(), 3, "{rows:?}");
    let view = rows.iter().find(|e| e["name"] == "screen_view").unwrap();
    assert_eq!(view["session_id"], sid);
    assert_eq!(view["path"], "/docs");
    assert_eq!(view["origin"], "https://app.example.test");
    assert_eq!(view["utm_source"], "synth");
    assert_eq!(view["utm_campaign"], "a b");
    assert_eq!(view["referrer"], "https://ref.example.test/");
    assert_eq!(view["created_at_ms"], now.timestamp_millis() - 20000);
    assert!(!view.to_string().contains("token=omit"));
    let revenue = rows.iter().find(|e| e["name"] == "$revenue").unwrap();
    assert_eq!(revenue["revenue"], 20.0);
    assert_eq!(revenue["currency"], "USD");
    assert_eq!(revenue["properties"]["group_id"], "org_demo");
    assert_eq!(revenue["properties"]["group_name"], "Demo");
    let ai = rows.iter().find(|e| e["name"] == "$ai_generation").unwrap();
    assert_eq!(ai["profile_id"], "42");
    assert_eq!(ai["properties"]["trace_id"], "trace_demo");
    assert_eq!(ai["properties"]["input_tokens"], 32);
    assert_eq!(ai["properties"]["cost_usd"], 0.002);
    assert!(!ai.to_string().contains("omit"));
}

#[tokio::test]
async fn openpanel_rejects_invalid_envelopes_and_preserves_native_contract() {
    let (app, cid, _) = setup_app().await;
    for event in [
        json!({"type":"unknown","payload":{}}),
        json!({"type":"replay","payload":{"sessionId":"synth","payload":"invalid"}}),
        json!({"type":"ai","payload":{"kind":"unknown","traceId":"synth"}}),
        json!({"type":"ai","payload":{"kind":"span","traceId":"synth","latencyMs":-1}}),
        json!({"type":"ai","payload":{"kind":"trace","traceId":"synth","cost":"invalid"}}),
        json!({"type":"track","payload":{"name":"revenue","properties":{"__revenue":100,"currency":42}}}),
        json!({"type":"track","payload":{"name":"revenue","properties":{"__revenue":"bad"}}}),
        json!({"type":"group","payload":{"id":"","name":"Demo","type":"company"}}),
    ] {
        assert_eq!(op_send(&app, &cid, event).await.0, StatusCode::BAD_REQUEST);
    }
    let (_, resp) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!({"type":"revenue","payload":{"revenue":20,"currency":"USD"}})),
    )
    .await;
    assert_eq!(resp, json!({"accepted":1}));
}

#[tokio::test]
async fn openpanel_ai_uses_trace_fields_without_billing_or_raw_content() {
    let (app, cid, pid) = setup_app().await;
    for kind in ["trace", "span", "generation", "embedding"] {
        let (status, _) = op_send(&app, &cid, json!({"type":"ai","payload":{
            "kind":kind,"traceId":"synth_trace","spanId":"synth_span","parentId":"synth_parent",
            "input":"raw_input","output":"raw_output","tools":["raw_tool"],"error":{"message":"raw_error"},
            "properties":{"__revenue":100}
        }})).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{kind}");
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    let now = chrono::Utc::now().timestamp_millis();
    let (_, page) = send_json(&app, Method::POST, "/v1/query/events", &cid, "application/json",
        Some(json!({"project_id":pid,"range":{"start_ms":now-60000,"end_ms":now+60000},"filters":[],"limit":20}))).await;
    let events = page["events"].as_array().unwrap();
    assert_eq!(events.len(), 4);
    for event in events {
        assert!(event["revenue"].is_null());
        assert_eq!(event["properties"]["parent_id"], "synth_parent");
        assert_eq!(event["properties"]["span_id"], "synth_span");
        assert_eq!(event["properties"]["status"], "error");
        assert!(!event.to_string().contains("raw_"));
    }
}

#[tokio::test]
async fn openpanel_non_event_calls_keep_active_session_and_currency_units() {
    let (app, cid, pid) = setup_app().await;
    let (_, first) = op_send(
        &app,
        &cid,
        json!({"type":"track","payload":{"name":"start"}}),
    )
    .await;
    assert!(first["sessionId"].is_string());
    for event in [
        json!({"type":"identify","payload":{"profileId":"synth_actor","properties":{"plan":"demo"}}}),
        json!({"type":"increment","payload":{"profileId":"synth_actor","property":"visits"}}),
        json!({"type":"group","payload":{"id":"synth_g","type":"org","name":"Synthetic"}}),
        json!({"type":"assign_group","payload":{"profileId":"synth_actor","groupIds":["synth_g"]}}),
        json!({"type":"track","payload":{"profileId":"synth_actor","name":"revenue","properties":{"__revenue":300,"__currency":"jpy"}}}),
        json!({"type":"track","payload":{"profileId":"synth_actor","name":"revenue","properties":{"__revenue":1250,"currency":"KWD"}}}),
    ] {
        let (status, result) = op_send(&app, &cid, event.clone()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(result["sessionId"], first["sessionId"], "{event}");
        assert_eq!(result["deviceId"], first["deviceId"]);
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    let now = chrono::Utc::now().timestamp_millis();
    let (_,metrics) = send_json(&app,Method::POST,"/v1/query/metrics",&cid,"application/json",
        Some(json!({"project_id":pid,"range":{"start_ms":now-60000,"end_ms":now+60000},"filters":[]}))).await;
    assert_eq!(
        metrics["revenue_by_currency"],
        json!({"JPY":300.0,"KWD":1.25})
    );
    assert_eq!(metrics["total_events"], 3);
}

#[tokio::test]
async fn openpanel_group_metadata_round_trip_is_project_scoped() {
    let store = SqliteStore::open_in_memory().await.unwrap();
    let project = store.ensure_default_project().await.unwrap().project_id;
    for name in ["first", "latest"] {
        store
            .upsert_analytics_group(project, "synth_group", json!({"name":name}))
            .await
            .unwrap();
    }
    assert!(store
        .analytics_group(Uuid::nil(), "synth_group")
        .await
        .unwrap()
        .is_none());
    let snapshot = store.export_metadata_snapshot().await.unwrap();
    let other = SqliteStore::open_in_memory().await.unwrap();
    other.import_metadata_snapshot(&snapshot).await.unwrap();
    assert_eq!(
        other.analytics_group(project, "synth_group").await.unwrap(),
        Some(json!({"name":"latest"}))
    );
}

#[tokio::test]
async fn openpanel_assign_group_requires_profile_and_refreshes_cached_group_metadata() {
    let (app, cid, pid) = setup_app().await;

    // Missing profileId on assign_group must be rejected rather than creating an anonymous profile.
    let (status, _) = op_send(
        &app,
        &cid,
        json!({"type":"assign_group","payload":{"groupIds":["synth_g"]}}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Seed group -> emit event (populates cache) -> rename group (refreshes cache) -> next event sees new name.
    assert_eq!(
        op_send(
            &app,
            &cid,
            json!({"type":"group","payload":{"id":"synth_g","type":"company","name":"Original Co"}})
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        op_send(
            &app,
            &cid,
            json!({"type":"track","payload":{"name":"step_one","groups":["synth_g"]}})
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        op_send(
            &app,
            &cid,
            json!({"type":"group","payload":{"id":"synth_g","type":"company","name":"Renamed Co"}})
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        op_send(
            &app,
            &cid,
            json!({"type":"track","payload":{"name":"step_two","groups":["synth_g"]}})
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );

    tokio::time::sleep(Duration::from_millis(120)).await;
    let now = chrono::Utc::now().timestamp_millis();
    let (_, page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &cid,
        "application/json",
        Some(json!({"project_id":pid,"range":{"start_ms":now-60000,"end_ms":now+60000},"filters":[],"limit":10})),
    )
    .await;
    let events = page["events"].as_array().unwrap();
    let e1 = events.iter().find(|e| e["name"] == "step_one").unwrap();
    let e2 = events.iter().find(|e| e["name"] == "step_two").unwrap();
    assert_eq!(e1["properties"]["group_name"], "Original Co");
    assert_eq!(e2["properties"]["group_name"], "Renamed Co");
}

#[tokio::test]
async fn oauth_google_github_and_oidc_login_security_and_invites() {
    use axum::routing::{get, post};
    use std::collections::HashMap;

    // Spin up a local mock OAuth2 / OIDC Identity Provider for hermetic end-to-end testing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let idp_addr = listener.local_addr().unwrap();
    let idp_base = format!("http://{idp_addr}");
    let idp_base_clone = idp_base.clone();

    let idp_router = axum::Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let base = idp_base_clone.clone();
                async move {
                    axum::Json(json!({
                        "issuer": base,
                        "authorization_endpoint": format!("{base}/oidc/authorize"),
                        "token_endpoint": format!("{base}/token"),
                        "userinfo_endpoint": format!("{base}/oidc/userinfo"),
                    }))
                }
            }),
        )
        .route(
            "/token",
            post(|body: String| async move {
                // Ensure PKCE code_verifier is always included in token exchange.
                assert!(
                    body.contains("code_verifier=") && body.contains("grant_type=authorization_code"),
                    "missing PKCE fields in token exchange body: {body}"
                );
                let code = body
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("code="))
                    .unwrap_or("unknown");
                axum::Json(json!({
                    "access_token": format!("tok_{code}"),
                    "token_type": "Bearer"
                }))
            }),
        )
        .route(
            "/google/userinfo",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                match auth {
                    "Bearer tok_google_owner" => axum::Json(json!({
                        "email": "owner@example.test",
                        "email_verified": true,
                        "name": "Owner Synth"
                    })),
                    _ => axum::Json(json!({
                        "email": "unverified@example.test",
                        "email_verified": false,
                        "name": "Bad"
                    })),
                }
            }),
        )
        .route(
            "/github/user",
            get(|| async move {
                axum::Json(json!({
                    "login": "synth_gh",
                    "name": "GitHub Invitee",
                    "email": null
                }))
            }),
        )
        .route(
            "/github/emails",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                match auth {
                    "Bearer tok_gh_unverified" => axum::Json(json!([
                        { "email": "ghost@example.test", "primary": true, "verified": false }
                    ])),
                    "Bearer tok_gh_stranger" => axum::Json(json!([
                        { "email": "stranger@example.test", "primary": true, "verified": true }
                    ])),
                    "Bearer tok_gh_invitee" => axum::Json(json!([
                        { "email": "old@example.test", "primary": false, "verified": false },
                        { "email": "invitee@example.test", "primary": true, "verified": true }
                    ])),
                    _ => axum::Json(json!([])),
                }
            }),
        )
        .route(
            "/oidc/userinfo",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if auth == "Bearer tok_oidc_owner" {
                    axum::Json(json!({
                        "email": "owner@example.test",
                        "email_verified": true,
                        "preferred_username": "owner_sso"
                    }))
                } else {
                    axum::Json(json!({
                        "email": "owner@example.test"
                    }))
                }
            }),
        );

    let idp_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, idp_router).await;
    });

    let env_map = HashMap::from([
        ("TRACKDOCK_REQUIRE_AUTH", "true".to_string()),
        ("TRACKDOCK_ALLOW_REGISTRATION", "false".to_string()),
        ("TRACKDOCK_PUBLIC_URL", "https://analytics.example.test".to_string()),
        ("GOOGLE_CLIENT_ID", "g_cid".to_string()),
        ("GOOGLE_CLIENT_SECRET", "g_sec".to_string()),
        ("TRACKDOCK_OAUTH_GOOGLE_AUTH_URL", format!("{idp_base}/google/authorize")),
        ("TRACKDOCK_OAUTH_GOOGLE_TOKEN_URL", format!("{idp_base}/token")),
        ("TRACKDOCK_OAUTH_GOOGLE_USERINFO_URL", format!("{idp_base}/google/userinfo")),
        ("GITHUB_CLIENT_ID", "gh_cid".to_string()),
        ("GITHUB_CLIENT_SECRET", "gh_sec".to_string()),
        ("TRACKDOCK_OAUTH_GITHUB_AUTH_URL", format!("{idp_base}/github/authorize")),
        ("TRACKDOCK_OAUTH_GITHUB_TOKEN_URL", format!("{idp_base}/token")),
        ("TRACKDOCK_OAUTH_GITHUB_USERINFO_URL", format!("{idp_base}/github/user")),
        ("TRACKDOCK_OAUTH_GITHUB_EMAILS_URL", format!("{idp_base}/github/emails")),
        ("TRACKDOCK_OIDC_ISSUER", idp_base.clone()),
        ("TRACKDOCK_OIDC_CLIENT_ID", "oidc_cid".to_string()),
        ("TRACKDOCK_OIDC_CLIENT_SECRET", "oidc_sec".to_string()),
        ("TRACKDOCK_OIDC_DISPLAY_NAME", "SynthSSO".to_string()),
    ]);
    let config = TrackdockConfig::from_lookup(|k| env_map.get(k).cloned()).unwrap();
    let store = Arc::new(SqliteStore::open_in_memory().await.unwrap());
    let _ = store.ensure_default_project().await.unwrap();
    let dispatcher = ShardedIngestDispatcher::spawn_with_meta(
        store.clone(),
        Some(store.clone()),
        2,
        128,
        50,
        Duration::from_millis(25),
    );
    let cache = trackdock_api::cache::build_cache(&config.cache);
    let realtime = trackdock_api::realtime::build_realtime_broker(&config.queue, &dispatcher).await;
    let auth_secret =
        trackdock_api::resolve_or_create_auth_secret(&(store.clone() as Arc<dyn MetadataStore>))
            .await
            .unwrap();
    let app = build_router(AppState {
        config: Arc::new(config),
        meta: store.clone(),
        events: store,
        dispatcher,
        geoip: trackdock_ingest::GeoIpResolver::disabled(),
        asn: Default::default(),
        crawler_ranges: Default::default(),
        cache,
        realtime,
        auth_secret,
    });

    // 1. `/v1/auth/status` advertises all 3 configured providers without exposing secrets.
    let status_resp = app
        .clone()
        .oneshot(Request::builder().uri("/v1/auth/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status_body: Value = serde_json::from_slice(
        &status_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(
        status_body["oauth_providers"],
        json!([
            { "id": "github", "name": "GitHub" },
            { "id": "google", "name": "Google" },
            { "id": "oidc", "name": "SynthSSO" }
        ])
    );

    // Helper to invoke `/start` and extract (state, cookie, authorize_location).
    async fn start_oauth(
        app: axum::Router,
        provider: &str,
        invite: Option<&str>,
    ) -> (String, String, String) {
        let uri = match invite {
            Some(tok) => format!("/v1/auth/oauth/{provider}/start?invite_token={tok}"),
            None => format!("/v1/auth/oauth/{provider}/start"),
        };
        let resp = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FOUND);
        let loc = resp
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let set_cookie = resp
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(set_cookie.contains("HttpOnly"));
        assert!(set_cookie.contains("SameSite=Lax"));
        assert!(set_cookie.contains("Secure"));
        let cookie_pair = set_cookie.split(';').next().unwrap().to_string();
        let parsed = reqwest::Url::parse(&loc).unwrap();
        let state_val = parsed
            .query_pairs()
            .find(|(k, _)| k == "state")
            .map(|(_, v)| v.into_owned())
            .unwrap();
        assert!(parsed
            .query_pairs()
            .any(|(k, v)| k == "code_challenge_method" && v == "S256"));
        (state_val, cookie_pair, loc)
    }

    // 2. Login CSRF check: mismatched cookie is rejected without consuming valid state.
    let (state_val, cookie_pair, _) = start_oauth(app.clone(), "google", None).await;
    let csrf_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/auth/oauth/google/callback?code=google_owner&state={state_val}"
                ))
                .header(header::COOKIE, "td_oauth_state=forged_state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(csrf_resp.status(), StatusCode::FOUND);
    assert_eq!(
        csrf_resp.headers().get(header::LOCATION).unwrap(),
        "/login#oauth_error=invalid_state"
    );

    // 3. Google OAuth claims first Owner, issues one-time exchange code, and rejects code replay.
    let cb_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/auth/oauth/google/callback?code=google_owner&state={state_val}"
                ))
                .header(header::COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cb_resp.status(), StatusCode::FOUND);
    let cb_loc = cb_resp
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let exchange_code = cb_loc
        .strip_prefix("/login#oauth_code=")
        .expect("expected fragment oauth_code")
        .to_string();

    let ex_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/oauth/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "code": exchange_code })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ex_resp.status(), StatusCode::OK);
    let ex_body: Value = serde_json::from_slice(
        &ex_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(ex_body["user"]["email"], "owner@example.test");
    let owner_token = ex_body["token"].as_str().unwrap().to_string();
    let owner_org_id = ex_body["orgs"][0]["org"]["id"].as_str().unwrap().to_string();

    // Replay of one-time exchange code must be rejected.
    let replay_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/oauth/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "code": exchange_code })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_resp.status(), StatusCode::UNAUTHORIZED);

    // Password login on an OAuth-provisioned account must never succeed.
    let pw_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "owner@example.test",
                        "password": "any-password-attempt"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pw_resp.status(), StatusCode::UNAUTHORIZED);

    // 4. GitHub OAuth rejects unverified email and rejects uninvited user when registration disabled.
    for (gh_code, expected_err) in [
        ("gh_unverified", "email_unverified"),
        ("gh_stranger", "registration_disabled"),
    ] {
        let (st, ck, _) = start_oauth(app.clone(), "github", None).await;
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!(
                        "/v1/auth/oauth/github/callback?code={gh_code}&state={st}"
                    ))
                    .header(header::COOKIE, &ck)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.headers().get(header::LOCATION).unwrap(),
            &format!("/login#oauth_error={expected_err}")
        );
    }

    // 5. GitHub OAuth with valid org invite registers the invited user and joins the org.
    let inv_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/orgs/{owner_org_id}/invites"))
                .header(header::AUTHORIZATION, format!("Bearer {owner_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "invitee@example.test",
                        "role": "write"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(inv_resp.status(), StatusCode::CREATED);
    let inv_body: Value = serde_json::from_slice(
        &inv_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let invite_token = inv_body["token"].as_str().unwrap().to_string();

    let (st_inv, ck_inv, _) = start_oauth(app.clone(), "github", Some(&invite_token)).await;
    let gh_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/auth/oauth/github/callback?code=gh_invitee&state={st_inv}"
                ))
                .header(header::COOKIE, &ck_inv)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let gh_code = gh_ok
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("/login#oauth_code=")
        .unwrap()
        .to_string();
    let gh_ex = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/oauth/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "code": gh_code })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gh_ex.status(), StatusCode::OK);
    let gh_ex_body: Value = serde_json::from_slice(
        &gh_ex.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(gh_ex_body["user"]["email"], "invitee@example.test");
    assert_eq!(gh_ex_body["joined_org_id"], owner_org_id);
    assert_eq!(gh_ex_body["orgs"][0]["role"], "write");

    // 6. Generic OIDC auto-discovers endpoints and signs in the existing owner.
    let (st_oidc, ck_oidc, oidc_loc) = start_oauth(app.clone(), "oidc", None).await;
    assert!(oidc_loc.starts_with(&format!("{idp_base}/oidc/authorize")));
    let oidc_cb = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/auth/oauth/oidc/callback?code=oidc_owner&state={st_oidc}"
                ))
                .header(header::COOKIE, &ck_oidc)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let oidc_code = oidc_cb
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("/login#oauth_code=")
        .unwrap()
        .to_string();
    let oidc_ex = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/oauth/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "code": oidc_code })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oidc_ex.status(), StatusCode::OK);
    let oidc_ex_body: Value = serde_json::from_slice(
        &oidc_ex.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(oidc_ex_body["user"]["email"], "owner@example.test");
    assert!(!oidc_ex_body["token"].as_str().unwrap().is_empty());

    idp_handle.abort();
}

#[tokio::test]
async fn transfer_project_enforces_dual_org_admin_resolves_slug_clash_and_preserves_data() {
    let (app, _, _) = setup_app_with_auth(true).await;

    // 1. Register Owner A (creates Org A with default project) and create Org B (with a same-slug project).
    let reg_a = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "alice@example.test",
                        "name": "Alice",
                        "password": "synthetic_password_1",
                        "org_name": "Source Org"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reg_a.status(), StatusCode::CREATED);
    let body_a: Value = serde_json::from_slice(
        &reg_a.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let token_a = body_a["token"].as_str().unwrap().to_string();
    let org_a_id = body_a["orgs"][0]["org"]["id"].as_str().unwrap().to_string();

    // Create Org B owned by Alice.
    let create_org_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/orgs")
                .header(header::AUTHORIZATION, format!("Bearer {token_a}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "name": "Target Org" })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_org_b.status(), StatusCode::CREATED);
    let org_b_body: Value = serde_json::from_slice(
        &create_org_b.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let org_b_id = org_b_body["org"]["id"].as_str().unwrap().to_string();

    // Register User B with their own Org C (Alice is NOT a member of Org C).
    let reg_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "bob@example.test",
                        "name": "Bob",
                        "password": "synthetic_password_2",
                        "org_name": "Bob Org"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reg_b.status(), StatusCode::CREATED);
    let body_b: Value = serde_json::from_slice(
        &reg_b.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let org_c_id = body_b["orgs"][0]["org"]["id"].as_str().unwrap().to_string();

    // Create a project named "Imported App" in both Org A and Org B to force a slug collision.
    let create_proj = |app: axum::Router, token: String, org_id: String| async move {
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/projects")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "org_id": org_id,
                            "name": "Imported App",
                            "domain": "app.example.test"
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        let v: Value = serde_json::from_slice(
            &resp.into_body().collect().await.unwrap().to_bytes(),
        )
        .unwrap();
        (
            v["project"]["id"].as_str().unwrap().to_string(),
            v["project"]["slug"].as_str().unwrap().to_string(),
            v["client"]["client_id"].as_str().unwrap().to_string(),
        )
    };
    let (proj_a_id, slug_a, cid_a) = create_proj(app.clone(), token_a.clone(), org_a_id.clone()).await;
    let (_, slug_b, _) = create_proj(app.clone(), token_a.clone(), org_b_id.clone()).await;
    assert_eq!(slug_a, slug_b);

    // Track an event into `proj_a_id` before transfer.
    let (track_status, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid_a,
        "application/json",
        Some(json!({ "type": "track", "payload": { "name": "before_transfer", "path": "/home" } })),
    )
    .await;
    assert_eq!(track_status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 2. Reject transferring into an org where caller is NOT a member (Org C).
    let unauth_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/projects/{proj_a_id}/transfer"))
                .header(header::AUTHORIZATION, format!("Bearer {token_a}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "target_org_id": org_c_id })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

    // 3. Reject transferring into the same org (400).
    let same_org_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/projects/{proj_a_id}/transfer"))
                .header(header::AUTHORIZATION, format!("Bearer {token_a}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "target_org_id": org_a_id })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(same_org_resp.status(), StatusCode::BAD_REQUEST);

    // 4. Transfer `proj_a_id` from Org A -> Org B: succeeds, resolves slug clash, preserves events & client key.
    let ok_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/projects/{proj_a_id}/transfer"))
                .header(header::AUTHORIZATION, format!("Bearer {token_a}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "target_org_id": org_b_id })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    let moved: Value = serde_json::from_slice(
        &ok_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(moved["org_id"], org_b_id);
    assert_ne!(moved["slug"], slug_b, "slug clash in target org must be disambiguated");
    assert!(moved["slug"].as_str().unwrap().starts_with(&slug_a));

    // Existing client_id & tracked events remain queryable under the transferred project.
    let now = chrono::Utc::now().timestamp_millis();
    let query_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/query/events")
                .header(header::AUTHORIZATION, format!("Bearer {token_a}"))
                .header("trackdock-client-id", &cid_a)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "project_id": proj_a_id,
                        "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 },
                        "filters": [],
                        "limit": 10
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(query_resp.status(), StatusCode::OK);
    let q_body: Value = serde_json::from_slice(
        &query_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(q_body["events"].as_array().unwrap().len(), 1);
    assert_eq!(q_body["events"][0]["name"], "before_transfer");
}

#[tokio::test]
async fn crawler_verification_requires_a_trusted_reporter_and_matching_bot() {
    let (app, cid, _) = setup_app().await;
    let (_, key) = send_json(
        &app,
        Method::POST,
        "/v1/clients",
        &cid,
        "application/json",
        Some(json!({"name":"Synthetic reporter","mode":"write"})),
    )
    .await;
    let now = chrono::Utc::now().timestamp_millis();
    let hit = json!({"path":"/docs","user_agent":"OAI-SearchBot/1.0","client_ip":"192.0.2.5"});
    for secret in ["invalid", key["client_secret"].as_str().unwrap()] {
        let payload = if secret == "invalid" {
            json!([hit])
        } else {
            json!([hit,
                {"path":"/","user_agent":"OAI-SearchBot/1.0","client_ip":"2001:db8::1"},
                {"path":"/","user_agent":"OAI-SearchBot/1.0","client_ip":"198.51.100.2"},
                {"path":"/","user_agent":"OAI-SearchBot/1.0","client_ip":"invalid"},
                {"path":"/","user_agent":"GPTBot/1.0","bot_name":"OAI-SearchBot","client_ip":"192.0.2.5"},
                {"path":"/","user_agent":"NotOAI-SearchBot/1.0","client_ip":"192.0.2.5"},
                {"path":"/","user_agent":"ClaudeBot/1.0","client_ip":"192.0.2.5"}
            ])
        };
        let req = Request::post("/v1/ingest/crawlers")
            .header(
                "trackdock-client-id",
                key["client"]["client_id"].as_str().unwrap(),
            )
            .header("trackdock-client-secret", secret)
            .body(Body::from(payload.to_string()))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::ACCEPTED
        );
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    let (_, summary) = send_json(
        &app,
        Method::POST,
        "/v1/geo/crawlers/summary",
        &cid,
        "application/json",
        Some(json!({"range":{
            "start_ms":now-10000,"end_ms":now+10000,"timezone":"UTC"
        }})),
    )
    .await;
    let rows = summary["by_source"].as_array().unwrap();
    for (status, count) in [("verified", 2), ("suspected", 1), ("unverified", 5)] {
        let hits: u64 = rows
            .iter()
            .filter(|r| r["verification"] == status)
            .map(|r| r["hits"].as_u64().unwrap())
            .sum();
        assert_eq!(hits, count, "{summary}");
    }
}

#[tokio::test]
async fn instance_admin_controls_all_orgs_users_and_live_settings() {
    let (app, _cid, _dir) = setup_app().await;

    // 1. Register first user (synthetic) -> automatically becomes Instance Admin
    let reg1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "synth_admin@example.test",
                        "name": "Synth Admin",
                        "password": "synthetic-password-1",
                        "org_name": "Alpha Org"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reg1.status(), StatusCode::CREATED);
    let reg1_body: Value =
        serde_json::from_slice(&reg1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let admin_token = reg1_body["token"].as_str().unwrap().to_string();
    let admin_id = reg1_body["user"]["id"].as_str().unwrap().to_string();
    assert_eq!(reg1_body["user"]["is_instance_admin"], true);

    // 2. Register second user (synthetic) -> normal user, creates separate Beta Org
    let reg2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "synth_tenant@example.test",
                        "name": "Synth Tenant",
                        "password": "synthetic-password-2",
                        "org_name": "Beta Org"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reg2.status(), StatusCode::CREATED);
    let reg2_body: Value =
        serde_json::from_slice(&reg2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let tenant_token = reg2_body["token"].as_str().unwrap().to_string();
    let tenant_id = reg2_body["user"]["id"].as_str().unwrap().to_string();
    let beta_org_id = reg2_body["orgs"][0]["org"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(reg2_body["user"]["is_instance_admin"], false);

    // 3. Non-admin is rejected from /v1/admin/*
    let non_admin_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/overview")
                .header(header::AUTHORIZATION, format!("Bearer {tenant_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(non_admin_resp.status(), StatusCode::UNAUTHORIZED);

    // 4. Instance Admin sees BOTH Alpha Org and Beta Org in /v1/admin/overview & /v1/admin/orgs
    let overview_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/overview")
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(overview_resp.status(), StatusCode::OK);
    let overview: Value = serde_json::from_slice(
        &overview_resp.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(overview["stats"]["total_orgs"], 2);
    assert_eq!(overview["stats"]["total_users"], 2);
    assert_eq!(overview["stats"]["active_admins"], 1);
    assert_eq!(overview["topology"]["tier"], "l0");

    // 5. Instance Admin updates Beta Org plan, quota, and suspends it
    let patch_org = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/admin/orgs/{beta_org_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "plan": "pro",
                        "status": "suspended",
                        "monthly_event_limit": 500000,
                        "retention_days": 90
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_org.status(), StatusCode::OK);
    let patched_org: Value =
        serde_json::from_slice(&patch_org.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(patched_org["plan"], "pro");
    assert_eq!(patched_org["status"], "suspended");
    assert_eq!(patched_org["monthly_event_limit"], 500000);
    assert_eq!(patched_org["retention_days"], 90);

    // Suspended org blocks project creation by tenant
    let blocked_proj = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/projects")
                .header(header::AUTHORIZATION, format!("Bearer {tenant_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "org_id": beta_org_id,
                        "name": "Blocked Project"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(blocked_proj.status(), StatusCode::UNAUTHORIZED);

    // Clearing monthly_event_limit with explicit null resets it to unlimited (null)
    let clear_limit = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/admin/orgs/{beta_org_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "status": "active",
                        "monthly_event_limit": null
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(clear_limit.status(), StatusCode::OK);
    let cleared: Value =
        serde_json::from_slice(&clear_limit.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(cleared["status"], "active");
    assert!(cleared["monthly_event_limit"].is_null());

    // 6. Live instance settings toggle disables public registration immediately
    let disable_reg = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/v1/admin/settings")
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "allow_registration": false })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disable_reg.status(), StatusCode::OK);

    let reg3 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "synth_blocked@example.test",
                        "name": "Blocked User",
                        "password": "synthetic-password-3"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reg3.status(), StatusCode::UNAUTHORIZED);

    // 7. Self-demotion & self-disable are rejected (400)
    let self_demote = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/admin/users/{admin_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "is_instance_admin": false })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(self_demote.status(), StatusCode::BAD_REQUEST);

    // 8. Disabling tenant immediately blocks login and invalidates bearer auth_status
    let disable_tenant = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/admin/users/{tenant_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "disabled": true })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disable_tenant.status(), StatusCode::OK);

    let login_disabled = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "email": "synth_tenant@example.test",
                        "password": "synthetic-password-2"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_disabled.status(), StatusCode::UNAUTHORIZED);

    let status_disabled = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/auth/status")
                .header(header::AUTHORIZATION, format!("Bearer {tenant_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status_body: Value = serde_json::from_slice(
        &status_disabled.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    assert_eq!(status_body["authenticated"], false);

    // 9. Admin can delete Beta Org and disabled tenant user
    let del_org = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/admin/orgs/{beta_org_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_org.status(), StatusCode::NO_CONTENT);

    let del_user = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/admin/users/{tenant_id}"))
                .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_user.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn dodo_payments_webhook_ingests_payment_and_refund_with_attribution() {
    let (app, cid, _dir) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();

    // 1. Visitor arrives via ChatGPT referral and identifies as synth_dodo_buyer
    let (st_pv, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!({
            "type": "track",
            "payload": {
                "name": "screen_view",
                "profileId": "synth_dodo_buyer",
                "deviceId": "dev_dodo_1",
                "path": "/pricing",
                "referrer": "https://chatgpt.com/",
                "timestamp": now - 5_000
            }
        })),
    )
    .await;
    assert_eq!(st_pv, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(120)).await;

    // 2. Dodo Payments sends payment.succeeded ($49.00)
    let (st_pay, pay_body) = send_json(
        &app,
        Method::POST,
        "/v1/webhooks/dodo",
        &cid,
        "application/json",
        Some(json!({
            "type": "payment.succeeded",
            "data": {
                "payment_id": "pay_dodo_http_1",
                "total_amount": 4900,
                "currency": "USD",
                "customer": { "email": "buyer@example.test" },
                "metadata": { "profileId": "synth_dodo_buyer", "plan": "pro" }
            }
        })),
    )
    .await;
    assert_eq!(st_pay, StatusCode::ACCEPTED);
    assert_eq!(pay_body["accepted"], 1);

    // 3. Dodo Payments sends partial refund.succeeded (-$10.00) via alias endpoint
    let (st_ref, ref_body) = send_json(
        &app,
        Method::POST,
        "/v1/webhooks/dodopayments",
        &cid,
        "application/json",
        Some(json!({
            "type": "refund.succeeded",
            "data": {
                "refund_id": "ref_dodo_http_1",
                "payment_id": "pay_dodo_http_1",
                "amount": 1000,
                "currency": "USD",
                "metadata": { "profileId": "synth_dodo_buyer" }
            }
        })),
    )
    .await;
    assert_eq!(st_ref, StatusCode::ACCEPTED);
    assert_eq!(ref_body["accepted"], 1);

    // 4. Non-revenue Dodo event is ignored cleanly
    let (st_ign, ign_body) = send_json(
        &app,
        Method::POST,
        "/v1/webhooks/dodo",
        &cid,
        "application/json",
        Some(json!({
            "type": "payment.failed",
            "data": { "payment_id": "pay_dodo_fail", "amount": 9900 }
        })),
    )
    .await;
    assert_eq!(st_ign, StatusCode::OK);
    assert_eq!(ign_body["ignored"], true);

    tokio::time::sleep(Duration::from_millis(150)).await;

    // 5. Net revenue ($49 - $10 = $39) is recorded and attributed to AI Search (ChatGPT)
    let (st_m, metrics) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "project_id": "00000000-0000-0000-0000-000000000000",
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000, "timezone": "UTC" },
            "filters": []
        })),
    )
    .await;
    assert_eq!(st_m, StatusCode::OK);
    assert_eq!(metrics["total_revenue"], 39.0);
    assert_eq!(metrics["revenue_by_currency"]["USD"], 39.0);

    let (st_ev, ev_page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &cid,
        "application/json",
        Some(json!({
            "project_id": "00000000-0000-0000-0000-000000000000",
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000, "timezone": "UTC" },
            "event_name": "$revenue",
            "filters": [],
            "limit": 10
        })),
    )
    .await;
    assert_eq!(st_ev, StatusCode::OK);
    let rev_events = ev_page["events"].as_array().unwrap();
    assert_eq!(rev_events.len(), 2);
    assert!(rev_events
        .iter()
        .all(|e| e["properties"]["provider"] == "dodo_payments" && e["ai_engine"] == "chatgpt"));
}

#[tokio::test]
async fn track_strips_self_referrals_matching_origin_or_project_domain() {
    let (app, cid, _pid) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();

    // Self-referral matching event origin (including www. variant)
    let (st1, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!({
            "type": "track",
            "payload": {
                "name": "screen_view",
                "path": "/pricing",
                "origin": "https://synth.example.test",
                "referrer": "https://www.synth.example.test/features",
                "timestamp": now
            }
        })),
    )
    .await;
    assert_eq!(st1, StatusCode::ACCEPTED);

    // External referral must still be preserved
    let (st2, _) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!({
            "type": "track",
            "payload": {
                "name": "screen_view",
                "path": "/",
                "origin": "https://synth.example.test",
                "referrer": "https://chatgpt.com/",
                "timestamp": now + 10
            }
        })),
    )
    .await;
    assert_eq!(st2, StatusCode::ACCEPTED);

    tokio::time::sleep(Duration::from_millis(150)).await;

    let (st_ev, ev_page) = send_json(
        &app,
        Method::POST,
        "/v1/query/events",
        &cid,
        "application/json",
        Some(json!({
            "project_id": "00000000-0000-0000-0000-000000000000",
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000, "timezone": "UTC" },
            "event_name": "screen_view",
            "filters": [],
            "limit": 10
        })),
    )
    .await;
    assert_eq!(st_ev, StatusCode::OK);
    let events = ev_page["events"].as_array().unwrap();
    let self_ref_ev = events.iter().find(|e| e["path"] == "/pricing").unwrap();
    assert_eq!(self_ref_ev["referrer"], "");
    assert_eq!(self_ref_ev["channel"], "direct");

    let ext_ref_ev = events.iter().find(|e| e["path"] == "/").unwrap();
    assert_eq!(ext_ref_ev["referrer"], "https://chatgpt.com/");
    assert_eq!(ext_ref_ev["channel"], "ai_search");
    assert_eq!(ext_ref_ev["ai_engine"], "chatgpt");
}

#[tokio::test]
async fn oauth_mutual_binding_and_account_settings() {
    use axum::routing::{get, post};
    use std::collections::HashMap;

    // Spin up a local mock OAuth2 provider supporting distinct GitHub & Google identities
    // with completely different emails to verify true mutual binding.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let idp_addr = listener.local_addr().unwrap();
    let idp_base = format!("http://{idp_addr}");

    let idp_router = axum::Router::new()
        .route(
            "/token",
            post(|body: String| async move {
                assert!(body.contains("code_verifier="));
                let code = body
                    .split('&')
                    .find_map(|kv| kv.strip_prefix("code="))
                    .unwrap_or("unknown");
                axum::Json(json!({
                    "access_token": format!("tok_{code}"),
                    "token_type": "Bearer"
                }))
            }),
        )
        .route(
            "/google/userinfo",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                match auth {
                    "Bearer tok_g_alice" => axum::Json(json!({
                        "sub": "google-sub-alice-001",
                        "email": "alice.google@example.test",
                        "email_verified": true,
                        "name": "Alice Google"
                    })),
                    "Bearer tok_g_bob" => axum::Json(json!({
                        "sub": "google-sub-bob-002",
                        "email": "bob.google@example.test",
                        "email_verified": true,
                        "name": "Bob Google"
                    })),
                    _ => axum::Json(json!({
                        "sub": "google-sub-other-999",
                        "email": "other@example.test",
                        "email_verified": true,
                        "name": "Other"
                    })),
                }
            }),
        )
        .route(
            "/github/user",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                match auth {
                    "Bearer tok_gh_alice" => axum::Json(json!({
                        "id": 10001,
                        "login": "alice_gh",
                        "name": "Alice GitHub"
                    })),
                    "Bearer tok_gh_bob" => axum::Json(json!({
                        "id": 20002,
                        "login": "bob_gh",
                        "name": "Bob GitHub"
                    })),
                    _ => axum::Json(json!({
                        "id": 99999,
                        "login": "other_gh",
                        "name": "Other GitHub"
                    })),
                }
            }),
        )
        .route(
            "/github/emails",
            get(|headers: axum::http::HeaderMap| async move {
                let auth = headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                match auth {
                    "Bearer tok_gh_alice" => axum::Json(json!([
                        { "email": "alice.github@example.test", "primary": true, "verified": true }
                    ])),
                    "Bearer tok_gh_bob" => axum::Json(json!([
                        { "email": "bob.github@example.test", "primary": true, "verified": true }
                    ])),
                    _ => axum::Json(json!([
                        { "email": "other.gh@example.test", "primary": true, "verified": true }
                    ])),
                }
            }),
        );

    let idp_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, idp_router).await;
    });

    let env_map = HashMap::from([
        ("TRACKDOCK_REQUIRE_AUTH", "true".to_string()),
        ("TRACKDOCK_ALLOW_REGISTRATION", "true".to_string()),
        ("TRACKDOCK_PUBLIC_URL", "https://analytics.example.test".to_string()),
        ("GOOGLE_CLIENT_ID", "g_cid".to_string()),
        ("GOOGLE_CLIENT_SECRET", "g_sec".to_string()),
        ("TRACKDOCK_OAUTH_GOOGLE_AUTH_URL", format!("{idp_base}/google/authorize")),
        ("TRACKDOCK_OAUTH_GOOGLE_TOKEN_URL", format!("{idp_base}/token")),
        ("TRACKDOCK_OAUTH_GOOGLE_USERINFO_URL", format!("{idp_base}/google/userinfo")),
        ("GITHUB_CLIENT_ID", "gh_cid".to_string()),
        ("GITHUB_CLIENT_SECRET", "gh_sec".to_string()),
        ("TRACKDOCK_OAUTH_GITHUB_AUTH_URL", format!("{idp_base}/github/authorize")),
        ("TRACKDOCK_OAUTH_GITHUB_TOKEN_URL", format!("{idp_base}/token")),
        ("TRACKDOCK_OAUTH_GITHUB_USERINFO_URL", format!("{idp_base}/github/user")),
        ("TRACKDOCK_OAUTH_GITHUB_EMAILS_URL", format!("{idp_base}/github/emails")),
    ]);
    let config = TrackdockConfig::from_lookup(|k| env_map.get(k).cloned()).unwrap();
    let store = Arc::new(SqliteStore::open_in_memory().await.unwrap());
    let _ = store.ensure_default_project().await.unwrap();
    let dispatcher = ShardedIngestDispatcher::spawn_with_meta(
        store.clone(),
        Some(store.clone()),
        2,
        128,
        50,
        Duration::from_millis(25),
    );
    let cache = trackdock_api::cache::build_cache(&config.cache);
    let realtime = trackdock_api::realtime::build_realtime_broker(&config.queue, &dispatcher).await;
    let auth_secret =
        trackdock_api::resolve_or_create_auth_secret(&(store.clone() as Arc<dyn MetadataStore>))
            .await
            .unwrap();
    let app = build_router(AppState {
        config: Arc::new(config),
        meta: store.clone(),
        events: store.clone(),
        dispatcher,
        geoip: trackdock_ingest::GeoIpResolver::disabled(),
        asn: Default::default(),
        crawler_ranges: Default::default(),
        cache,
        realtime,
        auth_secret,
    });

    async fn oauth_login(app: axum::Router, provider: &str, code: &str) -> (String, Value) {
        let start = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/auth/oauth/{provider}/start"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(start.status(), StatusCode::FOUND);
        let loc = start.headers().get(header::LOCATION).unwrap().to_str().unwrap();
        let state_val = loc
            .split('?')
            .nth(1)
            .unwrap()
            .split('&')
            .find_map(|kv| kv.strip_prefix("state="))
            .unwrap()
            .to_string();
        let cookie_pair = start
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        let cb = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/auth/oauth/{provider}/callback?code={code}&state={state_val}"))
                    .header(header::COOKIE, &cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cb.status(), StatusCode::FOUND);
        let exchange_code = cb
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .strip_prefix("/login#oauth_code=")
            .expect("expected login oauth_code")
            .to_string();
        let ex = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/auth/oauth/exchange")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&json!({ "code": exchange_code })).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ex.status(), StatusCode::OK);
        let body: Value = serde_json::from_slice(&ex.into_body().collect().await.unwrap().to_bytes()).unwrap();
        (body["token"].as_str().unwrap().to_string(), body)
    }

    async fn oauth_link(app: axum::Router, bearer: &str, provider: &str, code: &str) -> String {
        let init = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/v1/account/oauth/{provider}/link"))
                    .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&json!({ "return_to": "/account" })).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(init.status(), StatusCode::OK);
        let init_body: Value = serde_json::from_slice(&init.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let start_url = init_body["url"].as_str().unwrap().to_string();

        let start = app
            .clone()
            .oneshot(Request::builder().uri(&start_url).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(start.status(), StatusCode::FOUND);
        let loc = start.headers().get(header::LOCATION).unwrap().to_str().unwrap();
        let state_val = loc
            .split('?')
            .nth(1)
            .unwrap()
            .split('&')
            .find_map(|kv| kv.strip_prefix("state="))
            .unwrap()
            .to_string();
        let cookie_pair = start
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();

        let cb = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/auth/oauth/{provider}/callback?code={code}&state={state_val}"))
                    .header(header::COOKIE, &cookie_pair)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cb.status(), StatusCode::FOUND);
        cb.headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    }

    // 1. Alice registers via GitHub (`alice.github@example.test`).
    let (alice_token, alice_login) = oauth_login(app.clone(), "github", "gh_alice").await;
    let alice_id = alice_login["user"]["id"].as_str().unwrap().to_string();

    // 2. GET /v1/account shows GitHub linked and has_password = false.
    let acct_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/account")
                .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(acct_resp.status(), StatusCode::OK);
    let acct: Value = serde_json::from_slice(&acct_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(acct["has_password"], false);
    assert_eq!(acct["oauth_accounts"].as_array().unwrap().len(), 1);
    assert_eq!(acct["oauth_accounts"][0]["provider"], "github");
    assert_eq!(acct["oauth_accounts"][0]["provider_username"], "alice_gh");

    // 3. Lockout guard: Alice cannot unlink her only sign-in method (GitHub) while passwordless.
    let unlink_blocked = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/account/oauth/github")
                .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unlink_blocked.status(), StatusCode::BAD_REQUEST);

    // 4. Alice links Google (`alice.google@example.test`, completely different email!).
    let link_loc = oauth_link(app.clone(), &alice_token, "google", "g_alice").await;
    assert_eq!(link_loc, "/account#oauth_linked=google");

    // 5. Logging in via Google now resolves directly to Alice's original account!
    let (_, google_login) = oauth_login(app.clone(), "google", "g_alice").await;
    assert_eq!(google_login["user"]["id"], alice_id);
    assert_eq!(google_login["user"]["email"], "alice.github@example.test");

    // 6. Now that Alice has both GitHub and Google, she can unlink GitHub safely.
    let unlink_gh = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/account/oauth/github")
                .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unlink_gh.status(), StatusCode::OK);

    // 7. Alice can re-link GitHub back, and set a password + update display name.
    let relink_loc = oauth_link(app.clone(), &alice_token, "github", "gh_alice").await;
    assert_eq!(relink_loc, "/account#oauth_linked=github");

    let rename_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/v1/account")
                .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&json!({ "name": "Alice Renamed" })).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rename_resp.status(), StatusCode::OK);

    let set_pw = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/account/password")
                .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&json!({ "new_password": "synthetic_pw_123" })).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(set_pw.status(), StatusCode::OK);

    // Alice can now log in via email + password as well.
    let pw_login = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/login")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&json!({
                    "email": "alice.github@example.test",
                    "password": "synthetic_pw_123"
                })).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pw_login.status(), StatusCode::OK);
    let pw_body: Value = serde_json::from_slice(&pw_login.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(pw_body["user"]["id"], alice_id);
    assert_eq!(pw_body["user"]["name"], "Alice Renamed");

    // 8. Bob registers via Email + Password, then links both GitHub and Google (reverse direction).
    let bob_reg = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/auth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&json!({
                    "email": "bob@example.test",
                    "name": "Bob Synth",
                    "password": "bob_password_123"
                })).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bob_reg.status(), StatusCode::CREATED);
    let bob_reg_body: Value = serde_json::from_slice(&bob_reg.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let bob_token = bob_reg_body["token"].as_str().unwrap().to_string();
    let bob_id = bob_reg_body["user"]["id"].as_str().unwrap().to_string();

    // 9. Conflict guard: Bob cannot steal Alice's already-linked Google account.
    let steal_loc = oauth_link(app.clone(), &bob_token, "google", "g_alice").await;
    assert_eq!(steal_loc, "/account#oauth_link_error=already_linked_other");

    // 10. Bob links his own Google and GitHub accounts; logging in via either resolves to Bob.
    assert_eq!(oauth_link(app.clone(), &bob_token, "google", "g_bob").await, "/account#oauth_linked=google");
    assert_eq!(oauth_link(app.clone(), &bob_token, "github", "gh_bob").await, "/account#oauth_linked=github");

    // Provider conflict: Bob cannot bind a second distinct GitHub account without unlinking first.
    assert_eq!(
        oauth_link(app.clone(), &bob_token, "github", "gh_other").await,
        "/account#oauth_link_error=provider_already_linked"
    );

    let (_, bob_g_login) = oauth_login(app.clone(), "google", "g_bob").await;
    assert_eq!(bob_g_login["user"]["id"], bob_id);
    let (_, bob_gh_login) = oauth_login(app.clone(), "github", "gh_bob").await;
    assert_eq!(bob_gh_login["user"]["id"], bob_id);

    // 11. Metadata snapshot round-trip preserves user_oauth_accounts.
    let snap = store.export_metadata_snapshot().await.unwrap();
    let links_arr = snap["user_oauth_accounts"].as_array().unwrap();
    assert_eq!(links_arr.len(), 4);
    let restored = SqliteStore::open_in_memory().await.unwrap();
    restored.import_metadata_snapshot(&snap).await.unwrap();
    let alice_uuid = uuid::Uuid::parse_str(&alice_id).unwrap();
    let restored_links = restored.list_user_oauth_accounts(alice_uuid).await.unwrap();
    assert_eq!(restored_links.len(), 2);

    idp_handle.abort();
}

#[tokio::test]
async fn ignores_bot_user_agents_by_default_and_allows_opt_out() {
    // 1. Default config (`ignore_bots = true`) drops automated bot beacons on /track
    // while keeping normal browser beacons and dedicated /v1/ingest/crawlers hits intact.
    let (app, cid, _) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();

    for bot_ua in [
        "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/130.0.0.0 Safari/537.36",
    ] {
        let req = Request::builder()
            .method(Method::POST)
            .uri("/track")
            .header("trackdock-client-id", &cid)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::USER_AGENT, bot_ua)
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "type": "track",
                    "payload": { "name": "screen_view", "path": "/bot-page", "timestamp": now }
                }))
                .unwrap(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["accepted"], 0, "bot UA {bot_ua} must be dropped");
    }

    // Normal browser event IS accepted.
    let human_req = Request::builder()
        .method(Method::POST)
        .uri("/track")
        .header("trackdock-client-id", &cid)
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            header::USER_AGENT,
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        )
        .body(Body::from(
            serde_json::to_vec(&json!({
                "type": "track",
                "payload": { "name": "screen_view", "path": "/human-page", "timestamp": now }
            }))
            .unwrap(),
        ))
        .unwrap();
    let human_resp = app.clone().oneshot(human_req).await.unwrap();
    assert_eq!(human_resp.status(), StatusCode::ACCEPTED);
    let human_body: Value =
        serde_json::from_slice(&human_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(human_body["accepted"], 1);

    // GEO crawler ingest endpoint remains completely unaffected by TRACKDOCK_IGNORE_BOTS.
    let (crawler_status, crawler_body) = send_json(
        &app,
        Method::POST,
        "/v1/ingest/crawlers",
        &cid,
        "application/json",
        Some(json!({
            "path": "/docs",
            "user_agent": "Mozilla/5.0 (compatible; OAI-SearchBot/1.0)"
        })),
    )
    .await;
    assert_eq!(crawler_status, StatusCode::ACCEPTED);
    assert_eq!(crawler_body["accepted"], 1);

    tokio::time::sleep(Duration::from_millis(80)).await;

    let (metrics_status, metrics_body) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 }
        })),
    )
    .await;
    assert_eq!(metrics_status, StatusCode::OK, "metrics={metrics_body}");
    assert_eq!(metrics_body["pageviews"], 1);
    assert_eq!(metrics_body["total_events"], 1);

    // 2. Explicit opt-out (`TRACKDOCK_IGNORE_BOTS=false`) preserves bot events.
    let store = Arc::new(SqliteStore::open_in_memory().await.unwrap());
    let client = store.ensure_default_project().await.unwrap();
    let opt_out_cfg = TrackdockConfig::from_lookup(|k| match k {
        "TRACKDOCK_REQUIRE_AUTH" => Some("false".into()),
        "TRACKDOCK_IGNORE_BOTS" => Some("false".into()),
        _ => None,
    })
    .unwrap();
    let dispatcher = ShardedIngestDispatcher::spawn_with_meta(
        store.clone(),
        Some(store.clone()),
        1,
        256,
        50,
        Duration::from_millis(25),
    );
    let cache = trackdock_api::cache::build_cache(&opt_out_cfg.cache);
    let realtime =
        trackdock_api::realtime::build_realtime_broker(&opt_out_cfg.queue, &dispatcher).await;
    let auth_secret =
        trackdock_api::resolve_or_create_auth_secret(&(store.clone() as Arc<dyn MetadataStore>))
            .await
            .unwrap();
    let opt_out_app = build_router(AppState {
        config: Arc::new(opt_out_cfg),
        meta: store.clone(),
        events: store,
        dispatcher,
        geoip: trackdock_ingest::GeoIpResolver::disabled(),
        asn: Default::default(),
        crawler_ranges: Default::default(),
        cache,
        realtime,
        auth_secret,
    });

    let bot_opt_out_req = Request::builder()
        .method(Method::POST)
        .uri("/track")
        .header("trackdock-client-id", &client.client_id)
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            header::USER_AGENT,
            "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
        )
        .body(Body::from(
            serde_json::to_vec(&json!({
                "type": "track",
                "payload": { "name": "screen_view", "path": "/bot-allowed", "timestamp": now }
            }))
            .unwrap(),
        ))
        .unwrap();
    let bot_opt_out_resp = opt_out_app.clone().oneshot(bot_opt_out_req).await.unwrap();
    assert_eq!(bot_opt_out_resp.status(), StatusCode::ACCEPTED);
    let bot_opt_out_body: Value = serde_json::from_slice(
        &bot_opt_out_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(bot_opt_out_body["accepted"], 1);
}

#[tokio::test]
async fn embeddable_widgets_lifecycle_public_data_and_svg_badge() {
    let (app, cid, _) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();

    // Seed a real browser screen_view so live counter, 30d badge, and realtime breakdowns have data.
    let track_req = Request::builder()
        .method(Method::POST)
        .uri("/track")
        .header("trackdock-client-id", &cid)
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            header::USER_AGENT,
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        )
        .header("cf-ipcountry", "US")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "path": "/pricing",
                    "referrer": "https://example.org/post",
                    "timestamp": now
                }
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(app.clone().oneshot(track_req).await.unwrap().status(), StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Enable all 3 widget types via PUT /v1/widgets/{type}.
    let (st_rt, rt_cfg) = send_json(
        &app,
        Method::PUT,
        "/v1/widgets/realtime",
        &cid,
        "application/json",
        Some(json!({
            "enabled": true,
            "options": {
                "show_countries": true,
                "show_referrers": false,
                "show_paths": true,
                "show_branding": true
            }
        })),
    )
    .await;
    assert_eq!(st_rt, StatusCode::OK, "rt_cfg={rt_cfg}");
    let rt_token = rt_cfg["token"].as_str().unwrap().to_string();

    let (st_cnt, cnt_cfg) = send_json(
        &app,
        Method::PUT,
        "/v1/widgets/counter",
        &cid,
        "application/json",
        Some(json!({ "enabled": true })),
    )
    .await;
    assert_eq!(st_cnt, StatusCode::OK);
    let cnt_token = cnt_cfg["token"].as_str().unwrap().to_string();

    let (st_bdg, bdg_cfg) = send_json(
        &app,
        Method::PUT,
        "/v1/widgets/badge",
        &cid,
        "application/json",
        Some(json!({ "enabled": true })),
    )
    .await;
    assert_eq!(st_bdg, StatusCode::OK);
    let bdg_token = bdg_cfg["token"].as_str().unwrap().to_string();

    // GET /v1/widgets lists all 3 widgets.
    let (st_list, list_body) = send_json(&app, Method::GET, "/v1/widgets", &cid, "", None).await;
    assert_eq!(st_list, StatusCode::OK);
    assert_eq!(list_body["widgets"].as_array().unwrap().len(), 3);

    // Public counter endpoint returns live count without auth headers.
    let cnt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/public/widgets/{cnt_token}/counter"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cnt_resp.status(), StatusCode::OK);
    let cnt_data: Value =
        serde_json::from_slice(&cnt_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(cnt_data["online_visitors"], 1);

    // Cross-type token misuse must return 404.
    let wrong_type = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/public/widgets/{cnt_token}/badge"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_type.status(), StatusCode::NOT_FOUND);

    // Public realtime respects options: paths enabled, referrers disabled.
    let rt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/public/widgets/{rt_token}/realtime"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_resp.status(), StatusCode::OK);
    let rt_data: Value =
        serde_json::from_slice(&rt_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(rt_data["online_visitors"], 1);
    assert_eq!(rt_data["per_minute"].as_array().unwrap().len(), 30);
    assert_eq!(rt_data["referrers"].as_array().unwrap().len(), 0);
    assert!(rt_data["paths"]
        .as_array()
        .unwrap()
        .iter()
        .any(|r| r["key"] == "/pricing"));

    // Public badge JSON & dynamic SVG (including theme=auto and flat style).
    let bdg_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/public/widgets/{bdg_token}/badge"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bdg_resp.status(), StatusCode::OK);
    let bdg_data: Value =
        serde_json::from_slice(&bdg_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bdg_data["visitors_30d"], 1);

    let svg_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "/v1/public/widgets/{bdg_token}/badge.svg?style=card&theme=auto&color=%233b82f6"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(svg_resp.status(), StatusCode::OK);
    assert_eq!(
        svg_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "image/svg+xml; charset=utf-8"
    );
    let svg_text =
        String::from_utf8(svg_resp.into_body().collect().await.unwrap().to_bytes().to_vec())
            .unwrap();
    assert!(svg_text.contains("<svg"));
    assert!(svg_text.contains("@media(prefers-color-scheme:dark)"));
    assert!(svg_text.contains("#3b82f6"));

    // Disabling a widget preserves its token and immediately revokes public access (404).
    let (st_off, off_cfg) = send_json(
        &app,
        Method::PUT,
        "/v1/widgets/badge",
        &cid,
        "application/json",
        Some(json!({ "enabled": false })),
    )
    .await;
    assert_eq!(st_off, StatusCode::OK);
    assert_eq!(off_cfg["token"], bdg_token);
    assert_eq!(off_cfg["enabled"], false);

    let revoked = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/public/widgets/{bdg_token}/badge.svg"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoked.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn proxied_client_ip_separates_visitors_ignores_proxy_cf_country_and_keeps_edge_rate_limit() {
    let (app, cid, _) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();
    let ua = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36";

    // Two distinct end-users proxied through the same Cloudflare orange-cloud server IP (198.51.100.1, KR).
    for (idx, visitor_ip) in ["203.0.113.10", "203.0.113.20"].iter().enumerate() {
        let req = Request::builder()
            .method(Method::POST)
            .uri("/e")
            .header("trackdock-client-id", &cid)
            .header(header::CONTENT_TYPE, "text/plain;charset=UTF-8")
            .header(header::USER_AGENT, ua)
            .header("cf-connecting-ip", "198.51.100.1")
            .header("cf-ipcountry", "KR")
            .header("trackdock-client-ip", *visitor_ip)
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "clientId": cid,
                    "type": "track",
                    "payload": {
                        "name": "screen_view",
                        "path": format!("/page-{idx}"),
                        "timestamp": now + (idx as i64 * 10)
                    }
                }))
                .unwrap(),
            ))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::ACCEPTED
        );
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Visitors must NOT collapse onto the proxy IP and must NOT inherit proxy's cf-ipcountry ("KR").
    let (st, metrics) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({ "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "metrics={metrics}");
    assert_eq!(metrics["unique_visitors"], 2);
    assert_eq!(metrics["pageviews"], 2);

    let (st_geo, countries) = send_json(
        &app,
        Method::POST,
        "/v1/query/breakdown",
        &cid,
        "application/json",
        Some(json!({ "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 }, "dimension": { "kind": "column", "name": "country" }, "agg": "count", "limit": 10 })),
    )
    .await;
    assert_eq!(st_geo, StatusCode::OK, "countries={countries}");
    let kr_count = countries["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["key"] == "KR")
        .count();
    assert_eq!(
        kr_count, 0,
        "proxied events must not inherit the proxy server's cf-ipcountry: {countries}"
    );

    // Rate limiting must still key on the trusted edge IP (cf-connecting-ip), so rotating
    // trackdock-client-ip from the same edge IP cannot bypass per-IP request limits.
    let (st_sec, sec) = send_json(&app, Method::GET, "/v1/security", &cid, "", None).await;
    assert_eq!(st_sec, StatusCode::OK);
    let mut updated_sec = sec.clone();
    updated_sec["ip"]["requests"] = json!(1);
    let (st_put, _) = send_json(
        &app,
        Method::PUT,
        "/v1/security",
        &cid,
        "application/json",
        Some(updated_sec),
    )
    .await;
    assert_eq!(st_put, StatusCode::OK);

    let send_spoofed = |client_ip: &str| {
        Request::builder()
            .method(Method::POST)
            .uri("/e")
            .header("trackdock-client-id", &cid)
            .header(header::CONTENT_TYPE, "text/plain;charset=UTF-8")
            .header(header::USER_AGENT, ua)
            .header("cf-connecting-ip", "198.51.100.99")
            .header("trackdock-client-ip", client_ip)
            .body(Body::from(
                serde_json::to_vec(&json!({
                    "clientId": cid,
                    "type": "track",
                    "payload": { "name": "screen_view", "path": "/rl", "timestamp": now }
                }))
                .unwrap(),
            ))
            .unwrap()
    };
    assert_eq!(
        app.clone().oneshot(send_spoofed("203.0.113.101")).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        app.clone().oneshot(send_spoofed("203.0.113.102")).await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn ingest_strips_client_spoofed_bot_properties() {
    let (app, cid, _) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();
    let req = Request::builder()
        .method(Method::POST)
        .uri("/e")
        .header("trackdock-client-id", &cid)
        .header(header::CONTENT_TYPE, "text/plain;charset=UTF-8")
        .header(
            header::USER_AGENT,
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        )
        .header("sec-ch-ua", "\"Chromium\";v=\"131\"")
        .header("sec-fetch-mode", "cors")
        .header("sec-fetch-site", "same-origin")
        .header("accept-language", "en-US,en;q=0.9")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "clientId": cid,
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "path": "/clean",
                    "timestamp": now,
                    "properties": {
                        "__bot": "1",
                        "__bot_reasons": "forged",
                        "plan": "pro"
                    }
                }
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let (st, metrics) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 },
            "filters": [{ "field": { "kind": "prop", "name": "__bot" }, "op": "is_not_set" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "metrics={metrics}");
    assert_eq!(metrics["pageviews"], 1);

    // A browser reporting W3C WebDriver (`clientSignals: ["webdriver"]`) must be tagged `__bot = "1"`
    // even when coming from a residential IP with complete Chrome headers.
    let bot_req = Request::builder()
        .method(Method::POST)
        .uri("/e")
        .header(header::CONTENT_TYPE, "application/json")
        .header(
            header::USER_AGENT,
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        )
        .header("sec-ch-ua", "\"Chromium\";v=\"131\"")
        .header("sec-fetch-mode", "cors")
        .header("sec-fetch-site", "same-origin")
        .header("accept-language", "en-US,en;q=0.9")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "clientId": cid,
                "type": "track",
                "payload": {
                    "name": "screen_view",
                    "path": "/webdriver-bot",
                    "referrer": "https://www.google.com/",
                    "timestamp": now + 1000,
                    "clientSignals": ["webdriver"]
                }
            }))
            .unwrap(),
        ))
        .unwrap();
    assert_eq!(app.clone().oneshot(bot_req).await.unwrap().status(), StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Exclude bots still sees only 1 human pageview; "only bots" sees the WebDriver hit.
    let (st_clean, clean_metrics) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 },
            "filters": [{ "field": { "kind": "prop", "name": "__bot" }, "op": "is_not_set" }]
        })),
    )
    .await;
    assert_eq!(st_clean, StatusCode::OK, "clean_metrics={clean_metrics}");
    assert_eq!(clean_metrics["pageviews"], 1);

    let (st_bots, bot_metrics) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now - 60_000, "end_ms": now + 60_000 },
            "filters": [{ "field": { "kind": "prop", "name": "__bot" }, "op": "is_set" }]
        })),
    )
    .await;
    assert_eq!(st_bots, StatusCode::OK, "bot_metrics={bot_metrics}");
    assert_eq!(bot_metrics["pageviews"], 1);
}

#[tokio::test]
async fn per_project_payment_webhook_secrets_isolate_projects_and_never_leak_raw_secret() {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    let (app, cid_a, _pid_a) = setup_app().await;

    // Create a second independent project B in the same Trackdock instance.
    let (st_proj, proj_b) = send_json(
        &app,
        Method::POST,
        "/v1/projects",
        &cid_a,
        "application/json",
        Some(json!({ "name": "Second Storefront", "domain": "shop-b.example.test" })),
    )
    .await;
    assert_eq!(st_proj, StatusCode::CREATED, "proj_b={proj_b}");
    let cid_b = proj_b["client"]["client_id"]
        .as_str()
        .expect("project B client_id")
        .to_string();

    // Configure distinct Stripe webhook signing secrets for Project A and Project B.
    let secret_a = "whsec_project_alpha_9981";
    let secret_b = "whsec_project_beta_4422";

    let (st_a, view_a) = send_json(
        &app,
        Method::PUT,
        "/v1/webhooks/settings/stripe",
        &cid_a,
        "application/json",
        Some(json!({ "signing_secret": secret_a })),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK, "view_a={view_a}");
    assert_eq!(view_a["configured"], true);
    assert_eq!(view_a["source"], "project");
    assert_eq!(view_a["secret_hint"], "whsec_••••9981");
    assert!(
        !view_a.to_string().contains(secret_a),
        "raw secret must never be returned: {view_a}"
    );

    let (st_b, view_b) = send_json(
        &app,
        Method::PUT,
        "/v1/webhooks/settings/stripe",
        &cid_b,
        "application/json",
        Some(json!({ "signing_secret": secret_b })),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK, "view_b={view_b}");
    assert_eq!(view_b["secret_hint"], "whsec_••••4422");

    // GET /v1/webhooks/settings lists all 3 providers with masked hints only.
    let (st_list, list_a) = send_json(
        &app,
        Method::GET,
        "/v1/webhooks/settings",
        &cid_a,
        "application/json",
        None,
    )
    .await;
    assert_eq!(st_list, StatusCode::OK, "list_a={list_a}");
    let webhooks = list_a["webhooks"].as_array().expect("webhooks array");
    assert_eq!(webhooks.len(), 3);
    let stripe_entry = webhooks
        .iter()
        .find(|w| w["provider"] == "stripe")
        .expect("stripe entry");
    assert_eq!(stripe_entry["source"], "project");
    assert_eq!(stripe_entry["secret_hint"], "whsec_••••9981");
    assert!(!list_a.to_string().contains(secret_a));

    let sign_stripe = |body: &[u8], secret: &str, ts: i64| -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(format!("{ts}.").as_bytes());
        mac.update(body);
        let sig = hex::encode(mac.finalize().into_bytes());
        format!("t={ts},v1={sig}")
    };

    let now_sec = chrono::Utc::now().timestamp();
    let payload_bytes = serde_json::to_vec(&json!({
        "id": "evt_proj_iso_1",
        "type": "checkout.session.completed",
        "created": now_sec,
        "data": {
            "object": {
                "id": "cs_proj_iso_1",
                "amount_total": 4900,
                "currency": "usd",
                "metadata": { "profileId": "buyer_iso_1" }
            }
        }
    }))
    .unwrap();

    // Signed with Project A secret -> accepted for Project A, rejected (401) for Project B.
    let sig_a = sign_stripe(&payload_bytes, secret_a, now_sec);
    let req_a_ok = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/webhooks/stripe?cid={cid_a}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("stripe-signature", &sig_a)
        .body(Body::from(payload_bytes.clone()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req_a_ok).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    let req_b_wrong = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/webhooks/stripe?cid={cid_b}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("stripe-signature", &sig_a)
        .body(Body::from(payload_bytes.clone()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req_b_wrong).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    // Signed with Project B secret -> accepted for Project B.
    let sig_b = sign_stripe(&payload_bytes, secret_b, now_sec);
    let req_b_ok = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/webhooks/stripe?cid={cid_b}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("stripe-signature", &sig_b)
        .body(Body::from(payload_bytes))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req_b_ok).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    // DELETE clears Project A's override cleanly.
    let (st_del, del_view) = send_json(
        &app,
        Method::DELETE,
        "/v1/webhooks/settings/stripe",
        &cid_a,
        "application/json",
        None,
    )
    .await;
    assert_eq!(st_del, StatusCode::OK, "del_view={del_view}");
    assert_eq!(del_view["source"], "none");
    assert_eq!(del_view["configured"], false);
}

#[tokio::test]
async fn gsc_oauth_flow_encrypted_storage_report_and_mcp_tools() {
    use axum::routing::{get as axum_get, post as axum_post};
    use tokio::net::TcpListener;

    // 1. Launch a local synthetic Google OAuth2 + Search Console mock HTTP server.
    let mock_router = axum::Router::new()
        .route(
            "/token",
            axum_post(|| async {
                axum::Json(json!({
                    "access_token": "ya29.synth_access_token",
                    "refresh_token": "1//synth_refresh_token_secret",
                    "expires_in": 3600
                }))
            }),
        )
        .route(
            "/userinfo",
            axum_get(|| async {
                axum::Json(json!({ "email": "seo_owner@example.test" }))
            }),
        )
        .route(
            "/webmasters/v3/sites",
            axum_get(|| async {
                axum::Json(json!({
                    "siteEntry": [
                        { "siteUrl": "sc-domain:example.test", "permissionLevel": "siteOwner" },
                        { "siteUrl": "https://unverified.example.test/", "permissionLevel": "siteUnverifiedUser" }
                    ]
                }))
            }),
        )
        .route(
            "/webmasters/v3/sites/{site_url}/searchAnalytics/query",
            axum_post(|axum::Json(body): axum::Json<Value>| async move {
                let dim = body["dimensions"][0].as_str().unwrap_or("");
                let start = body["startDate"].as_str().unwrap_or("");
                let is_curr = start >= "2026-12-10";
                let rows = match (dim, is_curr) {
                    ("date", true) => json!([
                        { "keys": ["2026-12-20"], "clicks": 90.0, "impressions": 1500.0, "ctr": 0.06, "position": 3.8 }
                    ]),
                    ("date", false) => json!([
                        { "keys": ["2026-12-01"], "clicks": 70.0, "impressions": 1200.0, "ctr": 0.058, "position": 4.5 }
                    ]),
                    ("query", true) => json!([
                        { "keys": ["acme analytics"], "clicks": 40.0, "impressions": 100.0, "ctr": 0.4, "position": 1.1 },
                        { "keys": ["rust analytics"], "clicks": 15.0, "impressions": 500.0, "ctr": 0.03, "position": 7.0 },
                        { "keys": ["open source geo"], "clicks": 8.0, "impressions": 400.0, "ctr": 0.02, "position": 2.0 }
                    ]),
                    ("query", false) => json!([
                        { "keys": ["rust analytics"], "clicks": 5.0, "impressions": 300.0, "ctr": 0.017, "position": 10.0 }
                    ]),
                    ("page", true) => json!([
                        { "keys": ["https://example.test/docs/geo"], "clicks": 20.0, "impressions": 500.0, "ctr": 0.04, "position": 2.5 },
                        { "keys": ["https://example.test/docs/install"], "clicks": 45.0, "impressions": 500.0, "ctr": 0.09, "position": 1.8 }
                    ]),
                    ("page", false) => json!([
                        { "keys": ["https://example.test/docs/geo"], "clicks": 50.0, "impressions": 500.0, "ctr": 0.10, "position": 2.4 }
                    ]),
                    ("device", _) => json!([
                        { "keys": ["DESKTOP"], "clicks": 70.0, "impressions": 1100.0, "ctr": 0.064, "position": 3.5 }
                    ]),
                    ("country", _) => json!([
                        { "keys": ["usa"], "clicks": 55.0, "impressions": 900.0, "ctr": 0.061, "position": 3.4 }
                    ]),
                    _ => json!([]),
                };
                axum::Json(json!({ "rows": rows }))
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_base = format!("http://{mock_addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_router).await;
    });

    // 2. Boot Trackdock with Google OAuth pointing at our local synthetic mock server.
    let store = Arc::new(
        SqliteStore::open_in_memory()
            .await
            .unwrap()
            .with_anonymous_dashboard(true),
    );
    let default_client = store.ensure_default_project().await.unwrap();
    let project_id = default_client.project_id;
    let cid = default_client.client_id.clone();

    let meta: Arc<dyn MetadataStore> = store.clone();
    let mut cfg = TrackdockConfig::from_lookup(|_| None).unwrap();
    cfg.require_auth = false;
    cfg.oauth.public_url = Some("https://analytics.example.test".into());
    cfg.oauth.google = Some(trackdock_core::OAuthProviderConfig {
        client_id: "synth_google_cid".into(),
        client_secret: "synth_google_secret".into(),
        redirect_uri: None,
        auth_url: Some(format!("{mock_base}/auth")),
        token_url: Some(format!("{mock_base}/token")),
        userinfo_url: Some(format!("{mock_base}/userinfo")),
        emails_url: None,
    });
    cfg.oauth.gsc_api_base_url = Some(mock_base.clone());

    let dispatcher = ShardedIngestDispatcher::spawn_with_meta(
        store.clone(),
        Some(store.clone()),
        2,
        1024,
        100,
        Duration::from_millis(20),
    );
    let cache = trackdock_api::cache::build_cache(&cfg.cache);
    let realtime =
        trackdock_api::realtime::build_realtime_broker(&cfg.queue, &dispatcher).await;
    let state = AppState {
        config: Arc::new(cfg),
        meta: meta.clone(),
        events: store,
        dispatcher,
        geoip: trackdock_ingest::GeoIpResolver::disabled(),
        asn: Default::default(),
        crawler_ranges: trackdock_ingest::CrawlerRanges::default(),
        cache,
        realtime,
        auth_secret: "synthetic_gsc_integration_secret_0123456789".into(),
    };
    let app = build_router(state);

    // 3. Initial status reports oauth_configured=true, connected=false, and reuses Google Sign-In callback URI.
    let (st, status_before) = send_json(&app, Method::GET, "/v1/gsc/status", &cid, "application/json", None).await;
    assert_eq!(st, StatusCode::OK, "status={status_before}");
    assert_eq!(status_before["oauth_configured"], true);
    assert_eq!(status_before["connected"], false);
    assert_eq!(
        status_before["redirect_uri"],
        "https://analytics.example.test/v1/auth/oauth/google/callback"
    );

    // 4. Start 1-click OAuth flow & extract CSRF state.
    let (st, start_res) = send_json(
        &app,
        Method::POST,
        "/v1/gsc/oauth/start",
        &cid,
        "application/json",
        Some(json!({ "return_to": "/default/default/geo?tab=seo" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "start={start_res}");
    let auth_url = start_res["authorize_url"].as_str().unwrap();
    assert!(auth_url.contains("webmasters.readonly"));
    assert!(
        auth_url.contains("%2Fv1%2Fauth%2Foauth%2Fgoogle%2Fcallback"),
        "expected shared Google callback URI in auth_url={auth_url}"
    );
    let state_param = auth_url
        .split("state=")
        .nth(1)
        .unwrap()
        .split('&')
        .next()
        .unwrap();
    assert!(state_param.starts_with("gsc_"), "state={state_param}");

    // 5. Simulate Google OAuth callback via shared `/v1/auth/oauth/google/callback` -> redirects cleanly & consumes state.
    let cb_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/v1/auth/oauth/google/callback?code=synth_code_123&state={state_param}"))
        .body(Body::empty())
        .unwrap();
    let cb_resp = app.clone().oneshot(cb_req).await.unwrap();
    assert_eq!(cb_resp.status(), StatusCode::TEMPORARY_REDIRECT);
    let loc = cb_resp.headers().get(header::LOCATION).unwrap().to_str().unwrap();
    assert!(loc.contains("/default/default/geo?tab=seo&gsc=connected"), "loc={loc}");

    // Replaying the same state on either callback endpoint must fail with expired_state.
    let replay_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/v1/auth/oauth/google/callback?code=synth_code_123&state={state_param}"))
        .body(Body::empty())
        .unwrap();
    let replay_resp = app.clone().oneshot(replay_req).await.unwrap();
    let replay_loc = replay_resp.headers().get(header::LOCATION).unwrap().to_str().unwrap();
    assert!(replay_loc.contains("gsc_error=expired_state"), "replay_loc={replay_loc}");

    // 6. Verify stored token is encrypted at rest and never exposed in /v1/gsc/status.
    let stored = meta.get_project_gsc_connection(project_id).await.unwrap().unwrap();
    assert!(stored.encrypted_refresh_token.starts_with("v1:"));
    assert!(!stored.encrypted_refresh_token.contains("synth_refresh_token_secret"));

    let (st, status_after) = send_json(&app, Method::GET, "/v1/gsc/status", &cid, "application/json", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status_after["connected"], true);
    assert_eq!(status_after["google_email"], "seo_owner@example.test");
    assert!(!status_after.to_string().contains("synth_refresh_token_secret"));

    // 7. List verified sites (unverified filtered out) and save config.
    let (st, sites_res) = send_json(&app, Method::GET, "/v1/gsc/sites", &cid, "application/json", None).await;
    assert_eq!(st, StatusCode::OK, "sites={sites_res}");
    assert_eq!(sites_res["sites"].as_array().unwrap().len(), 1);
    assert_eq!(sites_res["sites"][0]["site_url"], "sc-domain:example.test");

    let (st, cfg_res) = send_json(
        &app,
        Method::PUT,
        "/v1/gsc/config",
        &cid,
        "application/json",
        Some(json!({ "site_url": "sc-domain:example.test", "brand_terms": "acme" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "cfg={cfg_res}");
    assert_eq!(cfg_res["site_url"], "sc-domain:example.test");

    // 8. Query /v1/gsc/report for 2026-12-15..2026-12-22 -> verify KPIs, branded split, opportunities, signals.
    let start_ms = chrono::DateTime::parse_from_rfc3339("2026-12-15T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let end_ms = chrono::DateTime::parse_from_rfc3339("2026-12-22T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let (st, report) = send_json(
        &app,
        Method::POST,
        "/v1/gsc/report",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": start_ms, "end_ms": end_ms, "timezone": "UTC" },
            "force_refresh": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "report={report}");
    assert_eq!(report["overview"]["clicks"], 90.0);
    assert_eq!(report["branded_split"]["branded"]["query_count"], 1);
    assert_eq!(report["branded_split"]["non_branded"]["query_count"], 2);
    assert!(report["opportunities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|o| o["kind"] == "strike_zone" && o["query"] == "rust analytics"));
    assert!(report["pages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["path"] == "/docs/geo" && p["signal"] == "ai_overview_risk"));

    // 9. Query MCP `query_gsc_pages` via /v1/mcp.
    let (st, mcp_res) = send_json(
        &app,
        Method::POST,
        "/v1/mcp",
        &cid,
        "application/json",
        Some(json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": {
                "name": "query_gsc_pages",
                "arguments": { "start_ms": start_ms, "end_ms": end_ms }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "mcp={mcp_res}");
    assert_ne!(mcp_res["result"]["isError"], true, "mcp={mcp_res}");
    let mcp_text = mcp_res["result"]["content"][0]["text"].as_str().unwrap();
    assert!(mcp_text.contains("/docs/geo"), "mcp_text={mcp_text}");

    // 10. Disconnect cleans up connection.
    let (st, del_res) = send_json(&app, Method::DELETE, "/v1/gsc/connection", &cid, "application/json", None).await;
    assert_eq!(st, StatusCode::OK, "del={del_res}");
    assert_eq!(del_res["deleted"], true);
}

#[tokio::test]
async fn query_has_events_reports_project_wide_event_existence_independently_of_time_range() {
    let (app, cid, _) = setup_app().await;
    let now = chrono::Utc::now().timestamp_millis();

    // 1. Fresh project starts with has_events=false.
    let (st, empty_res) = send_json(
        &app,
        Method::GET,
        "/v1/query/has-events",
        &cid,
        "application/json",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "empty={empty_res}");
    assert_eq!(empty_res["has_events"], false);

    // 2. Create a second project to verify strict project isolation.
    let (st, created_proj) = send_json(
        &app,
        Method::POST,
        "/v1/projects",
        &cid,
        "application/json",
        Some(json!({ "name": "Other Project", "domain": "other.example.test" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "proj={created_proj}");
    let other_cid = created_proj["client"]["client_id"].as_str().unwrap().to_string();

    // 3. Ingest an event 2 hours ago on the first project (outside a 30m window).
    let two_hours_ago = now - 2 * 60 * 60 * 1000;
    let (st, track_res) = send_json(
        &app,
        Method::POST,
        "/track",
        &cid,
        "application/json",
        Some(json!({
            "type": "track",
            "payload": {
                "name": "screen_view",
                "path": "/docs",
                "timestamp": two_hours_ago
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "track={track_res}");
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 4. Last-30m metrics report 0 events, yet /v1/query/has-events returns true for this project.
    let (st, metrics_30m) = send_json(
        &app,
        Method::POST,
        "/v1/query/metrics",
        &cid,
        "application/json",
        Some(json!({
            "range": { "start_ms": now - 30 * 60 * 1000, "end_ms": now }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "metrics={metrics_30m}");
    assert_eq!(metrics_30m["total_events"], 0);

    let (st, has_res) = send_json(
        &app,
        Method::GET,
        "/v1/query/has-events",
        &cid,
        "application/json",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "has={has_res}");
    assert_eq!(has_res["has_events"], true);

    // 5. The second project still reports has_events=false.
    let (st, other_res) = send_json(
        &app,
        Method::GET,
        "/v1/query/has-events",
        &other_cid,
        "application/json",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "other={other_res}");
    assert_eq!(other_res["has_events"], false);
}
