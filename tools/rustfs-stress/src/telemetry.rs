use crate::client::{AdminClient, ZeroRetryS3Client};
use anyhow::Result;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use flate2::read::GzDecoder;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use parking_lot::RwLock;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Read;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::Notify;

const INTERESTING_METRIC_PREFIXES: &[&str] = &[
    "rustfs_memory_usage_limit_bytes",
    "rustfs_memory_usage_current_bytes",
    "rustfs_memory_reclaim_active",
    "rustfs_memory_working_set_bytes",
    "rustfs.put_object.foreground_admission",
    "rustfs.upload_part.foreground_admission",
    "rustfs.get_object.disk_permit",
    "rustfs_s3_503_responses_total",
    "rustfs_s3_http_requests_total",
    "rustfs_s3_lock_failures_total",
    "rustfs_object_lock_acquire_failures_total",
    "rustfs_object_lock_diag_slow_acquire_total",
    "rustfs_remote_lock_rpc_timeouts_total",
    "rustfs_remote_lock_request_suppressed_total",
    "rustfs_remote_lock_channel_evictions_total",
    "rustfs_system_storage_erasure_write_quorum_failures_total",
    "rustfs_system_network_internode_operation_errors_total",
    "rustfs_system_network_internode_operation_stall_timeouts_total",
    "rustfs_system_network_internode_replay_cache_overflow_total",
    "rustfs_system_network_internode_replay_cache_entries",
    "rustfs_bucket_quota_check_failed_total",
    "rustfs_list_path_raw_stall_total",
    "rustfs_disk_io_admission_total",
    "rustfs_io_queue_utilization_percent",
];

fn is_interesting_metric(name: &str) -> bool {
    INTERESTING_METRIC_PREFIXES
        .iter()
        .any(|p| name.starts_with(p))
}

#[derive(Clone, Default)]
pub struct OtlpMetricsStore {
    latest_values: Arc<RwLock<BTreeMap<String, f64>>>,
    export_batches_received: Arc<std::sync::atomic::AtomicU64>,
}

impl OtlpMetricsStore {
    pub fn snapshot(&self) -> BTreeMap<String, f64> {
        self.latest_values.read().clone()
    }

    pub fn batches_received(&self) -> u64 {
        self.export_batches_received.load(Ordering::Relaxed)
    }

    pub fn diff(
        before: &BTreeMap<String, f64>,
        after: &BTreeMap<String, f64>,
    ) -> BTreeMap<String, f64> {
        let mut delta = BTreeMap::new();
        for (k, &v_after) in after {
            let v_before = before.get(k).copied().unwrap_or(0.0);
            let diff = v_after - v_before;
            if diff.abs() > 1e-9 {
                delta.insert(k.clone(), (diff * 1000.0).round() / 1000.0);
            }
        }
        delta
    }

    fn ingest_otlp_request(&self, req: ExportMetricsServiceRequest) {
        self.export_batches_received.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.latest_values.write();
        for rm in req.resource_metrics {
            let node_attr = rm
                .resource
                .as_ref()
                .and_then(|r| {
                    r.attributes.iter().find_map(|kv| {
                        if matches!(
                            kv.key.as_str(),
                            "service.instance.id" | "host.name" | "net.host.port"
                        ) {
                            kv.value
                                .as_ref()
                                .and_then(|v| v.value.as_ref())
                                .map(|val| format!("{val:?}"))
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or_default();

            for sm in rm.scope_metrics {
                for metric in sm.metrics {
                    if !is_interesting_metric(&metric.name) {
                        continue;
                    }
                    let Some(data) = metric.data else { continue };
                    match data {
                        Data::Sum(sum) => {
                            for dp in sum.data_points {
                                let key =
                                    format_series_key(&metric.name, &node_attr, &dp.attributes);
                                let val = extract_number_value(dp.value);
                                // Cumulative counters from multiple nodes: if node_attr is empty, keep max or sum per distinct label set.
                                let entry = guard.entry(key).or_insert(0.0);
                                if sum.is_monotonic && node_attr.is_empty() {
                                    *entry = entry.max(val);
                                } else {
                                    *entry = val;
                                }
                            }
                        }
                        Data::Gauge(gauge) => {
                            for dp in gauge.data_points {
                                let key =
                                    format_series_key(&metric.name, &node_attr, &dp.attributes);
                                guard.insert(key, extract_number_value(dp.value));
                            }
                        }
                        Data::Histogram(hist) => {
                            for dp in hist.data_points {
                                let count_key = format!(
                                    "{}_count{}",
                                    metric.name,
                                    format_attrs(&node_attr, &dp.attributes)
                                );
                                guard.insert(count_key, dp.count as f64);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

fn extract_number_value(v: Option<NumberValue>) -> f64 {
    match v {
        Some(NumberValue::AsInt(i)) => i as f64,
        Some(NumberValue::AsDouble(d)) => d,
        None => 0.0,
    }
}

fn format_series_key(
    name: &str,
    node_attr: &str,
    attrs: &[opentelemetry_proto::tonic::common::v1::KeyValue],
) -> String {
    format!("{name}{}", format_attrs(node_attr, attrs))
}

fn format_attrs(
    node_attr: &str,
    attrs: &[opentelemetry_proto::tonic::common::v1::KeyValue],
) -> String {
    let mut pairs = Vec::new();
    if !node_attr.is_empty() {
        pairs.push(format!("node={node_attr}"));
    }
    for kv in attrs {
        if let Some(val) = kv.value.as_ref().and_then(|v| v.value.as_ref()) {
            use opentelemetry_proto::tonic::common::v1::any_value::Value;
            let s = match val {
                Value::StringValue(s) => s.clone(),
                Value::IntValue(i) => i.to_string(),
                Value::BoolValue(b) => b.to_string(),
                Value::DoubleValue(d) => d.to_string(),
                _ => continue,
            };
            pairs.push(format!("{}={}", kv.key, s));
        }
    }
    pairs.sort();
    if pairs.is_empty() {
        String::new()
    } else {
        format!("{{{}}}", pairs.join(","))
    }
}

pub struct EmbeddedOtlpServer {
    pub listen_addr: SocketAddr,
    pub store: OtlpMetricsStore,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

impl EmbeddedOtlpServer {
    pub async fn start(bind_addr: SocketAddr) -> Result<Self> {
        let store = OtlpMetricsStore::default();
        let app = Router::new()
            .route("/v1/metrics", post(handle_otlp_metrics))
            .with_state(store.clone());

        let listener = TcpListener::bind(bind_addr).await?;
        let listen_addr = listener.local_addr()?;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });

        Ok(Self {
            listen_addr,
            store,
            shutdown_tx: Some(tx),
        })
    }

    pub fn endpoint_url(&self) -> String {
        format!("http://{}/v1/metrics", self.listen_addr)
    }
}

impl Drop for EmbeddedOtlpServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn handle_otlp_metrics(
    State(store): State<OtlpMetricsStore>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let is_gzip = headers
        .get(axum::http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));

    let raw_bytes = if is_gzip {
        let mut decoder = GzDecoder::new(&body[..]);
        let mut out = Vec::new();
        if decoder.read_to_end(&mut out).is_err() {
            return StatusCode::BAD_REQUEST;
        }
        out
    } else {
        body.to_vec()
    };

    if let Ok(req) = ExportMetricsServiceRequest::decode(&raw_bytes[..]) {
        store.ingest_otlp_request(req);
        return StatusCode::OK;
    }

    StatusCode::OK
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AdminSpikeEvidence {
    pub captured_at_ms: i64,
    pub endpoint: String,
    pub top_locks: Option<serde_json::Value>,
    pub cluster_snapshot: Option<serde_json::Value>,
}

/// Tracks S3 cluster readiness and captures Admin V5 evidence on a 503 spike.
#[derive(Clone)]
pub struct AdminDiagnosticsCorrelator {
    pub health_cluster_is_200: Arc<AtomicBool>,
    spike_notify: Arc<Notify>,
    evidence: Arc<RwLock<Vec<AdminSpikeEvidence>>>,
    stop_flag: Arc<AtomicBool>,
}

impl AdminDiagnosticsCorrelator {
    /// Match trusted management origins to data endpoints by position.
    /// An empty list enables only the unsigned S3 health probe.
    ///
    /// # Errors
    /// Returns an error for invalid, overlapping or mismatched origins.
    pub fn start(client: ZeroRetryS3Client, admin_endpoints: &[String]) -> Result<Self> {
        let admin = AdminClient::new(&client, admin_endpoints)?;
        let health_cluster_is_200 = Arc::new(AtomicBool::new(true));
        let spike_notify = Arc::new(Notify::new());
        let evidence = Arc::new(RwLock::new(Vec::new()));
        let stop_flag = Arc::new(AtomicBool::new(false));

        let health_clone = Arc::clone(&health_cluster_is_200);
        let notify_clone = Arc::clone(&spike_notify);
        let evidence_clone = Arc::clone(&evidence);
        let stop_clone = Arc::clone(&stop_flag);

        tokio::spawn(async move {
            let health = async {
                let mut interval = tokio::time::interval(Duration::from_millis(500));
                loop {
                    interval.tick().await;
                    if stop_clone.load(Ordering::Relaxed) {
                        break;
                    }
                    if let Ok(resp) = client.send_unsigned_get(0, "/minio/health/cluster").await {
                        health_clone.store(resp.status == StatusCode::OK, Ordering::Relaxed);
                    }
                }
            };
            let diagnostics = async {
                let Some(admin) = &admin else { return };
                let mut next_capture = Instant::now();
                loop {
                    notify_clone.notified().await;
                    if stop_clone.load(Ordering::Relaxed) {
                        break;
                    }
                    if Instant::now() < next_capture {
                        continue;
                    }
                    next_capture = Instant::now() + Duration::from_secs(2);
                    for (idx, ep) in client.endpoints().iter().take(4).enumerate() {
                        if stop_clone.load(Ordering::Relaxed) || evidence_clone.read().len() >= 24 {
                            return;
                        }
                        if let Some(snapshot) = capture_spike(admin, idx, &ep.base_url).await {
                            evidence_clone.write().push(snapshot);
                        }
                    }
                }
            };
            tokio::join!(health, diagnostics);
        });

        Ok(Self {
            health_cluster_is_200,
            spike_notify,
            evidence,
            stop_flag,
        })
    }

    pub fn notify_503_spike(&self) {
        self.spike_notify.notify_one();
    }

    pub fn stop_and_take_evidence(&self) -> Vec<AdminSpikeEvidence> {
        self.stop_flag.store(true, Ordering::Relaxed);
        self.spike_notify.notify_one();
        self.evidence.read().clone()
    }
}

async fn capture_spike(
    admin: &AdminClient,
    idx: usize,
    endpoint: &str,
) -> Option<AdminSpikeEvidence> {
    // Collect both samples concurrently. A denied or malformed read must not
    // suppress evidence from the other resource or trigger a retry on S3.
    let (locks, snapshot) = tokio::join!(
        admin.get_json(idx, "topLocks?count=50"),
        admin.get_json(idx, "clusterSnapshot?view=DETAIL"),
    );
    let top_locks = locks.ok().filter(|result| {
        result["total"].is_u64()
            && result["truncated"].is_boolean()
            && result["locks"]
                .as_array()
                .is_some_and(|rows| rows.len() <= 50)
    });
    let cluster_snapshot = snapshot
        .ok()
        .filter(|result| result["snapshot"].is_object());
    (top_locks.is_some() || cluster_snapshot.is_some()).then(|| AdminSpikeEvidence {
        captured_at_ms: chrono::Utc::now().timestamp_millis(),
        endpoint: endpoint.to_owned(),
        top_locks,
        cluster_snapshot,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HttpProtocolMode;
    use crate::signer::SigV4Signer;
    use axum::Json;
    use opentelemetry_proto::tonic::metrics::v1::{
        Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    };
    use serde_json::json;

    fn data_client(origin: &str) -> ZeroRetryS3Client {
        ZeroRetryS3Client::new(
            &[origin.into()],
            SigV4Signer::new("test", "secret", "us-east-1"),
            HttpProtocolMode::Http1,
            true,
            Duration::from_secs(2),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn admin_origins_are_explicit_and_separate_from_data() {
        let client = data_client("http://localhost:9000");
        assert!(AdminClient::new(&client, &[]).unwrap().is_none());
        for origin in [
            "http://LOCALHOST:9000/",
            "https://localhost:9001",
            "http://user:pw@localhost:9001",
            "http://localhost:9001/proxy",
            "http://localhost:9001/?query",
            "http://localhost:9001#fragment",
            "http://localhost:65536",
        ] {
            assert!(AdminClient::new(&client, &[origin.into()]).is_err());
        }
        let two = ["http://host-a:9001".into(), "http://host-b:9001".into()];
        assert!(AdminClient::new(&client, &two).is_err());
    }

    #[tokio::test]
    async fn spikes_sign_only_v5_management_reads_and_keep_health_on_s3() {
        let data = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", data.local_addr().unwrap());
        let requests = Arc::new(RwLock::new(Vec::new()));
        let data_log = Arc::clone(&requests);
        let next_probe = Arc::new(Notify::new());
        let probe = Arc::clone(&next_probe);
        let health = Router::new().fallback(move |uri: http::Uri, headers: HeaderMap| async move {
            let mut calls = data_log.write();
            calls.push((uri.to_string(), headers.contains_key("authorization")));
            if calls.len() == 2 {
                probe.notify_one();
            }
            StatusCode::SERVICE_UNAVAILABLE
        });
        tokio::spawn(async move { axum::serve(data, health).await.unwrap() });

        for lock_status in [StatusCode::OK, StatusCode::FORBIDDEN] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let authority = listener.local_addr().unwrap().to_string();
            let admin = format!("http://{authority}");
            let log = Arc::new(RwLock::new(Vec::new()));
            let admin_log = Arc::clone(&log);
            let heartbeat = Arc::clone(&next_probe);
            let router = Router::new().fallback(move |uri: http::Uri, headers: HeaderMap| {
                let path = uri.to_string();
                let heartbeat = Arc::clone(&heartbeat);
                admin_log.write().push(path.clone());
                assert_eq!(headers["host"], authority);
                assert!(
                    headers["authorization"]
                        .to_str()
                        .unwrap()
                        .starts_with("AWS4-HMAC-SHA256 ")
                );
                async move {
                    // A slow management listener must not stall S3 readiness.
                    if lock_status == StatusCode::OK && path.contains("topLocks") {
                        heartbeat.notified().await;
                    }
                    match path.as_str() {
                        "/rustfs/admin/v5/topLocks?count=50" => (
                            lock_status,
                            Json(json!({"total":0,"truncated":false,"locks":[]})),
                        ),
                        "/rustfs/admin/v5/clusterSnapshot?view=DETAIL" => (
                            StatusCode::OK,
                            Json(json!({"snapshot":{"runtime_status":{}}})),
                        ),
                        _ => panic!("unexpected request {path}"),
                    }
                }
            });
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let collector =
                AdminDiagnosticsCorrelator::start(data_client(&origin), &[admin]).unwrap();
            collector.notify_503_spike();
            tokio::time::timeout(Duration::from_secs(3), async {
                while collector.evidence.read().is_empty()
                    || collector.health_cluster_is_200.load(Ordering::Relaxed)
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let entries = collector.stop_and_take_evidence();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].endpoint, origin);
            assert_eq!(
                entries[0].top_locks.is_some(),
                lock_status == StatusCode::OK
            );
            assert!(entries[0].cluster_snapshot.is_some());
            assert_eq!(log.read().len(), 2);
        }
        assert!(
            requests
                .read()
                .iter()
                .all(|(path, signed)| path == "/minio/health/cluster" && !signed)
        );
    }

    #[tokio::test]
    async fn embedded_otlp_receiver_ingests_protobuf_metrics() {
        let server = EmbeddedOtlpServer::start("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let before = server.store.snapshot();

        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: "rustfs.upload_part.foreground_admission.total".to_string(),
                        data: Some(Data::Sum(Sum {
                            is_monotonic: true,
                            aggregation_temporality: 2,
                            data_points: vec![NumberDataPoint {
                                attributes: vec![],
                                value: Some(NumberValue::AsInt(42)),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let mut encoded = Vec::new();
        req.encode(&mut encoded).unwrap();

        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .build_http::<http_body_util::Full<Bytes>>();
        let http_req = http::Request::builder()
            .method(http::Method::POST)
            .uri(server.endpoint_url())
            .header("content-type", "application/x-protobuf")
            .body(http_body_util::Full::new(Bytes::from(encoded)))
            .unwrap();
        let resp = client.request(http_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let after = server.store.snapshot();
        let delta = OtlpMetricsStore::diff(&before, &after);
        assert_eq!(
            delta.get("rustfs.upload_part.foreground_admission.total"),
            Some(&42.0)
        );
    }
}
