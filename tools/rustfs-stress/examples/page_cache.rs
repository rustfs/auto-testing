//! #11039. Run beside a fresh single-drive RustFS at 127.0.0.1:9000 in a
//! disposable Linux cgroup v2 container. Pass its data directory. With
//! RUSTFS_MEMORY_USAGE_LIMIT_BYTES=1048576 the server alone exceeds the
//! target. Also accepts a 1% target or both. Leave both unset for the hot-cache
//! control. Requires util-linux fincore. For the metrics case set
//! RUSTFS_OBS_METRICS_EXPORT_ENABLED=true, RUSTFS_OBS_METER_INTERVAL=1 and
//! RUSTFS_OBS_ENDPOINT=http://127.0.0.1:4318 for the server and this probe.
use anyhow::{Result, ensure};
use rustfs_stress::{
    client::ZeroRetryS3Client,
    config::HttpProtocolMode,
    signer::{PrehashedPayload, SigV4Signer},
    telemetry::EmbeddedOtlpServer,
};
use std::{
    env, fs,
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let data = PathBuf::from(
        env::args_os()
            .nth(1)
            .ok_or_else(|| anyhow::anyhow!("missing data root"))?,
    );
    let bytes = env::var("RUSTFS_MEMORY_USAGE_LIMIT_BYTES").ok();
    let percent = env::var("RUSTFS_MEMORY_USAGE_LIMIT_PERCENT").ok();
    ensure!(matches!(bytes.as_deref(), None | Some("1048576")));
    ensure!(matches!(percent.as_deref(), None | Some("1")));
    let maximum = fs::read_to_string("/sys/fs/cgroup/memory.max")?
        .trim()
        .parse::<u64>()?;
    ensure!(
        maximum >= 512 << 20,
        "provide at least 512 MiB for a hot control"
    );
    let target = bytes
        .map(|_| 1_048_576)
        .or_else(|| percent.map(|_| maximum / 100));
    let receiver = if env::var("RUSTFS_OBS_METRICS_EXPORT_ENABLED").as_deref() == Ok("true") {
        Some(EmbeddedOtlpServer::start("127.0.0.1:4318".parse()?).await?)
    } else {
        None
    };
    let client = ZeroRetryS3Client::new(
        &["http://127.0.0.1:9000".into()],
        SigV4Signer::new(
            env::var("RUSTFS_ACCESS_KEY")?,
            env::var("RUSTFS_SECRET_KEY")?,
            "us-east-1",
        ),
        HttpProtocolMode::Http1,
        false,
        Duration::from_secs(15),
    )?;
    let deadline = Instant::now() + Duration::from_secs(40);
    while !client
        .send_unsigned_get(0, "/health/ready")
        .await
        .is_ok_and(|r| r.status.is_success())
    {
        ensure!(Instant::now() < deadline, "RustFS not ready");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let bucket = format!("mem-{}", uuid::Uuid::new_v4());
    client.ensure_bucket(&bucket, false).await?;
    let current = || -> Result<u64> {
        Ok(fs::read_to_string("/sys/fs/cgroup/memory.current")?
            .trim()
            .parse()?)
    };
    ensure!(current()? > target.unwrap_or_default());
    for (size, n) in [(32768, 256), (8 * 1024 * 1024, 8)] {
        let mut files = Vec::new();
        let payload = PrehashedPayload::deterministic(size, 77);
        for phase in ["put", "get", "repeat"] {
            let mut times = Vec::new();
            let begin = Instant::now();
            for i in 0..n {
                let key = format!("object-{size}-{i}");
                let r = if phase == "put" {
                    client.put_object(&bucket, &key, &payload).await?
                } else {
                    client.get_object(&bucket, &key).await?
                };
                ensure!(r.status == 200, "{phase} {key}: {}", r.status);
                ensure!(phase == "put" || r.body == payload.bytes, "corrupt {key}");
                times.push(r.latency_us);
            }
            times.sort_unstable();
            println!(
                "size={size} phase={phase} n={n} elapsed_us={} p99_us={} current={}",
                begin.elapsed().as_micros(),
                times[n * 99 / 100],
                current()?
            );
            if phase == "put" {
                for i in 0..n {
                    let path = data.join(&bucket).join(format!("object-{size}-{i}"));
                    let mut file = path.join("xl.meta");
                    if size > 32768 {
                        file = fs::read_dir(path)?
                            .filter_map(|e| e.ok())
                            .map(|e| e.path().join("part.1"))
                            .find(|p| p.is_file())
                            .ok_or_else(|| anyhow::anyhow!("missing external shard"))?;
                    }
                    ensure!(file.metadata()?.len() >= size as u64);
                    files.push(file);
                }
            }
            let out = Command::new("fincore")
                .args(["-bn", "-o", "RES"])
                .args(&files)
                .output()?;
            ensure!(out.status.success());
            let pages = String::from_utf8(out.stdout)?
                .split_whitespace()
                .map(str::parse::<usize>)
                .collect::<Result<Vec<_>, _>>()?;
            ensure!(pages.len() == n);
            let resident: usize = pages.iter().sum();
            println!("resident={resident} payload={}", n * size);
            if target.is_some() {
                ensure!(
                    resident < n * size / 4,
                    "page cache retained under pressure: {phase} {size}"
                );
            } else {
                ensure!(
                    resident >= n * size * 3 / 4,
                    "control lost hot pages: {phase} {size}"
                );
            }
        }
    }
    if let (Some(receiver), Some(target)) = (receiver, target) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let metrics = receiver.store.snapshot();
            let gauge = |name: &str| {
                metrics
                    .iter()
                    .find(|(k, _)| k.starts_with(name))
                    .map(|(_, v)| *v)
            };
            if gauge("rustfs_memory_usage_limit_bytes") == Some(target as f64)
                && gauge("rustfs_memory_reclaim_active") == Some(1.0)
                && let Some(current) = gauge("rustfs_memory_usage_current_bytes")
                && current > target as f64
                && current.is_finite()
                && gauge("rustfs_memory_working_set_bytes")
                    .is_some_and(|v| (0.0..=current).contains(&v))
            {
                println!("verified OTLP target={target} and active reclaim");
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "missing target or pressure telemetry after {} exports",
                receiver.store.batches_received()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    Ok(())
}
