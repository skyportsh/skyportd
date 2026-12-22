use std::path::Path;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::Serialize;
use sysinfo::{
    CpuRefreshKind, Disks, MemoryRefreshKind, Networks, ProcessRefreshKind, ProcessesToUpdate,
    RefreshKind, System,
};

use super::{
    ApiErrorResponse, ApiState, WsAuthorizationQuery, ensure_compatible_request, error_response,
};

const CACHE_DURATION: Duration = Duration::from_secs(1);
static SAMPLER: LazyLock<Mutex<Option<Sampler>>> = LazyLock::new(|| Mutex::new(None));

#[derive(Clone, Serialize)]
pub(super) struct StatsResponse {
    stats: SystemStats,
}

#[derive(Clone, Serialize)]
struct SystemStats {
    cpu: CpuStats,
    memory: MemoryStats,
    disk: DiskStats,
    network: NetworkStats,
}

#[derive(Clone, Serialize)]
struct CpuStats {
    used: f32,
    threads: usize,
    model: String,
}

#[derive(Clone, Serialize)]
struct MemoryStats {
    used: u64,
    used_process: u64,
    available: u64,
    total: u64,
}

#[derive(Clone, Serialize)]
struct DiskStats {
    used: u64,
    available: u64,
    total: u64,
    read: u64,
    reading_rate: f64,
    written: u64,
    writing_rate: f64,
}

#[derive(Clone, Default, Serialize)]
struct NetworkStats {
    received: u64,
    received_packets: u64,
    receiving_rate: f64,
    received_packets_rate: f64,
    sent: u64,
    sent_packets: u64,
    sending_rate: f64,
    sending_packets_rate: f64,
}

struct Sampler {
    system: System,
    disks: Disks,
    networks: Networks,
    last_refresh: Instant,
    cached: Option<SystemStats>,
}

fn refresh_kind() -> RefreshKind {
    RefreshKind::nothing()
        .with_cpu(CpuRefreshKind::nothing().with_cpu_usage())
        .with_memory(MemoryRefreshKind::nothing().with_ram())
}

impl Sampler {
    fn new() -> Self {
        let sampler = Self {
            system: System::new_with_specifics(refresh_kind()),
            disks: Disks::new_with_refreshed_list(),
            networks: Networks::new_with_refreshed_list(),
            last_refresh: Instant::now(),
            cached: None,
        };
        // CPU usage needs two readings; initialize once on the blocking pool.
        std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL + Duration::from_millis(50));
        sampler
    }

    fn sample(&mut self) -> Result<SystemStats> {
        if self.last_refresh.elapsed() < CACHE_DURATION {
            if let Some(cached) = &self.cached {
                return Ok(cached.clone());
            }
        }

        let started = Instant::now();
        let elapsed = started.duration_since(self.last_refresh);
        self.system.refresh_specifics(refresh_kind());
        self.networks.refresh(true);
        let pid = sysinfo::get_current_pid().map_err(|error| anyhow!(error))?;
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_memory(),
        );

        // Report the root filesystem once, without double-counting bind mounts.
        let disk = self
            .disks
            .iter_mut()
            .find(|disk| disk.mount_point() == Path::new("/"))
            .context("root filesystem statistics unavailable")?;
        anyhow::ensure!(disk.refresh(), "root filesystem refresh failed");
        let usage = disk.usage();
        let disk = DiskStats {
            used: disk.total_space().saturating_sub(disk.available_space()),
            available: disk.available_space(),
            total: disk.total_space(),
            read: usage.total_read_bytes,
            reading_rate: per_second(usage.read_bytes, elapsed),
            written: usage.total_written_bytes,
            writing_rate: per_second(usage.written_bytes, elapsed),
        };

        let mut network = NetworkStats::default();
        for interface in self.networks.values() {
            network.received = network.received.saturating_add(interface.total_received());
            network.received_packets = network
                .received_packets
                .saturating_add(interface.total_packets_received());
            network.receiving_rate += per_second(interface.received(), elapsed);
            network.received_packets_rate += per_second(interface.packets_received(), elapsed);
            network.sent = network.sent.saturating_add(interface.total_transmitted());
            network.sent_packets = network
                .sent_packets
                .saturating_add(interface.total_packets_transmitted());
            network.sending_rate += per_second(interface.transmitted(), elapsed);
            network.sending_packets_rate += per_second(interface.packets_transmitted(), elapsed);
        }

        let stats = SystemStats {
            cpu: CpuStats {
                used: self.system.global_cpu_usage(),
                threads: self.system.cpus().len(),
                model: self
                    .system
                    .cpus()
                    .first()
                    .map(|cpu| cpu.brand().to_string())
                    .unwrap_or_default(),
            },
            memory: MemoryStats {
                used: self.system.used_memory(),
                used_process: self
                    .system
                    .process(pid)
                    .map_or(0, |process| process.memory()),
                available: self.system.available_memory(),
                total: self.system.total_memory(),
            },
            disk,
            network,
        };
        self.last_refresh = started;
        self.cached = Some(stats.clone());
        Ok(stats)
    }
}

fn per_second(delta: u64, elapsed: Duration) -> f64 {
    if elapsed.is_zero() {
        return 0.0;
    }
    delta as f64 / elapsed.as_secs_f64()
}

pub(super) async fn system_stats(
    State(state): State<ApiState>,
    Query(identity): Query<WsAuthorizationQuery>,
) -> Result<Json<StatsResponse>, (StatusCode, Json<ApiErrorResponse>)> {
    let config = state.config_rx.borrow().clone();
    ensure_compatible_request(&config, &identity.uuid, identity.protocol_version)?;
    tokio::task::spawn_blocking(|| {
        let mut sampler = SAMPLER
            .lock()
            .map_err(|_| anyhow!("stats sampler poisoned"))?;
        sampler.get_or_insert_with(Sampler::new).sample()
    })
    .await
    .map_err(anyhow::Error::from)
    .and_then(|result| result)
    .map(|stats| Json(StatsResponse { stats }))
    .map_err(|error| {
        tracing::warn!(%error, "failed to collect node statistics");
        error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Node statistics are temporarily unavailable.".to_string(),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_use_elapsed_seconds_including_fractional_intervals() {
        assert_eq!(per_second(100, Duration::from_millis(500)), 200.0);
        assert_eq!(per_second(100, Duration::from_secs(2)), 50.0);
        assert_eq!(per_second(100, Duration::ZERO), 0.0);
    }

    #[test]
    fn cached_samples_are_reused_until_they_expire() {
        let mut sampler = Sampler::new();
        let first = serde_json::to_value(sampler.sample().unwrap()).unwrap();
        let refreshed_at = sampler.last_refresh;
        let second = serde_json::to_value(sampler.sample().unwrap()).unwrap();
        assert_eq!(first, second);
        assert_eq!(sampler.last_refresh, refreshed_at);

        sampler.last_refresh = refreshed_at - CACHE_DURATION;
        sampler.sample().unwrap();
        assert!(sampler.last_refresh > refreshed_at);
    }
}
