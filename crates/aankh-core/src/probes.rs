use aankh_protocol::telemetry::GpuSnapshot;
#[cfg(any(target_os = "macos", test))]
use aankh_protocol::telemetry::MemoryPressure;
use aankh_protocol::telemetry::OsSnapshot;
use adapter::contract::now_ms;
use std::time::Duration;

pub const GPU_QUERY_FIELDS: &str =
    "index,name,utilization.gpu,memory.used,memory.total,power.draw,temperature.gpu,pcie.link.gen.current,pcie.link.width.current";

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CpuTimes {
    pub busy: u64,
    pub total: u64,
}

pub fn parse_proc_stat(line: &str) -> Option<CpuTimes> {
    let mut fields = line.split_whitespace();
    if fields.next()? != "cpu" {
        return None;
    }
    let numbers: Option<Vec<u64>> = fields.map(|field| field.parse().ok()).collect();
    let numbers = numbers?;
    if numbers.len() < 4 {
        return None;
    }
    let idle = numbers[3];
    let iowait = numbers.get(4).copied().unwrap_or(0);
    let total: u64 = numbers.iter().take(8).sum();
    let busy = total.saturating_sub(idle).saturating_sub(iowait);
    Some(CpuTimes { busy, total })
}

pub fn cpu_pct(previous: &CpuTimes, current: &CpuTimes) -> Option<f64> {
    let total_delta = current.total.checked_sub(previous.total)?;
    if total_delta == 0 {
        return None;
    }
    let busy_delta = current.busy.saturating_sub(previous.busy);
    Some(to_f64(busy_delta) / to_f64(total_delta) * 100.0)
}

fn to_f64(value: u64) -> f64 {
    serde_json::Number::from(value).as_f64().unwrap_or_default()
}

fn f64_to_u64(value: f64) -> Option<u64> {
    if value.is_finite() && value >= 0.0 {
        format!("{value:.0}").parse::<u64>().ok()
    } else {
        None
    }
}

pub fn parse_meminfo(text: &str) -> Option<(u64, u64, u64, u64)> {
    let mut total: Option<u64> = None;
    let mut available: Option<u64> = None;
    let mut swap_total: Option<u64> = None;
    let mut swap_free: Option<u64> = None;
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else { continue };
        let Some(value) = rest.split_whitespace().next() else { continue };
        let Ok(value) = value.parse::<u64>() else { continue };
        match key.trim() {
            "MemTotal" => total = Some(value),
            "MemAvailable" => available = Some(value),
            "SwapTotal" => swap_total = Some(value),
            "SwapFree" => swap_free = Some(value),
            _ => {}
        }
    }
    let (total, available) = (total?, available?);
    Some((total, available, swap_total.unwrap_or(0), swap_free.unwrap_or(0)))
}

pub fn parse_nvidia_smi_row(line: &str) -> Option<GpuSnapshot> {
    let fields: Vec<&str> = line.split(',').map(str::trim).collect();
    if fields.len() < 9 {
        return None;
    }
    let index = fields[0].parse().ok()?;
    let name = fields[1..fields.len() - 7].join(", ");
    let numeric = |value: &str| value.parse::<f64>().ok().filter(|value| value.is_finite());
    let uint = |value: &str| value.parse::<u32>().ok();
    let mib_to_bytes = |value: &str| numeric(value).and_then(|value| f64_to_u64(value * 1_048_576.0));
    Some(GpuSnapshot {
        index,
        name,
        util_pct: numeric(fields[fields.len() - 7]),
        mem_used_bytes: mib_to_bytes(fields[fields.len() - 6]),
        mem_total_bytes: mib_to_bytes(fields[fields.len() - 5]),
        power_watts: numeric(fields[fields.len() - 4]),
        temp_c: numeric(fields[fields.len() - 3]),
        pcie_gen: uint(fields[fields.len() - 2]),
        pcie_width: uint(fields[fields.len() - 1]),
    })
}

pub fn parse_top_cpu(text: &str) -> Option<f64> {
    let line = text.lines().rev().find(|line| line.contains("CPU usage"))?;
    let user = percent_of(line, "user")?;
    let sys = percent_of(line, "sys")?;
    Some(user + sys)
}

fn percent_of(line: &str, key: &str) -> Option<f64> {
    line.split_whitespace()
        .collect::<Vec<_>>()
        .windows(2)
        .find(|pair| pair[1].trim_end_matches(',') == key)
        .and_then(|pair| pair[0].trim_end_matches('%').parse::<f64>().ok())
}

pub fn parse_vm_stat_used(text: &str, page_size: u64) -> Option<u64> {
    let pages = |key: &str| -> Option<u64> {
        let line = text.lines().find(|line| line.starts_with(key))?;
        let value = line.split_once(':')?.1.trim().trim_end_matches('.');
        value.parse().ok()
    };
    let active = pages("Pages active")?;
    let wired = pages("Pages wired down")?;
    let compressed = pages("Pages occupied by compressor").unwrap_or(0);
    Some((active + wired + compressed).saturating_mul(page_size))
}

pub fn parse_swapusage(text: &str) -> Option<(u64, u64)> {
    fn field(text: &str, key: &str) -> Option<u64> {
        let (_, rest) = text.split_once(key)?;
        let value = rest.split_whitespace().next()?;
        let (number, unit) = value.split_at(value.len().saturating_sub(1));
        let multiplier = match unit {
            "K" => 1_024.0,
            "M" => 1_048_576.0,
            "G" => 1_073_741_824.0,
            _ => 1.0,
        };
        f64_to_u64(number.parse::<f64>().ok()? * multiplier)
    }
    Some((field(text, "total = ")?, field(text, "used = ")?))
}

#[cfg(any(target_os = "macos", test))]
fn parse_memory_pressure(text: &str) -> Option<MemoryPressure> {
    match text.trim() {
        "1" => Some(MemoryPressure::Normal),
        "2" => Some(MemoryPressure::Warning),
        "4" => Some(MemoryPressure::Critical),
        _ => None,
    }
}

#[derive(Debug, Default)]
pub struct Probes {
    #[cfg(target_os = "linux")]
    previous_cpu: Option<CpuTimes>,
}

impl Probes {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn snapshot(&mut self) -> OsSnapshot {
        platform_snapshot(self).await
    }
}

#[cfg(target_os = "linux")]
async fn platform_snapshot(probes: &mut Probes) -> OsSnapshot {
    let stat = std::fs::read_to_string("/proc/stat").ok();
    let cpu = stat
        .as_deref()
        .and_then(|text| text.lines().find(|line| line.starts_with("cpu ")))
        .and_then(parse_proc_stat);
    let cpu_pct = match (probes.previous_cpu, cpu) {
        (Some(previous), Some(current)) => cpu_pct(&previous, &current),
        _ => None,
    };
    if cpu.is_some() {
        probes.previous_cpu = cpu;
    }

    let meminfo = std::fs::read_to_string("/proc/meminfo").ok().as_deref().and_then(parse_meminfo);
    let (mem_total, mem_used, swap_total, swap_used) = match meminfo {
        Some((total, available, swap_total, swap_free)) => (
            Some(total * 1_024),
            Some(total.saturating_sub(available) * 1_024),
            Some(swap_total * 1_024),
            Some(swap_total.saturating_sub(swap_free) * 1_024),
        ),
        None => (None, None, None, None),
    };

    OsSnapshot {
        taken_at_ms: now_ms(),
        cpu_pct,
        mem_total_bytes: mem_total,
        mem_used_bytes: mem_used,
        swap_total_bytes: swap_total,
        swap_used_bytes: swap_used,
        memory_pressure: None,
        gpus: linux_gpus().await,
    }
}

#[cfg(target_os = "linux")]
async fn linux_gpus() -> Vec<GpuSnapshot> {
    let probe = tokio::process::Command::new("nvidia-smi")
        .args(["--query-gpu", GPU_QUERY_FIELDS, "--format=csv,noheader,nounits"])
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(PROBE_TIMEOUT, probe).await {
        Ok(Ok(output)) if output.status.success() => String::from_utf8_lossy(&output.stdout).lines().filter_map(parse_nvidia_smi_row).collect(),
        outcome => {
            tracing::debug!(probe = "nvidia-smi", timed_out = outcome.is_err(), "GPU probe unavailable");
            Vec::new()
        }
    }
}

#[cfg(target_os = "macos")]
async fn platform_snapshot(probes: &mut Probes) -> OsSnapshot {
    let cpu_pct = run("top", &["-l", "2", "-n", "0"]).await.and_then(|text| parse_top_cpu(&text));
    let _ = probes;

    let mem_total = run("sysctl", &["-n", "hw.memsize"]).await.and_then(|text| text.trim().parse::<u64>().ok());
    let page_size = run("sysctl", &["-n", "hw.pagesize"]).await.and_then(|text| text.trim().parse::<u64>().ok());
    let mem_used = match page_size {
        Some(page_size) => run("vm_stat", &[]).await.and_then(|text| parse_vm_stat_used(&text, page_size)),
        None => None,
    };
    let (swap_total, swap_used) = match run("sysctl", &["vm.swapusage"]).await.and_then(|text| parse_swapusage(&text)) {
        Some((total, used)) => (Some(total), Some(used)),
        None => (None, None),
    };
    let memory_pressure = run("sysctl", &["-n", "kern.memorystatus_vm_pressure_level"])
        .await
        .and_then(|text| parse_memory_pressure(&text));

    OsSnapshot {
        taken_at_ms: now_ms(),
        cpu_pct,
        mem_total_bytes: mem_total,
        mem_used_bytes: mem_used,
        swap_total_bytes: swap_total,
        swap_used_bytes: swap_used,
        memory_pressure,
        gpus: Vec::new(),
    }
}

#[cfg(target_os = "macos")]
async fn run(program: &str, args: &[&str]) -> Option<String> {
    let probe = tokio::process::Command::new(program).args(args).kill_on_drop(true).output();
    let output = tokio::time::timeout(PROBE_TIMEOUT, probe).await.ok()?.ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
async fn platform_snapshot(_probes: &mut Probes) -> OsSnapshot {
    OsSnapshot {
        taken_at_ms: now_ms(),
        cpu_pct: None,
        mem_total_bytes: None,
        mem_used_bytes: None,
        swap_total_bytes: None,
        swap_used_bytes: None,
        memory_pressure: None,
        gpus: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_stat_busy_excludes_idle_and_iowait() {
        let times = parse_proc_stat("cpu  100 0 50 800 40 0 0 10");
        assert!(times.is_some());
        let Some(times) = times else { return };
        assert_eq!(times.total, 1000);
        assert_eq!(times.busy, 160);
        assert!(parse_proc_stat("cpu0 100 0 50 800 40 0 0 10").is_none(), "per-CPU lines are not the aggregate");
        assert!(parse_proc_stat("cpu junk").is_none());
    }

    #[test]
    fn cpu_pct_is_the_busy_share_of_the_delta() {
        let previous = CpuTimes { busy: 100, total: 1000 };
        let current = CpuTimes { busy: 200, total: 2000 };
        let pct = cpu_pct(&previous, &current);
        assert!(pct.is_some());
        let pct = pct.unwrap_or(-1.0);
        assert!((pct - 10.0).abs() < 1e-9, "pct was {pct}");
        assert!(cpu_pct(&current, &current).is_none(), "zero delta is unknown, not zero");
    }

    #[test]
    fn meminfo_reads_ram_and_swap_keys() {
        let text = "MemTotal:       32758140 kB\nMemFree:        1024 kB\nMemAvailable:   20000000 kB\nSwapTotal:       2097148 kB\nSwapFree:        2097148 kB\nHugePages_Total:       0\n";
        let parsed = parse_meminfo(text);
        assert!(parsed.is_some());
        let Some((total, available, swap_total, swap_free)) = parsed else { return };
        assert_eq!(total, 32_758_140);
        assert_eq!(available, 20_000_000);
        assert_eq!(swap_total, 2_097_148);
        assert_eq!(swap_free, 2_097_148);
        assert!(parse_meminfo("MemTotal: 1 kB\n").is_none(), "no MemAvailable means unknown");
    }

    #[test]
    fn nvidia_smi_rows_parse_mebibytes_and_na_fields() {
        let line = "0, NVIDIA GeForce RTX 5080, 45, 8123, 16384, 120.55, 55, 5, 16";
        let gpu = parse_nvidia_smi_row(line);
        assert!(gpu.is_some());
        let Some(gpu) = gpu else { return };
        assert_eq!(gpu.index, 0);
        assert_eq!(gpu.name, "NVIDIA GeForce RTX 5080");
        assert_eq!(gpu.util_pct, Some(45.0));
        assert_eq!(gpu.mem_used_bytes, Some(8_123 * 1_048_576));
        assert_eq!(gpu.mem_total_bytes, Some(16_384 * 1_048_576));
        assert_eq!(gpu.power_watts, Some(120.55));
        assert_eq!(gpu.temp_c, Some(55.0));
        assert_eq!(gpu.pcie_gen, Some(5));
        assert_eq!(gpu.pcie_width, Some(16));

        let degraded = parse_nvidia_smi_row("1, GPU, [N/A], 100, 200, [N/A], [N/A], [N/A], [N/A]");
        assert!(degraded.is_some());
        let Some(degraded) = degraded else { return };
        assert_eq!(degraded.util_pct, None);
        assert_eq!(degraded.power_watts, None);
        assert_eq!(degraded.mem_used_bytes, Some(100 * 1_048_576));
    }

    #[test]
    fn top_cpu_sums_user_and_sys_of_the_last_sample() {
        let text = "Load Avg: 1.0, 2.0, 3.0\nCPU usage: 50.0% user, 50.0% sys, 0.0% idle\nCPU usage: 6.25% user, 12.5% sys, 81.25% idle\nNetworks: ug0.\n";
        let pct = parse_top_cpu(text);
        assert!(pct.is_some());
        let pct = pct.unwrap_or(-1.0);
        assert!((pct - 18.75).abs() < 1e-9, "pct was {pct}");
        assert!(parse_top_cpu("no cpu line here").is_none());
    }

    #[test]
    fn vm_stat_used_sums_active_wired_compressed_pages() {
        let text = "Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free:                              12345.\nPages active:                            500000.\nPages inactive:                          100000.\nPages speculative:                         100.\nPages throttled:                               0.\nPages wired down:                        200000.\nCompressor Pages:                            0.\nPages occupied by compressor:            50000.\n";
        let used = parse_vm_stat_used(text, 16_384);
        assert!(used.is_some());
        let used = used.unwrap_or(0);
        assert_eq!(used, (500_000 + 200_000 + 50_000) * 16_384);
        assert!(parse_vm_stat_used("Pages free: 1.\n", 4_096).is_none(), "missing active/wired means unknown");
    }

    #[test]
    fn memory_pressure_parses_dispatch_flags_without_guessing() {
        assert_eq!(parse_memory_pressure("1\n"), Some(MemoryPressure::Normal));
        assert_eq!(parse_memory_pressure("2"), Some(MemoryPressure::Warning));
        assert_eq!(parse_memory_pressure("4"), Some(MemoryPressure::Critical));
        assert_eq!(parse_memory_pressure("0"), None);
        assert_eq!(parse_memory_pressure("3"), None);
        assert_eq!(parse_memory_pressure("not available"), None);
    }

    #[test]
    fn swapusage_parses_mebibyte_suffixes() {
        let text = "vm.swapusage: total = 2048.00M  used = 100.00M  free = 1948.00M  (encrypted)";
        let parsed = parse_swapusage(text);
        assert!(parsed.is_some());
        let Some((total, used)) = parsed else { return };
        assert_eq!(total, 2_147_483_648);
        assert_eq!(used, 104_857_600);
        assert!(parse_swapusage("vm.swapusage: nothing here").is_none());
    }
}
