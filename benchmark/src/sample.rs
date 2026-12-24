//! Once a second: CPU and memory of each pod, and where changes are waiting.

use crate::{Args, Res, db};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// `GET /stats` from Streamgres.
pub async fn streamgres(addr: &str) -> Res<Value> {
    let mut socket = tokio::net::TcpStream::connect(addr).await?;
    socket.write_all(b"GET /stats HTTP/1.0\r\nHost: bench\r\n\r\n").await?;
    let mut text = String::new();
    socket.read_to_string(&mut text).await?;
    let body = text.split_once("\r\n\r\n").ok_or("bad reply")?.1;
    let all: Value = serde_json::from_str(body)?;
    Ok(json!({"threads": all["threads_cpu_s"], "engine_busy_s": all["engine_busy_s"],
        "inbox": all["gauges"]["engine_inbox"], "groups_inbox": all["groups_inbox"],
        "feed_lsn": all["gauges"]["feed_lsn"], "rss": all["gauges"]["process_rss_bytes"], "stages": all["stages_us"]}))
}

/// A number after `key` in a cgroup file.
/// Busy and total time of each VM core, from /proc/stat, which a container
/// shares with the VM. This counts all work on a core, kernel work included,
/// not only the pod pinned there.
fn cores(stat: &str) -> Vec<[u64; 2]> {
    stat.lines()
        .filter(|l| l.starts_with("cpu") && l.as_bytes().get(3).is_some_and(u8::is_ascii_digit))
        .map(|l| {
            let v: Vec<u64> = l.split_whitespace().skip(1).filter_map(|x| x.parse().ok()).collect();
            let total: u64 = v.iter().sum();
            [total - v.get(3).unwrap_or(&0) - v.get(4).unwrap_or(&0), total]
        })
        .collect()
}

fn field(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|l| l.strip_prefix(key)?.trim().parse().ok())
}

/// CPU time (µs) of every container that is not one of `ours`, by short id.
fn others(ours: &[&str]) -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    for entry in std::fs::read_dir("/cg/machine.slice").into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(id) = name.strip_prefix("libpod-").and_then(|n| n.strip_suffix(".scope")) else { continue };
        if id.starts_with("conmon-") || ours.contains(&id) {
            continue;
        }
        let stat = std::fs::read_to_string(entry.path().join("cpu.stat")).unwrap_or_default();
        if let Some(us) = field(&stat, "usage_usec ") {
            out.insert(id[..12.min(id.len())].to_string(), json!(us));
        }
    }
    out
}

/// CPU clock ticks and start time of every PostgreSQL replication sender,
/// by pid. The sampler runs in PostgreSQL's pid namespace, so /proc lists them.
fn walsenders() -> serde_json::Map<String, Value> {
    let mut out = serde_json::Map::new();
    for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
        let pid = entry.file_name().to_string_lossy().into_owned();
        if !pid.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let cmdline = std::fs::read(entry.path().join("cmdline")).unwrap_or_default();
        if !String::from_utf8_lossy(&cmdline).contains("walsender") {
            continue;
        }
        let stat = std::fs::read_to_string(entry.path().join("stat")).unwrap_or_default();
        // After the command name: the state is field 3, so utime (14), stime (15)
        // and start time (22) are at 11, 12 and 19.
        let f: Vec<&str> = stat.rsplit_once(')').map_or("", |(_, r)| r).split_whitespace().collect();
        let num = |i: usize| f.get(i).and_then(|x| x.parse::<u64>().ok());
        if let (Some(u), Some(k), Some(start)) = (num(11), num(12), num(19)) {
            out.insert(pid, json!({"ticks": u + k, "start": start}));
        }
    }
    out
}

/// `--pods name=container-id,...`; runs until it is stopped.
pub async fn run(args: &Args) -> Res<()> {
    let pods = args.get("pods", "");
    let addr = args.get("stats", "127.0.0.1:4848");
    let pg = db::connect(&args.get("dsn", "postgres://postgres@127.0.0.1:5432/bench")).await?;
    // Clock ticks per second, for the senders' CPU time.
    let ticks = std::process::Command::new("getconf").arg("CLK_TCK").output()
        .ok().and_then(|o| String::from_utf8(o.stdout).ok()?.trim().parse::<u64>().ok());
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let mut line = json!({"t": crate::uptime()?});
        for (name, id) in pods.split(',').filter_map(|p| p.split_once('=')) {
            let dir = format!("/cg/machine.slice/libpod-{id}.scope");
            let read = |file: &str| std::fs::read_to_string(format!("{dir}/{file}")).unwrap_or_default();
            line[name] = json!({"cpu_us": field(&read("cpu.stat"), "usage_usec "),
                "throttled": field(&read("cpu.stat"), "nr_throttled "),
                "anon": field(&read("memory.stat"), "anon "), "oom": field(&read("memory.events"), "oom_kill ")});
        }
        // Every other container in the VM, found by its cgroup folder, so one that
        // starts, stops or restarts during the run is still seen.
        let ours: Vec<&str> = pods.split(',').filter_map(|p| Some(p.split_once('=')?.1)).collect();
        line["others"] = json!(others(&ours));
        // Each slot's sender is read before the flush position, so flush - sent is never
        // too small. The old fields stay for comparison with earlier runs.
        let row = pg
            .query_one(
                "SELECT (SELECT coalesce(json_agg(json_build_object('slot', s.slot_name, 'active', s.active, \
                   'pid', r.pid, 'state', r.state, 'sent', (r.sent_lsn - '0/0')::float8, \
                   'write', (r.write_lsn - '0/0')::float8, 'flush', (r.flush_lsn - '0/0')::float8, \
                   'confirmed', (s.confirmed_flush_lsn - '0/0')::float8))::text, '[]') \
                   FROM pg_replication_slots s LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid), \
                 (pg_current_wal_lsn() - '0/0')::float8, \
                 (pg_current_wal_flush_lsn() - '0/0')::float8, \
                 (SELECT max(sent_lsn - '0/0')::float8 FROM pg_stat_replication), \
                 (SELECT max(pg_current_wal_lsn() - confirmed_flush_lsn)::float8 FROM pg_replication_slots)",
                &[],
            )
            .await?;
        let slots: Value = serde_json::from_str(&row.get::<_, String>(0))?;
        line["pg"] = json!({"slots": slots, "wal": row.get::<_, f64>(1), "flushed": row.get::<_, f64>(2),
            "sent": row.get::<_, Option<f64>>(3), "unconfirmed": row.get::<_, Option<f64>>(4)});
        line["walsenders"] = json!(walsenders());
        line["clk_tck"] = json!(ticks);
        line["sg"] = streamgres(&addr).await.unwrap_or(Value::Null);
        line["cores"] = json!(cores(&std::fs::read_to_string("/proc/stat").unwrap_or_default()));
        println!("{line}");
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn cores_count_idle_and_iowait_as_not_busy() {
        let stat = "cpu  9 9 9 9 9 9 9 0 0 0\ncpu0 10 0 5 80 5 0 0 0 0 0\ncpu1 1 0 0 99 0 0 0 0 0 0\nintr 1\n";
        assert_eq!(super::cores(stat), vec![[15, 100], [1, 100]]);
    }

    #[test]
    fn stat_fields_after_a_name_with_spaces_and_a_negative_tpgid() {
        // pid (comm) state ppid pgrp session tty tpgid flags minflt cminflt majflt cmajflt utime stime ... starttime
        let stat = "42 (postgres: walsender x) S 1 42 42 0 -1 4194560 10 0 0 0 700 300 0 0 20 0 1 0 5555 0";
        let f: Vec<&str> = stat.rsplit_once(')').map_or("", |(_, r)| r).split_whitespace().collect();
        assert_eq!((f[11], f[12], f[19]), ("700", "300", "5555"));
    }
}
