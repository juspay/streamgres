//! Turns raw timestamps into latency numbers.

use crate::client::Seen;
use serde_json::{Value, json};
use std::collections::HashMap;

/// One edit. `acked` is when PostgreSQL confirmed the commit: the clock's start.
#[derive(Debug, Clone, Copy)]
pub struct Write {
    pub id: i64,
    pub version: i64,
    pub due: i64,
    pub sent: i64,
    pub acked: i64,
}

/// What one client watches and what it saw.
pub struct View<'a> {
    pub ids: std::ops::Range<i64>,
    pub log: &'a [Seen],
}

#[derive(Debug)]
struct Delivery {
    /// Which write, as its place in `writes`.
    write: u32,
    /// `None`: still missing when we stopped waiting.
    seen: Option<i64>,
}

/// The value that `p` percent of `sorted` do not exceed (nearest rank).
pub fn percentile(sorted: &[i64], p: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

pub fn ms(ns: i64) -> f64 {
    (ns as f64 / 1000.0).round() / 1000.0
}

pub fn stats(mut values: Vec<i64>) -> Value {
    values.sort_unstable();
    json!({"n": values.len(), "p50": ms(percentile(&values, 50.0)), "p90": ms(percentile(&values, 90.0)),
        "p99": ms(percentile(&values, 99.0)), "max": ms(values.last().copied().unwrap_or(0))})
}

/// Pair every edit with every client that watches it. A client that jumps
/// from version 3 to 6 has caught up with 4, 5 and 6 at that moment.
fn deliveries(writes: &[Write], views: &[View]) -> Vec<Delivery> {
    let mut by_message: HashMap<i64, Vec<(u32, &Write)>> = HashMap::new();
    for (n, write) in writes.iter().enumerate() {
        by_message.entry(write.id).or_default().push((n as u32, write));
    }
    for list in by_message.values_mut() {
        list.sort_unstable_by_key(|(_, w)| w.version);
    }
    // Sized exactly: each view gets one entry per edit of its messages.
    let total = views.iter().flat_map(|v| v.ids.clone()).filter_map(|id| by_message.get(&id)).map(Vec::len).sum();
    let mut out = Vec::with_capacity(total);
    for view in views {
        let mut next: HashMap<i64, usize> = HashMap::new();
        for seen in view.log {
            let id = seen.id as i64;
            let Some(list) = by_message.get(&id) else { continue };
            let at = next.entry(id).or_insert(0);
            while *at < list.len() && list[*at].1.version <= seen.version as i64 {
                let (write, _) = list[*at];
                out.push(Delivery { write, seen: Some(seen.at) });
                *at += 1;
            }
        }
        for id in view.ids.clone() {
            let Some(list) = by_message.get(&id) else { continue };
            for &(write, _) in &list[next.get(&id).copied().unwrap_or(0)..] {
                out.push(Delivery { write, seen: None });
            }
        }
    }
    out
}

/// The report for edits committed in `[start, start + secs)`. Changes that
/// never arrived count as waiting until `stopped`, so they are not hidden.
pub fn report(writes: &[Write], views: &[View], start: i64, secs: i64, stopped: i64) -> Value {
    const SEC: i64 = 1_000_000_000;
    let all = deliveries(writes, views);
    let end = start + secs * SEC;
    let measured: Vec<&Write> = writes.iter().filter(|w| (start..end).contains(&w.acked)).collect();
    let latency = |d: &Delivery| (d.seen.unwrap_or(stopped) - writes[d.write as usize].acked).max(0);
    let between = |from: i64, to: i64| -> Vec<i64> {
        all.iter().filter(|d| (from..to).contains(&writes[d.write as usize].acked)).map(latency).collect()
    };
    let windows: Vec<Value> = [secs / 4, secs / 2, secs]
        .iter()
        .map(|w| json!({"secs": w, "latency_ms": stats(between(start, start + w * SEC))}))
        .collect();
    let slot = |t: i64| usize::try_from((t - start).div_euclid(SEC)).ok().filter(|s| *s < secs as usize);
    let mut committed = vec![0u64; secs as usize];
    let mut delivered = vec![0u64; secs as usize];
    let mut late: Vec<Vec<i64>> = vec![Vec::new(); secs as usize];
    for write in writes {
        if let Some(s) = slot(write.acked) {
            committed[s] += 1;
        }
    }
    for d in &all {
        if let Some(s) = d.seen.and_then(slot) {
            delivered[s] += 1;
        }
        if let Some(s) = slot(writes[d.write as usize].acked) {
            late[s].push(latency(d));
        }
    }
    // Deliveries owed at the end of each second: committed before it ends,
    // not yet seen. Each delivery adds 1 to a run of seconds.
    let mut change = vec![0i64; secs as usize + 1];
    for d in &all {
        let from = ((writes[d.write as usize].acked - start).div_euclid(SEC)).clamp(0, secs);
        let to = d.seen.map_or(secs, |seen| (seen - start).div_euclid(SEC).clamp(0, secs));
        if from < to {
            change[from as usize] += 1;
            change[to as usize] -= 1;
        }
    }
    let backlog: Vec<i64> = change[..secs as usize].iter().scan(0, |sum, c| { *sum += c; Some(*sum) }).collect();
    // How long each write took to reach the last of its viewers.
    let mut last = vec![None::<i64>; writes.len()];
    for d in all.iter().filter(|d| (start..end).contains(&writes[d.write as usize].acked)) {
        let slot = &mut last[d.write as usize];
        *slot = Some(slot.unwrap_or(0).max(latency(d)));
    }
    let per_second: Vec<Value> = late
        .into_iter()
        .map(|mut v| {
            v.sort_unstable();
            json!([ms(percentile(&v, 50.0)), ms(percentile(&v, 99.0))])
        })
        .collect();
    let in_window = || all.iter().filter(|d| (start..end).contains(&writes[d.write as usize].acked));
    json!({
        "committed_rate": measured.len() as f64 / secs as f64,
        "windows": windows,
        "last_tenth_ms": stats(between(end - secs * SEC / 10, end)),
        // The commit happened between `sent` and `acked`, so the true latency
        // lies between `windows` and this.
        "from_sent_ms": stats(in_window().map(|d| d.seen.unwrap_or(stopped) - writes[d.write as usize].sent).collect()),
        "seen_before_ack": in_window().filter(|d| d.seen.is_some_and(|s| s < writes[d.write as usize].acked)).count(),
        "last_viewer_ms": stats(last.into_iter().flatten().collect()),
        "never_delivered": all.iter().filter(|d| d.seen.is_none()).count(),
        "commit_ms": stats(measured.iter().map(|w| w.acked - w.sent).collect()),
        "writer_late_ms": stats(measured.iter().map(|w| (w.sent - w.due).max(0)).collect()),
        "per_second": {"committed": committed, "delivered": delivered, "backlog": backlog, "p50_p99_ms": per_second},
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const MS: i64 = 1_000_000;

    fn write(version: i64, acked_ms: i64) -> Write {
        Write { id: 0, version, due: 0, sent: (acked_ms - 1) * MS, acked: acked_ms * MS }
    }
    fn seen(version: i64, at_ms: i64) -> Seen {
        Seen { id: 0, version: version as i32, at: at_ms * MS }
    }

    #[test]
    fn latency_runs_from_commit_to_visible() {
        let out = report(&[write(2, 100)], &[View { ids: 0..1, log: &[seen(2, 107)] }], 0, 4, 5000 * MS);
        assert_eq!(out["windows"][2]["latency_ms"]["p99"], 7.0);
        assert_eq!(out["from_sent_ms"]["p99"], 8.0);
    }

    #[test]
    fn merged_versions_count_as_delivered_with_their_own_wait() {
        let writes = [write(2, 100), write(3, 110), write(4, 120)];
        let out = report(&writes, &[View { ids: 0..1, log: &[seen(4, 125)] }], 0, 4, 5000 * MS);
        assert_eq!(out["never_delivered"], 0);
        assert_eq!(out["windows"][2]["latency_ms"]["n"], 3);
        assert_eq!(out["windows"][2]["latency_ms"]["max"], 25.0);
    }

    #[test]
    fn a_missing_change_is_reported_and_not_hidden() {
        let writes = [write(2, 100), write(3, 200)];
        let out = report(&writes, &[View { ids: 0..1, log: &[seen(2, 101)] }], 0, 4, 5000 * MS);
        assert_eq!(out["never_delivered"], 1);
        assert_eq!(out["windows"][2]["latency_ms"]["max"], 4800.0);
    }

    #[test]
    fn late_arrivals_after_the_window_still_count() {
        let out = report(&[write(2, 3900)], &[View { ids: 0..1, log: &[seen(2, 9900)] }], 0, 4, 20_000 * MS);
        assert_eq!(out["windows"][2]["latency_ms"]["p99"], 6000.0);
        assert_eq!(out["per_second"]["backlog"][3], 1);
    }

    /// The example from the design: 1,000 a second in, 800 a second out.
    #[test]
    fn overload_makes_p99_grow_with_duration() {
        let writes: Vec<Write> = (0..60_000).map(|i| write(i + 2, i)).collect();
        let log: Vec<Seen> = (0..60_000).map(|i| seen(i + 2, i * 5 / 4 + 5)).collect();
        let out = report(&writes, &[View { ids: 0..1, log: &log }], 0, 60, 100_000 * MS);
        let p99 = |w: usize| out["windows"][w]["latency_ms"]["p99"].as_f64().unwrap();
        assert!((p99(2) - 15_000.0).abs() < 200.0, "{}", p99(2));
        assert!((p99(1) - 7_500.0).abs() < 100.0);
        let backlog = out["per_second"]["backlog"][59].as_i64().unwrap();
        assert!((backlog - 12_000).abs() < 20, "{backlog}");
    }

    #[test]
    fn the_last_viewer_sets_the_wait_for_a_write() {
        let views = [View { ids: 0..1, log: &[seen(2, 103)] }, View { ids: 0..1, log: &[seen(2, 130)] }];
        let out = report(&[write(2, 100)], &views, 0, 4, 5000 * MS);
        assert_eq!(out["windows"][2]["latency_ms"]["p50"], 3.0);
        assert_eq!(out["last_viewer_ms"]["p50"], 30.0);
        assert_eq!(out["last_viewer_ms"]["n"], 1);
    }

    #[test]
    fn backlog_counts_what_is_owed_at_each_second() {
        let writes = [write(2, 500), write(3, 1500)];
        let views = [View { ids: 0..1, log: &[seen(2, 2500), seen(3, 2600)] }];
        let out = report(&writes, &views, 0, 4, 5000 * MS);
        assert_eq!(out["per_second"]["backlog"], json!([1, 2, 0, 0]));
    }

    #[test]
    fn percentile_uses_nearest_rank() {
        let v: Vec<i64> = (1..=100).collect();
        assert_eq!((percentile(&v, 50.0), percentile(&v, 99.0), percentile(&[], 99.0)), (50, 99, 0));
    }
}
