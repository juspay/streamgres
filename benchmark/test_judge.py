"""python3 -m unittest"""
import unittest
from judge import judge


def result(p99=(2, 2, 2), last=1, **change):
    base = {
        "target_rate": 1000, "committed_rate": 1000, "secs": 20, "started_at": 100, "write_failures": [],
        "windows": [{"secs": s, "latency_ms": {"p99": p}} for s, p in zip((5, 10, 20), p99)],
        "last_tenth_ms": {"p50": last}, "wake_late_ms": {"p99": 1}, "never_delivered": 0, "drain_end": "done",
        "wrong_clients": 0, "per_second": {"committed": [1000] * 20}, "streamgres_died": False, "probe_ms": {"before": [97, 97], "after": [98, 97]},
        "cores": {"load": "4-6", "postgres": "2-3"},
        "samples": [{"t": 100 + i, "sg": {"threads": {"engine": i * 0.1}},
                     "load": {"cpu_us": i * 1e6}, "postgres": {"cpu_us": i * 1e6}} for i in range(21)],
    }
    return base | change


class Judge(unittest.TestCase):
    def verdict(self, **change):
        return judge(result(**change))["verdict"]

    def test_steady(self):
        self.assertEqual(self.verdict(), "keeping up")

    def test_p99_that_grows_with_duration(self):
        self.assertEqual(self.verdict(p99=(2000, 5000, 11000), last=11000), "falling behind")

    def test_a_blip_is_not_called_overload(self):
        self.assertEqual(self.verdict(p99=(2, 2, 90), last=1), "unstable")

    def test_a_writer_that_misses_its_rate(self):
        self.assertEqual(self.verdict(committed_rate=900), "not valid")

    def test_missing_samples(self):
        self.assertEqual(self.verdict(samples=[]), "not valid")

    def test_a_busy_load_pod(self):
        self.assertEqual(self.verdict(cores={"load": "4", "postgres": "2-3"}), "not valid")

    def test_lost_data_fails_even_a_run_that_is_not_valid(self):
        self.assertEqual(self.verdict(committed_rate=900, never_delivered=3, drain_end="stalled"), "failed")

    def test_slow_is_not_lost(self):
        self.assertEqual(self.verdict(p99=(2, 5000, 9000), last=9000, never_delivered=3, drain_end="timeout"),
                         "falling behind")

    def with_other(self, cores_per_s, seconds=range(21)):
        r = result()
        for i, s in enumerate(r["samples"]):
            # The container exists only in the given seconds, its counter growing from 0.
            s["others"] = {"abc123": (i - seconds[0]) * cores_per_s * 1e6} if i in seconds else {}
        return judge(r)["verdict"]

    def test_an_idle_container_of_someone_else_is_fine(self):
        self.assertEqual(self.with_other(0.01), "keeping up")

    def test_a_busy_container_of_someone_else_spoils_the_run(self):
        self.assertEqual(self.with_other(0.5), "not valid")

    def test_a_container_that_comes_and_goes_mid_run_is_seen(self):
        self.assertEqual(self.with_other(2.0, seconds=range(8, 11)), "not valid")

    def test_undelivered_changes_after_the_drain_are_not_keeping_up(self):
        self.assertEqual(self.verdict(never_delivered=5, drain_end="timeout"), "falling behind")

    def test_missing_cpu_data_spoils_the_run(self):
        r = result()
        for s in r["samples"]:
            s["load"]["cpu_us"] = None
        self.assertEqual(judge(r)["verdict"], "not valid")

    def test_a_database_count_mismatch_spoils_the_run(self):
        self.assertEqual(self.verdict(problems=["database holds 10 edits, we recorded 9"]), "not valid")

    def test_a_container_that_starts_mid_run_spoils_it(self):
        self.assertEqual(self.verdict(new_others=["sg-audit-pg"]), "not valid")

    def test_a_frozen_load_pod_spoils_the_run(self):
        self.assertEqual(self.verdict(wake_late_ms={"p99": 1, "max": 900}), "not valid")

    def test_an_old_container_first_seen_late_is_not_charged_its_lifetime(self):
        r = result(others_before=["abc123"])
        for i, s in enumerate(r["samples"]):
            s["others"] = {"abc123": 3.6e9} if i > 3 else {}
        r["samples"][0]["others"] = {}
        self.assertEqual(judge(r)["verdict"], "keeping up")

    def test_a_reset_counter_counts_the_time_after_the_reset(self):
        r = result(others_before=["abc123"])
        for i, s in enumerate(r["samples"]):
            s["others"] = {"abc123": 1e9 if i < 10 else (i - 10) * 0.5e6}
        self.assertEqual(judge(r)["verdict"], "not valid")

    def test_thin_cpu_data_spoils_the_run(self):
        r = result()
        for s in r["samples"][2:]:
            s["load"]["cpu_us"] = None
        self.assertEqual(judge(r)["verdict"], "not valid")

    def test_a_missing_pod_spoils_the_run(self):
        r = result()
        for s in r["samples"]:
            del s["postgres"]
        self.assertEqual(judge(r)["verdict"], "not valid")


if __name__ == "__main__":
    unittest.main()


def stream(backlog_mb, slot="nullreader", extra=None, pid=7, wal_mb_s=40, ticks_per_s=30, drained=True):
    """A run whose sender has `backlog_mb[i]` of flushed WAL unsent in second i,
    with 5 more seconds sampled after the window (all sent, unless `drained` is False)."""
    r = result(slot=slot, reader_running=True, cores={"load": "4-6", "postgres": "2-3", "streamgres": "0"})
    r["samples"] = r["samples"] + [{"t": 121 + i, "load": {"cpu_us": 0}, "postgres": {"cpu_us": 0}} for i in range(5)]
    for i, s in enumerate(r["samples"]):
        flushed = i * wal_mb_s * 1e6
        if i <= 20:
            b = backlog_mb[i] if i < len(backlog_mb) else backlog_mb[-1]
        else:
            b = 0 if drained else backlog_mb[-1]
        rows = [{"slot": slot, "active": True, "state": "streaming", "pid": pid(i) if callable(pid) else pid,
                 "sent": flushed - b * 1e6, "confirmed": flushed - b * 1e6}]
        if extra:
            rows.append({"slot": extra, "active": True, "pid": 9, "sent": flushed, "confirmed": flushed, "state": "streaming"})
        rows.append({"slot": "xyne_sync_snap_w_1", "active": True, "pid": 10, "sent": None, "confirmed": 0, "state": "startup"})
        p = rows[0]["pid"]
        s["pg"] = {"slots": rows, "wal": flushed + 1e5, "flushed": flushed}
        s["walsenders"] = {str(p): {"ticks": i * ticks_per_s, "start": 1}}
        s["clk_tck"] = 100
        s["cores"] = [[i * 50, i * 100]]
        s["streamgres"] = {"cpu_us": i * 0.4e6}
    return r


def drop(r, key, seconds):
    for s in r["samples"]:
        if s["t"] - 100 in seconds:
            s.pop(key, None)
    return r


class Sender(unittest.TestCase):
    def verdict(self, r):
        from judge import sender
        return sender(r)["verdict"]

    def test_no_backlog(self):
        self.assertEqual(self.verdict(stream([0.5])), "sender kept up")

    def test_a_spike_that_drains(self):
        # 20 MB at 40 MB/s is half a second; it is gone by the end.
        self.assertEqual(self.verdict(stream([0] * 5 + [20] + [0] * 15)), "sender spiked, recovered")

    def test_a_backlog_that_stays(self):
        self.assertEqual(self.verdict(stream([0] * 5 + [i * 5 for i in range(16)])), "sender fell behind")

    def test_a_backlog_that_never_drains(self):
        # Small in the window, but never sent in the minute after.
        self.assertEqual(self.verdict(stream([0] * 15 + [1.5] * 6, drained=False)), "sender fell behind")

    def test_unflushed_wal_is_not_backlog(self):
        r = stream([0])
        for s in r["samples"]:
            s["pg"]["wal"] += 500e6
        self.assertEqual(self.verdict(r), "sender kept up")

    def test_another_active_slot_spoils_it(self):
        self.assertEqual(self.verdict(stream([0], extra="other")), "not valid")

    def test_the_wrong_slot_is_not_used(self):
        self.assertEqual(self.verdict(stream([0], slot="other") | {"slot": "nullreader"}), "not valid")

    def test_streamgres_slots_match_by_prefix(self):
        r = stream([0], slot="xyne_sync_slot_abc") | {"slot": "xyne_sync_slot_%"}
        self.assertEqual(self.verdict(r), "sender kept up")

    def test_a_sender_restart_spoils_it(self):
        self.assertEqual(self.verdict(stream([0], pid=lambda i: 7 if i < 10 else 8)), "not valid")

    def test_a_reused_pid_is_a_restart(self):
        r = stream([0])
        for s in r["samples"][10:]:
            s["walsenders"]["7"]["start"] = 2
        self.assertEqual(self.verdict(r), "not valid")

    def test_missing_end_of_window_spoils_it(self):
        # 2 of 20 seconds missing passes the 90% rule, but they are the last ones.
        self.assertEqual(self.verdict(drop(stream([0]), "pg", range(14, 21))), "not valid")

    def test_thin_sender_cpu_spoils_it(self):
        self.assertEqual(self.verdict(drop(stream([0]), "walsenders", range(2, 21))), "not valid")

    def test_missing_core_data_spoils_it(self):
        self.assertEqual(self.verdict(drop(stream([0]), "cores", range(0, 21))), "not valid")

    def test_missing_reader_cpu_spoils_it(self):
        self.assertEqual(self.verdict(drop(stream([0]), "streamgres", range(0, 21))), "not valid")

    def test_no_samples_after_the_window_spoil_it(self):
        r = stream([0])
        r["samples"] = [x for x in r["samples"] if x["t"] <= 120]
        self.assertEqual(self.verdict(r), "not valid")

    def test_writers_that_stall_and_catch_up_spoil_it(self):
        r = stream([0])
        r["per_second"]["committed"] = [0, 0] + [1111] * 18
        self.assertEqual(self.verdict(r), "not valid")

    def test_cpu_is_measured(self):
        from judge import sender
        out = sender(stream([0], ticks_per_s=30))
        self.assertEqual((out["sender_cores"], out["reader_core_busy"], out["reader_process_cores"]), (0.3, 0.5, 0.4))
