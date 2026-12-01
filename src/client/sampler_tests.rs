use super::*;

#[test]
fn thread_names_fold_into_their_pools() {
    assert_eq!(thread_label("streamgres-engi"), "engine");
    assert_eq!(thread_label("streamgres-grou"), "groups");
    assert_eq!(thread_label("streamgres-read"), "reads");
    assert_eq!(thread_label("streamgres-serv"), "server");
    assert_eq!(thread_label("streamgres-metr"), "metrics");
    assert_eq!(thread_label("streamgres-log"), "log");
    assert_eq!(thread_label("server"), "server");
}

#[test]
fn the_resident_set_is_read() {
    assert!(resident_bytes() > 0);
}

/// A stat line's CPU time is `utime + stime` in ticks and its core the
/// `processor` field, both read past the thread's name, which may
/// hold spaces and parentheses.
#[test]
fn a_stat_line_gives_cpu_time_and_the_core() {
    let stat = "12345 (streamgres (eng) x) R 1 1 1 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 1 0 999 \
                    1000000 500 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 7 0 0 0 0 0 0 0 0 0 0 0 0 0";
    let (seconds, core) = parse_stat(stat, 100.0).expect("parsed");
    assert_eq!(seconds, 3.0);
    assert_eq!(core, Some(7));
    assert!(parse_stat("1 (x) R 1", 100.0).is_none());
}

/// CPU time since the last sample goes to the core the thread was
/// sampled on; a first sample only sets the baseline, a thread gone is
/// forgotten.
#[test]
fn cpu_time_is_attributed_to_the_core_a_thread_was_sampled_on() {
    let sample = |tid: u64, seconds: f64, core: u32| ThreadSample {
        tid,
        name: "engine".to_owned(),
        seconds,
        core: Some(core),
        migrations: None,
    };
    let mut account = CoreAccount::default();
    assert_eq!(account.account(&[sample(1, 10.0, 3)]).cores, vec![]);
    assert_eq!(account.account(&[sample(1, 12.5, 3)]).cores, vec![(3, 2.5)]);
    assert_eq!(
        account
            .account(&[sample(1, 13.0, 5), sample(2, 1.0, 5)])
            .cores,
        vec![(3, 2.5), (5, 0.5)],
        "a move charges the new core; a new thread nothing yet"
    );
    assert_eq!(
        account.account(&[sample(2, 1.25, 5)]).cores,
        vec![(3, 2.5), (5, 0.75)],
        "the thread gone is forgotten"
    );
    assert_eq!(
        thread_cpu_seconds(&[sample(1, 1.0, 0), sample(2, 2.0, 1)]),
        vec![("engine".to_owned(), 3.0)]
    );
}

/// The same seconds are kept by thread name and core, so the by-core
/// total is the sum over threads of the by-thread-and-core series, a
/// pool's threads summing under their one name; and every sampled
/// thread reports where it is.
#[test]
fn cpu_time_is_kept_by_thread_and_core_and_every_thread_says_where_it_is() {
    let sample = |tid: u64, name: &str, seconds: f64, core: u32| ThreadSample {
        tid,
        name: name.to_owned(),
        seconds,
        core: Some(core),
        migrations: None,
    };
    let mut account = CoreAccount::default();
    account.account(&[
        sample(1, "engine", 10.0, 3),
        sample(2, "groups", 4.0, 3),
        sample(3, "groups", 4.0, 6),
    ]);
    let got = account.account(&[
        sample(1, "engine", 12.0, 3),
        sample(2, "groups", 4.5, 3),
        sample(3, "groups", 5.0, 6),
    ]);
    assert_eq!(got.cores, vec![(3, 2.5), (6, 1.0)]);
    assert_eq!(
        got.thread_cores,
        vec![
            ("engine".to_owned(), 3, 2.0),
            ("groups".to_owned(), 3, 0.5),
            ("groups".to_owned(), 6, 1.0),
        ]
    );
    let by_core: f64 = got.cores.iter().map(|(_, s)| s).sum();
    let by_thread_core: f64 = got.thread_cores.iter().map(|(_, _, s)| s).sum();
    assert_eq!(by_core, by_thread_core, "the two series sum alike");
    assert_eq!(
        got.placement,
        vec![
            ("engine".to_owned(), 1, 3),
            ("groups".to_owned(), 2, 3),
            ("groups".to_owned(), 3, 6),
        ]
    );
}

/// Moves between cores are summed by thread name from each thread's
/// own counter, as deltas, so a thread gone takes nothing away and a
/// kernel that does not count them leaves the series out.
#[test]
fn moves_between_cores_are_summed_by_thread_name() {
    let sample = |tid: u64, name: &str, moved: Option<u64>| ThreadSample {
        tid,
        name: name.to_owned(),
        seconds: 1.0,
        core: Some(0),
        migrations: moved,
    };
    let mut account = CoreAccount::default();
    assert_eq!(
        account
            .account(&[sample(1, "engine", Some(10)), sample(2, "groups", Some(3))])
            .migrations,
        vec![("engine".to_owned(), 0), ("groups".to_owned(), 0)],
        "a first sample sets the baseline"
    );
    assert_eq!(
        account
            .account(&[
                sample(1, "engine", Some(14)),
                sample(2, "groups", Some(3)),
                sample(3, "groups", Some(100))
            ])
            .migrations,
        vec![("engine".to_owned(), 4), ("groups".to_owned(), 0)]
    );
    assert_eq!(
        account
            .account(&[
                sample(1, "engine", Some(15)),
                sample(3, "groups", Some(102))
            ])
            .migrations,
        vec![("engine".to_owned(), 5), ("groups".to_owned(), 2)],
        "a thread gone takes nothing away"
    );
    assert_eq!(
        CoreAccount::default()
            .account(&[sample(1, "engine", None)])
            .migrations,
        vec![],
        "no counter, no series"
    );
    assert_eq!(
        parse_sched_migrations(
            "x (1, #threads: 1)\n---\nse.exec_start   :  1.5\nse.nr_migrations  :   42\nnr_switches : 7\n"
        ),
        Some(42)
    );
    assert_eq!(parse_sched_migrations("nr_switches : 7\n"), None);
}
