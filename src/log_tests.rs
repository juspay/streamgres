use super::*;

/// A field value that must never be asked for.
fn boom() -> String {
    panic!("formatted although the level is off")
}

/// A line at `level` with two fields.
fn line(level: Level) -> Line {
    Line {
        at: chrono::DateTime::from_timestamp(1_789_819_200, 123_000_000).unwrap(),
        level,
        thread: "streamgres-engine".to_owned(),
        message: "query registered".to_owned(),
        fields: vec![
            ("name", "channelMessages".to_owned()),
            ("ms", "12.5".to_owned()),
            ("rows", "40".to_owned()),
            ("reason", "row budget hit".to_owned()),
        ],
    }
}

#[test]
fn text_and_json_lines_carry_the_same_event() {
    let text = render(&line(Level::Warn), Format::Text);
    assert_eq!(
        text,
        "12:00:00.123 WARN  [streamgres-engine] query registered name=channelMessages ms=12.5 rows=40 reason=\"row budget hit\"\n"
    );
    let json = render(&line(Level::Info), Format::Json);
    let parsed: serde_json::Value = serde_json::from_str(json.trim()).unwrap();
    assert_eq!(parsed["level"], "info");
    assert_eq!(parsed["thread"], "streamgres-engine");
    assert_eq!(parsed["msg"], "query registered");
    assert_eq!(parsed["name"], "channelMessages");
    assert_eq!(parsed["ms"], 12.5);
    assert_eq!(parsed["rows"], 40);
    assert_eq!(parsed["reason"], "row budget hit");
    assert_eq!(parsed["ts"], "2026-09-19T12:00:00.123Z");
}

/// A line below the level is neither formatted (`boom` would panic)
/// nor queued; a line at the level is queued. The count is the
/// process's, so lines other tests log meanwhile may be in it: the
/// last check is that it grew, not by how much.
#[test]
fn a_level_that_is_off_formats_nothing() {
    set_level(Level::Warn);
    assert!(enabled(Level::Error) && enabled(Level::Warn));
    assert!(!enabled(Level::Info) && !enabled(Level::Debug));
    let before = queued();
    log_event!(Level::Debug, "unseen", cost = boom());
    log_info!("unseen {}", 1);
    assert_eq!(queued(), before);
    set_level(Level::Info);
    log_event!(Level::Info, "seen", n = 1);
    flush();
    assert!(queued() > before);
}
