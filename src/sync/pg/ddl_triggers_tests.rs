use super::*;

/// The copy checked in for app `streamgres`, shard 0 and the publication used
/// by the CI smoke (`scripts/sql/ddl-triggers.sql`, what the CI smoke
/// and a lab run through `psql`) is the generator's output, so the two
/// cannot drift: regenerate it from `trigger_stack_sql` with the same
/// app, shard and publication, then check the output in.
#[test]
fn the_checked_in_stack_is_the_generators() {
    let checked_in = include_str!("../../../scripts/sql/ddl-triggers.sql");
    assert_eq!(
        checked_in,
        trigger_stack_sql("streamgres", 0, &["streamgres"])
    );
}

#[test]
fn setup_preserves_delimiters_inside_configured_names() {
    let publication = "archive$$@PREFIX@";
    let sql = trigger_stack_sql("test", 0, &[publication]);
    let specs = function_specs("test", 0, &[publication]);
    assert!(sql.contains("AS $streamgres_body_0$"));
    assert!(specs.iter().any(|spec| spec.body.contains(publication)));
}

/// Names earlier releases installed render byte for byte as they did;
/// only `%` and `\` move into an argument, so they cannot break the format.
#[test]
fn notices_keep_the_installed_form_for_every_working_name() {
    let ignoring = |name| notice(name, " ignoring % % %");
    assert_eq!(ignoring("streamgres_0"), "'streamgres_0 ignoring % % %'");
    assert_eq!(ignoring("review-app_0"), "'review-app_0 ignoring % % %'");
    assert_eq!(ignoring("it's_0"), "'it''s_0 ignoring % % %'");
    assert_eq!(ignoring("50%_0"), "'% ignoring % % %', '50%_0'");
    assert_eq!(ignoring("a\\b_0"), "'% ignoring % % %', E'a\\\\b_0'");
    let sql = trigger_stack_sql("review-app", 0, &["p"]);
    assert!(sql.contains("RAISE NOTICE 'review-app_0 ignoring % % %', reason, tag,"));
    assert!(sql.contains("RAISE NOTICE 'Emitted review-app_0 % for % %', event_type, tag,"));
}

/// The stack is named after the app and the shard the way zero-cache
/// names it, and every placeholder is filled.
#[test]
fn the_trigger_stack_is_named_like_zero_caches() {
    let sql = trigger_stack_sql("zero", 0, &["zero_public_0", "zero_meta"]);
    assert!(
        sql.contains("CREATE EVENT TRIGGER \"zero_ddl_end_0\""),
        "{sql}"
    );
    assert!(sql.contains("CREATE EVENT TRIGGER \"zero_ddl_start_0\""));
    assert!(sql.contains("pg_logical_emit_message(true, 'zero/0/ddl', message)"));
    assert!(sql.contains("\"zero_0\".schema_specs()"));
    assert!(sql.contains("pb.pubname IN ('zero_public_0', 'zero_meta')"));
    assert!(sql.contains("ARRAY['zero_public_0', 'zero_meta']"));
    assert!(sql.contains("json_agg(\"table\" ORDER BY \"schema\", \"name\")"));
    assert!(sql.contains("json_agg(\"index\" ORDER BY \"schema\", \"tableName\", \"name\")"));
    assert!(sql.contains("json_object_agg(\"col\", \"dir\" ORDER BY \"pos\")"));
    let unfilled = sql
        .split('@')
        .skip(1)
        .filter(|rest| rest.starts_with(|c: char| c.is_ascii_uppercase()))
        .count();
    assert_eq!(unfilled, 0, "every placeholder is filled: {sql}");
}
