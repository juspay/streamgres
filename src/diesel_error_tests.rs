use super::*;

#[test]
fn diesel_keeps_database_kinds_and_streamgres_read_errors() {
    let unique = SessionError::database(Some("23505"), "duplicate key");
    assert!(matches!(
        streamgres_error(StreamgresError::Origin(unique)),
        Error::DatabaseError(DatabaseErrorKind::UniqueViolation, _)
    ));

    for error in [
        SessionError::Timeout("deadline reached".into()),
        SessionError::Cancelled("user request".into()),
        SessionError::database(Some("22012"), "division by zero"),
    ] {
        let expected = StreamgresError::Origin(error);
        let Error::QueryBuilderError(source) = streamgres_error(expected.clone()) else {
            panic!("expected the typed Streamgres error");
        };
        assert_eq!(source.downcast_ref::<StreamgresError>(), Some(&expected));
    }
}
