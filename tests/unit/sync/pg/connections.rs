use streamgres::sync::pg::binary::oid;
use streamgres::sync::pg::connections::*;

/// A `text[]` bind is Postgres's one-dimensional array format.
#[test]
fn text_arrays_encode() {
    let bind = text_array(&["a", "bc"]);
    assert_eq!(bind.type_oid, 1009);
    let bytes = bind.bytes.unwrap();
    assert_eq!(&bytes[..4], &1i32.to_be_bytes());
    assert_eq!(&bytes[12..16], &2i32.to_be_bytes());
    assert_eq!(&bytes[bytes.len() - 2..], b"bc");
}

/// Typed getters read the integer widths and booleans.
#[test]
fn raw_rows_read_typed_cells() {
    let rows = RawRows {
        columns: vec![
            RawColumn {
                name: "a".into(),
                type_oid: oid::INT4,
            },
            RawColumn {
                name: "b".into(),
                type_oid: oid::BOOL,
            },
            RawColumn {
                name: "c".into(),
                type_oid: oid::TEXT,
            },
        ],
        rows: vec![vec![Some(5i32.to_be_bytes().to_vec()), Some(vec![0]), None]],
    };
    assert_eq!(rows.int(0, 0).unwrap(), Some(5));
    assert_eq!(rows.bool(0, 1).unwrap(), Some(false));
    assert_eq!(rows.text(0, 2).unwrap(), None);
    assert!(rows.int(1, 0).is_err());
}
