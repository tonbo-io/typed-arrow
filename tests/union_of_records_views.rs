//! A union whose variants are `#[derive(Record)]` structs, read back through views.
//!
//! Regression: the generated union view enum derived `Debug` and `Clone`, which record, list and
//! map views do not implement, so this did not compile with the `views` feature.

use typed_arrow::{List, Map, arrow_array::RecordBatch, prelude::*};

#[derive(Record, Debug, Clone, PartialEq)]
pub struct WithList {
    xs: List<u64>,
}

#[derive(Record, Debug, Clone, PartialEq)]
pub struct WithNumber {
    n: u64,
}

#[derive(Union, Debug, Clone, PartialEq)]
#[union(mode = "dense")]
pub enum Payload {
    #[union(tag = 1, field = "a")]
    A(WithList),
    #[union(tag = 2, field = "b")]
    B(WithNumber),
}

#[derive(Record, Debug, Clone, PartialEq)]
pub struct Row {
    payload: Payload,
}

#[test]
fn union_of_records_round_trips_through_views() -> Result<(), SchemaError> {
    let rows = vec![
        Row {
            payload: Payload::A(WithList {
                xs: List::new(vec![1, 2, 3]),
            }),
        },
        Row {
            payload: Payload::B(WithNumber { n: 7 }),
        },
        Row {
            payload: Payload::A(WithList {
                xs: List::new(vec![]),
            }),
        },
    ];

    let mut builders = <Row as BuildRows>::new_builders(rows.len());
    builders.append_rows(rows.clone());
    let batch: RecordBatch = builders.finish().into_record_batch();

    let mut decoded = Vec::new();
    for view in batch.iter_views::<Row>()? {
        decoded.push(Row::try_from(view?)?);
    }
    assert_eq!(decoded, rows);
    Ok(())
}

#[derive(Union, Debug, Clone, PartialEq)]
#[union(mode = "dense")]
enum CollectionPayload {
    Number(WithNumber),
    Numbers(List<i64>),
    Counts(Map<String, i64>),
}

#[derive(Record, Debug, Clone, PartialEq)]
struct CollectionRow {
    payload: CollectionPayload,
}

#[test]
fn union_with_record_list_and_map_variants_round_trips() -> Result<(), SchemaError> {
    let rows = vec![
        CollectionRow {
            payload: CollectionPayload::Number(WithNumber { n: 42 }),
        },
        CollectionRow {
            payload: CollectionPayload::Numbers(List::new(vec![10, 20, 30])),
        },
        CollectionRow {
            payload: CollectionPayload::Counts(Map::new(vec![
                ("alpha".to_string(), 1),
                ("beta".to_string(), 2),
            ])),
        },
    ];

    let mut builders = <CollectionRow as BuildRows>::new_builders(rows.len());
    builders.append_rows(rows.clone());
    let batch: RecordBatch = builders.finish().into_record_batch();

    let mut decoded = Vec::new();
    for view in batch.iter_views::<CollectionRow>()? {
        decoded.push(CollectionRow::try_from(view?)?);
    }
    assert_eq!(decoded, rows);
    Ok(())
}

#[derive(Union, Debug, Clone, PartialEq)]
#[union(view(derive(Debug, Clone, PartialEq)))]
enum Scalar {
    Int(i32),
    Text(String),
}

#[derive(Record, Debug, Clone, PartialEq)]
struct ScalarRow {
    value: Scalar,
}

#[test]
fn view_derive_forwards_derives_to_the_view_enum() -> Result<(), SchemaError> {
    let rows = vec![
        ScalarRow {
            value: Scalar::Int(42),
        },
        ScalarRow {
            value: Scalar::Text("hello".to_string()),
        },
    ];

    let mut b = <ScalarRow as BuildRows>::new_builders(rows.len());
    b.append_rows(rows.clone());
    let batch: RecordBatch = b.finish().into_record_batch();

    let views: Vec<ScalarView<'_>> = batch
        .iter_views::<ScalarRow>()?
        .map(|row| row.map(|row| row.value))
        .collect::<Result<_, _>>()?;

    // `Clone`, `PartialEq` and `Debug` all come from `view(derive(..))`.
    let cloned = views.clone();
    assert_eq!(cloned, views);
    assert_eq!(format!("{:?}", views[0]), "Int(42)");
    assert_eq!(format!("{:?}", views[1]), "Text(\"hello\")");
    Ok(())
}

#[derive(Union, Debug, Clone, PartialEq)]
#[union(view(derive(::core::fmt::Debug)))]
#[union(view(derive(serde::Serialize)))]
enum Labelled {
    Code(i32),
    Label(String),
}

#[derive(Record, Debug, Clone, PartialEq)]
struct LabelledRow {
    item: Labelled,
}

#[test]
fn view_derive_accepts_paths_across_repeated_attributes() -> Result<(), SchemaError> {
    let rows = vec![
        LabelledRow {
            item: Labelled::Code(7),
        },
        LabelledRow {
            item: Labelled::Label("ok".to_string()),
        },
    ];

    let mut b = <LabelledRow as BuildRows>::new_builders(rows.len());
    b.append_rows(rows);
    let batch: RecordBatch = b.finish().into_record_batch();

    let mut json = Vec::new();
    for row in batch.iter_views::<LabelledRow>()? {
        json.push(serde_json::to_string(&row?.item).expect("serialize view"));
    }
    assert_eq!(json, [r#"{"Code":7}"#, r#"{"Label":"ok"}"#]);
    Ok(())
}

#[derive(Union, Debug, Clone, PartialEq)]
#[union(view(derive()))]
enum EmptyDerive {
    Rec(WithNumber),
    Flag(bool),
}

#[derive(Record, Debug, Clone, PartialEq)]
struct EmptyDeriveRow {
    payload: EmptyDerive,
}

#[test]
fn empty_view_derive_adds_nothing() -> Result<(), SchemaError> {
    let rows = vec![
        EmptyDeriveRow {
            payload: EmptyDerive::Rec(WithNumber { n: 9 }),
        },
        EmptyDeriveRow {
            payload: EmptyDerive::Flag(true),
        },
    ];

    let mut b = <EmptyDeriveRow as BuildRows>::new_builders(rows.len());
    b.append_rows(rows.clone());
    let batch: RecordBatch = b.finish().into_record_batch();

    let mut decoded = Vec::new();
    for view in batch.iter_views::<EmptyDeriveRow>()? {
        decoded.push(EmptyDeriveRow::try_from(view?)?);
    }
    assert_eq!(decoded, rows);
    Ok(())
}
