#[derive(nativeclick::Row, Debug, Default, PartialEq, Clone)]
pub struct Nest {
    nest_string: String,
    nest_u64: Option<u64>,
    nest_null_string: Option<String>,
    nest_i16: i16,
}

#[derive(nativeclick::Row, Debug, Default, PartialEq, Clone)]
pub struct TestSerializeNested {
    #[nativeclick(nested)]
    nest: Vec<Nest>,
}

// used to test compilation with multiple nested entries
#[allow(unused)]
#[derive(nativeclick::Row, Debug, Default)]
struct TestSerializeNested2 {
    #[nativeclick(nested)]
    nest: Vec<Nest>,
    #[nativeclick(nested)]
    nest2: Vec<Nest>,
}

#[tokio::test]
async fn test_client() {
    let _ = env_logger::builder()
        .filter_level(log::LevelFilter::Info)
        .try_init();
    let client = super::get_client().await;

    super::prepare_table(
        "test_nested",
        r"
        nest Nested
        (
            nest_string String,
            nest_u64 Nullable(UInt64),
            nest_null_string Nullable(String),
            nest_i16 Int16
        ),
    ",
        &client,
    )
    .await;

    let items = vec![
        TestSerializeNested {
            nest: vec![
                Nest {
                    nest_string: "nest1".to_string(),
                    nest_u64: Some(1),
                    nest_null_string: None,
                    nest_i16: 32,
                },
                Nest {
                    nest_string: "nest2".to_string(),
                    nest_u64: Some(2),
                    nest_null_string: None,
                    nest_i16: 64,
                },
            ],
        },
        TestSerializeNested::default(),
    ];

    client
        .insert_native_block("INSERT INTO test_nested FORMAT Native", items.clone())
        .await
        .unwrap();

    let items2= client
        .query_collect::<TestSerializeNested>("SELECT nest.nest_string, nest.nest_u64, nest.nest_null_string, nest.nest_i16 FROM test_nested")
        .await
        .unwrap();
    assert_eq!(items, items2);
}

/// With `flatten_nested = 0` a Nested column is not split into arrays: it is read and written
/// as an array of tuples.
#[tokio::test]
async fn test_nested_not_flattened() {
    #[derive(nativeclick::Row, Debug, Clone, PartialEq)]
    struct Whole {
        id: u32,
        nest: Vec<(u32, String)>,
    }

    let client = super::get_client()
        .await
        .with_options(nativeclick::QueryOptions::new().setting("flatten_nested", 0));
    client
        .execute("DROP TABLE IF EXISTS test_nested_whole")
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE test_nested_whole (id UInt32, nest Nested(a UInt32, b String)) \
             ENGINE = Memory",
        )
        .await
        .unwrap();

    let rows = vec![
        Whole {
            id: 1,
            nest: vec![(1, "x".to_string()), (2, "y".to_string())],
        },
        Whole {
            id: 2,
            nest: vec![],
        },
    ];
    client
        .insert_native_block("INSERT INTO test_nested_whole FORMAT native", rows.clone())
        .await
        .unwrap();
    let back: Vec<Whole> = client
        .query_collect("SELECT * FROM test_nested_whole ORDER BY id")
        .await
        .unwrap();
    assert_eq!(back, rows);

    #[derive(nativeclick::Row)]
    struct Sub {
        a: Vec<u32>,
    }
    let sub: Sub = client
        .query_one("SELECT nest.a AS a FROM test_nested_whole WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(sub.a, [1, 2]);
}
