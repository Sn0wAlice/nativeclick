//! Per-query options (settings, parameters, query id, timeout), cancellation, ping, server info
//! and connection options.

use std::{
    future::Future,
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use nativeclick::{Client, ClientOptions, NativeclickError, QueryOptions, RawRow, Uuid};

async fn bounded<T>(what: &str, future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .unwrap_or_else(|_| panic!("{what}: timed out"))
}

#[derive(nativeclick::Row, Debug)]
struct Text {
    v: String,
}

async fn text(client: &Client, query: &str) -> String {
    bounded(query, client.query_one::<Text>(query))
        .await
        .unwrap()
        .v
}

#[tokio::test]
async fn settings_apply_to_the_queries_of_the_handle() {
    let client = super::get_client().await;
    let with = client.with_options(QueryOptions::new().setting("max_block_size", 1234));
    assert_eq!(
        text(&with, "SELECT toString(getSetting('max_block_size')) AS v").await,
        "1234"
    );
    // The original handle is unchanged.
    assert_ne!(
        text(
            &client,
            "SELECT toString(getSetting('max_block_size')) AS v"
        )
        .await,
        "1234"
    );
    // Settings change behaviour, not just reported values.
    let limited = client.with_options(
        QueryOptions::new()
            .setting("max_result_rows", 10)
            .setting("result_overflow_mode", "throw"),
    );
    let error = bounded(
        "limited",
        limited.query_collect::<RawRow>("SELECT number FROM numbers(1000)"),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, NativeclickError::ServerException { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn unknown_settings_are_ignored_not_fatal() {
    let client = super::get_client().await;
    let with = client.with_options(QueryOptions::new().setting("no_such_setting_at_all", 1));
    assert_eq!(text(&with, "SELECT 'ok' AS v").await, "ok");
}

/// The server rejects the value while reading the query, before the query exists: it sends the
/// error and closes the connection (server behaviour). The caller gets that error, and later
/// calls fail fast instead of hanging.
#[tokio::test]
async fn invalid_setting_value_is_a_server_error() {
    let client = super::get_client().await;
    let with = client.with_options(QueryOptions::new().setting("max_threads", "not a number"));
    let error = bounded("bad", with.execute("SELECT 1")).await.unwrap_err();
    assert!(
        matches!(error, NativeclickError::ServerException { .. }),
        "{error:?}"
    );
    assert!(bounded("next", client.execute("SELECT 1")).await.is_err());
    let fresh = super::get_client().await;
    bounded("fresh", fresh.execute("SELECT 1")).await.unwrap();
}

#[tokio::test]
async fn server_side_parameters() {
    #[derive(nativeclick::Row, Debug)]
    struct Params {
        n: u64,
        s: String,
        ids: Vec<u8>,
        d: String,
        names: Vec<String>,
    }

    let client = super::get_client().await;
    let tricky = "it's a \\ test\nwith 'quotes', tabs\tand {braces} \\n not a newline \0 nul";
    let with = client.with_options(
        QueryOptions::new()
            .param("n", 41)
            .param_string("s", tricky)
            .param("ids", "[1,2,3]")
            .param("names", "['a','b\\'c']")
            .param("d", "2024-02-29"),
    );
    let row: Params = bounded(
        "params",
        with.query_one(
            "SELECT {n:UInt32} + 1 AS n, {s:String} AS s, {ids:Array(UInt8)} AS ids, \
             toString({d:Date}) AS d, {names:Array(String)} AS names",
        ),
    )
    .await
    .unwrap();
    assert_eq!(row.n, 42);
    assert_eq!(row.s, tricky);
    assert_eq!(row.ids, vec![1, 2, 3]);
    assert_eq!(row.d, "2024-02-29");
    assert_eq!(row.names, vec!["a".to_string(), "b'c".to_string()]);

    // Parameters are values, never SQL: no injection.
    let injected = client.with_options(QueryOptions::new().param_string("s", "x' OR 1=1 --"));
    assert_eq!(
        text(&injected, "SELECT {s:String} AS v").await,
        "x' OR 1=1 --"
    );

    // A missing parameter is a server error.
    assert!(
        bounded("missing", client.execute("SELECT {absent:UInt8}"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn parameters_in_inserts() {
    #[derive(nativeclick::Row, Debug)]
    struct Item {
        id: u32,
        name: String,
    }

    let client = super::get_client().await;
    super::prepare_table("test_options_params", "id UInt32, name String", &client).await;
    let with = client.with_options(QueryOptions::new().param("id", 7).param("name", "seven"));
    bounded(
        "insert select",
        with.execute("INSERT INTO test_options_params SELECT {id:UInt32}, {name:String}"),
    )
    .await
    .unwrap();
    let rows: Vec<Item> = bounded(
        "select",
        client.query_collect("SELECT id, name FROM test_options_params"),
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].id, rows[0].name.as_str()), (7, "seven"));
}

#[tokio::test]
async fn query_id_reaches_the_server() {
    let client = super::get_client().await;
    let id = Uuid::new_v4();
    let with = client.with_options(QueryOptions::new().query_id(id));
    assert_eq!(text(&with, "SELECT queryID() AS v").await, id.to_string());
}

#[tokio::test]
async fn timeout_fails_the_query_and_cancels_it_on_the_server() {
    let client = super::get_client().await;
    let id = Uuid::new_v4();
    let slow = client.with_options(
        QueryOptions::new()
            .query_id(id)
            .setting("max_block_size", 1)
            .timeout(Duration::from_millis(500)),
    );
    let started = Instant::now();
    let error = bounded(
        "slow",
        slow.query_collect::<RawRow>("SELECT sleepEachRow(0.1) FROM numbers(300)"),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, NativeclickError::Timeout), "{error:?}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );

    // The connection is usable right away: the server stopped the query.
    let started = Instant::now();
    assert_eq!(text(&client, "SELECT 'after' AS v").await, "after");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        text(
            &client,
            &format!("SELECT toString(count()) AS v FROM system.processes WHERE query_id = '{id}'")
        )
        .await,
        "0"
    );
}

#[tokio::test]
async fn fast_queries_are_not_affected_by_a_timeout() {
    let client = super::get_client().await;
    let with = client.with_options(QueryOptions::new().timeout(Duration::from_secs(10)));
    for _ in 0..20 {
        assert_eq!(text(&with, "SELECT 'quick' AS v").await, "quick");
    }
}

#[tokio::test]
async fn dropping_a_stream_cancels_the_query() {
    let client = super::get_client().await;
    let id = Uuid::new_v4();
    let with = client.with_options(
        QueryOptions::new()
            .query_id(id)
            .setting("max_block_size", 1),
    );
    let mut stream = with
        .query::<RawRow, _>("SELECT sleepEachRow(0.1), number FROM numbers(1000)")
        .await
        .unwrap();
    // Read one row, then give up on the 100s query.
    bounded("first row", stream.next()).await.unwrap().unwrap();
    drop(stream);

    let started = Instant::now();
    assert_eq!(text(&client, "SELECT 'next' AS v").await, "next");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the dropped query kept the connection busy for {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn ping_works_alone_and_between_queries() {
    let client = super::get_client().await;
    bounded("ping", client.ping()).await.unwrap();
    let pings: Vec<_> = (0..10)
        .map(|_| {
            let client = client.clone();
            tokio::spawn(async move {
                client.ping().await?;
                client
                    .query_collect::<RawRow>("SELECT number FROM numbers(100)")
                    .await
            })
        })
        .collect();
    for ping in pings {
        assert_eq!(bounded("ping", ping).await.unwrap().unwrap().len(), 100);
    }
}

#[tokio::test]
async fn server_info_is_reported() {
    let client = super::get_client().await;
    let info = client.server_info();
    assert_eq!(info.name, "ClickHouse");
    #[derive(nativeclick::Row)]
    struct Version {
        v: String,
    }
    let version: Version = client.query_one("SELECT version() AS v").await.unwrap();
    assert!(
        version
            .v
            .starts_with(&format!("{}.{}.", info.version_major, info.version_minor)),
        "{} vs {info:?}",
        version.v
    );
    assert!(info.negotiated_revision <= info.revision);
    assert!(info.negotiated_revision >= 54459, "{info:?}");
    assert!(info.timezone.is_some());
}

#[tokio::test]
async fn progress_reports_server_time() {
    let client = super::get_client().await;
    let mut progress = client.subscribe_progress();
    bounded(
        "query",
        client.execute("SELECT count() FROM numbers(10000000) WHERE sleepEachRow(0) = 0"),
    )
    .await
    .unwrap();
    let mut total = nativeclick::Progress::default();
    while let Ok((_, update)) = progress.try_recv() {
        total += update;
    }
    assert!(total.read_rows > 0, "{total:?}");
    assert!(total.elapsed_ns.is_some(), "{total:?}");
}

#[tokio::test]
async fn connect_timeout() {
    let options = ClientOptions {
        connect_timeout: Some(Duration::from_millis(300)),
        ..Default::default()
    };
    let started = Instant::now();
    // Non-routable address: the TCP connect never completes.
    let error = Client::connect("10.255.255.1:9000", options)
        .await
        .unwrap_err();
    assert!(matches!(error, NativeclickError::Timeout), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn wrong_password_fails_at_connect() {
    let address =
        std::env::var("NATIVECLICK_TEST_ADDR").unwrap_or_else(|_| "127.0.0.1:9000".into());
    let options = ClientOptions {
        password: "definitely wrong".to_string(),
        connect_timeout: Some(Duration::from_secs(10)),
        ..Default::default()
    };
    let error = Client::connect(address, options).await.unwrap_err();
    assert!(
        matches!(error, NativeclickError::ServerException { .. }),
        "{error:?}"
    );
}

/// With `send_logs_level`, the server interleaves Log packets with the answer: they used to
/// panic the connection task.
#[tokio::test]
async fn server_logs_are_received() {
    let client = super::get_client().await;
    let with = client.with_options(QueryOptions::new().setting("send_logs_level", "trace"));
    for _ in 0..3 {
        let rows = bounded(
            "logs",
            with.query_collect::<RawRow>("SELECT number, toString(number) FROM numbers(10000)"),
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 10000);
    }
    bounded("insert", with.execute("SELECT 1")).await.unwrap();
    assert!(!client.is_closed());
}

/// Each compression choice round-trips data in both directions, including a block larger than
/// one compressed frame.
#[tokio::test]
async fn every_compression_round_trips() {
    use nativeclick::Compression;

    #[derive(nativeclick::Row, Debug, Clone, PartialEq)]
    struct Item {
        id: u64,
        text: String,
    }
    #[derive(nativeclick::Row)]
    struct Check {
        rows: u64,
        ids: u64,
    }

    for (compression, table) in [
        (Compression::None, "test_compression_none"),
        (Compression::Lz4, "test_compression_lz4"),
        (Compression::Zstd, "test_compression_zstd"),
    ] {
        let client = super::get_client_with(|options| options.compression = compression).await;
        super::prepare_table(table, "id UInt64, text String", &client).await;
        let rows: Vec<Item> = (0..50_000u64)
            .map(|id| Item {
                id,
                text: format!("row number {id:030}"),
            })
            .collect();
        client
            .insert_native_block(format!("INSERT INTO {table} FORMAT native"), rows.clone())
            .await
            .unwrap_or_else(|e| panic!("{compression:?}: {e}"));

        let check: Check = client
            .query_one(format!(
                "SELECT count() AS rows, sum(id) AS ids FROM {table}"
            ))
            .await
            .unwrap();
        assert_eq!(
            (check.rows, check.ids),
            (50_000, 49_999 * 50_000 / 2),
            "{compression:?}"
        );
        let back: Vec<Item> = client
            .query_collect(format!("SELECT * FROM {table} ORDER BY id"))
            .await
            .unwrap();
        assert_eq!(back, rows, "{compression:?}");
    }
}

/// Server logs and profile events reach the subscribers, tagged with the query id.
#[tokio::test]
async fn logs_and_profile_events_are_delivered() {
    let client = super::get_client().await;
    let id = nativeclick::Uuid::new_v4();
    let with = client.with_options(
        QueryOptions::new()
            .query_id(id)
            .setting("send_logs_level", "trace"),
    );
    let mut logs = client.subscribe_logs();
    let mut events = client.subscribe_profile_events();

    let rows = bounded(
        "query",
        with.query_collect::<RawRow>("SELECT sum(number) FROM numbers(100000)"),
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);

    let mut lines = vec![];
    while let Ok((query, log)) = logs.try_recv() {
        assert_eq!(query, id);
        assert_eq!(log.query_id, id.to_string());
        lines.push(log);
    }
    assert!(!lines.is_empty(), "no log line received");
    assert!(
        lines
            .iter()
            .all(|x| !x.text.is_empty() && (1..=8).contains(&x.priority))
    );

    let mut names = vec![];
    while let Ok((query, event)) = events.try_recv() {
        assert_eq!(query, id);
        assert!(
            event.kind == "increment" || event.kind == "gauge",
            "{event:?}"
        );
        names.push(event.name);
    }
    assert!(names.iter().any(|x| x == "SelectedRows"), "{names:?}");
}

/// The trace context of a query reaches the server: its spans are recorded under that trace,
/// as children of the caller's span.
#[tokio::test]
async fn trace_context_is_recorded_by_the_server() {
    #[derive(nativeclick::Row)]
    struct Spans {
        spans: u64,
        children: u64,
    }

    let client = super::get_client().await;
    let trace_id = nativeclick::Uuid::new_v4();
    let span_id = 0x1122_3344_5566_7788u64;
    let traced = client.with_options(QueryOptions::new().trace_context(
        nativeclick::TraceContext {
            trace_id: trace_id.as_u128(),
            span_id,
            tracestate: "vendor=nativeclick".to_string(),
            trace_flags: 1,
        },
    ));
    bounded(
        "traced",
        traced.execute("SELECT sum(number) FROM numbers(1000)"),
    )
    .await
    .unwrap();
    bounded("flush", client.execute("SYSTEM FLUSH LOGS"))
        .await
        .unwrap();

    let found: Spans = bounded(
        "spans",
        client.query_one(format!(
            "SELECT count() AS spans, countIf(parent_span_id = {span_id}) AS children \
             FROM system.opentelemetry_span_log WHERE trace_id = toUUID('{trace_id}')"
        )),
    )
    .await
    .unwrap();
    assert!(found.spans > 0, "no span recorded for the trace");
    assert!(
        found.children > 0,
        "no span is a child of the caller's span"
    );
}

#[test]
fn debug_output_hides_credentials() {
    let options = ClientOptions {
        password: "hunter2".to_string(),
        jwt: "tok.en".to_string(),
        ..Default::default()
    };
    let debug = format!("{options:?}");
    assert!(
        !debug.contains("hunter2") && !debug.contains("tok.en"),
        "{debug}"
    );
    assert!(debug.contains("username: \"default\""), "{debug}");
    // An unset secret is shown as empty, so a missing password stays visible.
    assert!(format!("{:?}", ClientOptions::default()).contains("password: \"\""));
}
