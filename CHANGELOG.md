# Changelog

## 0.26.11

Targets **ClickHouse 26.11** and supports **26.1 to 26.11**, the targeted version and the 10 releases before it, all tested in CI. 25.11 and 25.12 leave the window.

- Tested against ClickHouse 26.10 and 26.11: the whole suite passes, no client change was needed.
- The client still speaks native protocol revision **54493**. 26.10 announces 54494 and 26.11 announces 54497. The revisions in between add nothing a plain client has to read, except `INSERT ... RETURNING` (54495), which is not supported yet: on these servers such a query fails with the server's `NOT_IMPLEMENTED` error.
- The client version sent to the server is now 26.11.

### Added and fixed

- Compressed INSERT data is sent in frames of at most 1 MiB, like `clickhouse-client`. A block used to go out as a single frame, which fails on very large blocks.
- `Client::query_with_totals` returns the rows with the `WITH TOTALS` row, the extremes and the row count before `LIMIT`. These packets used to be dropped.
- `ClientOptions::jwt` authenticates with a JSON Web Token (ClickHouse Cloud) instead of a user and password. Code that builds `ClientOptions` without `..Default::default()` needs the new field.
- `ClientOptions::compression` chooses the compression of a connection: `Compression::Lz4` (default), `Zstd` or `None`. Data was always sent as LZ4.
- `Client::subscribe_logs` and `Client::subscribe_profile_events` deliver the server's log lines (setting `send_logs_level`) and profile events, with their query id. These packets used to be dropped.
- A `Nested` column of a table created with `flatten_nested = 0` is read and written as an array of tuples. It used to be an error.
- `QueryOptions::trace_context` attaches queries to an OpenTelemetry trace: the server records its spans under that trace, as children of the caller's span.
- The client info fields of protocol revision 54499 (`http_host`, `tls_sni`) are written when that revision is negotiated. The client still announces 54493: only `INSERT ... RETURNING` (54495) keeps it there.

### Security

- A negative number passed as a client-side `$N` argument is written in parentheses. Right after a `-` it used to form `--`, a comment that removed the rest of the line: `a -$1 AND b = 1` with `-1` lost its second condition.
- `ClientOptions` no longer prints `password` and `jwt` in its `Debug` output.
- The type of a `DynamicValue` argument is escaped. A quote in it (an Enum name) used to break the query.
- `ClickhouseLock` quotes its table name and its cluster name, and the migrations table name is quoted. A lock named `a.b` is now the table `_lock_a.b` of the current database, not the table `b` of the database `_lock_a`.

## 0.26.9

The first release under the new versioning: `0.MAJOR.MINOR` follows the targeted ClickHouse version. It targets **ClickHouse 26.9** and supports **25.11 to 26.9**, the targeted version and the 10 releases before it, all tested in CI.

### Protocol

- Native protocol revision **54493** (was 54448, from the ClickHouse 22.x era). Every revision-gated field now follows the revision negotiated with the server, so older servers keep working.
- Reads every column format a recent server sends:
  - sparse columns, including Nullable and tuple elements;
  - replicated columns (JOIN / ARRAY JOIN results);
  - strings with a separate size stream (revision 54492). Strings are also written that way.
- New server packets: ProfileEvents, TimezoneUpdate, Log. A Log packet used to panic the connection.
- Progress reports `elapsed_ns` and `new_total_bytes_to_read`.
- The connection reads `out_of_order_buckets` in block info.

### Client

- `Client::with_options(QueryOptions)` sets, for the queries of a handle:
  - settings;
  - server-side `{name:Type}` parameters (`param`, `param_string`);
  - query id;
  - timeout, which cancels the query on the server.
- Dropping a result stream cancels the query on the server.
- `Client::ping`, `Client::server_info`, and `impl Debug for Client`.
- `ClientOptions::quota_key`, `ClientOptions::connect_timeout`.
- TLS for the bb8 pool: `ConnectionManager::with_tls`.
- Fixes:
  - a request arriving while a large result was being read could corrupt the stream;
  - an unsupported type returned an empty result instead of an error and silently closed the connection;
  - inserts skipped rows that failed to serialize and never reported server-side errors;
  - `DateTime64` before 1970 panicked;
  - `Decimal(P, 0)` / `DateTime64(0)` could not be inserted;
  - ZSTD-compressed answers (the server default since 26.9) could not be read.

### Types

- New: `Bool`, `Date32`, `Time`, `Time64`, `Interval*`, `Nothing` (`SELECT NULL`, `[]`), named tuples, `LineString`, `MultiLineString`, `MultiPoint`, `Geometry`, `Variant`, `Dynamic`, `JSON`, `SimpleAggregateFunction`.
- `Enum8`/`Enum16`:
  - names with commas, quotes or parentheses now parse;
  - values can be written and read as `i8`/`i16` or by name (`String`).
- `chrono::DateTime` is written at the precision of its `DateTime64` column.
- `NaiveDate` is supported, written as `Date` or `Date32` depending on the column.
- `AggregateFunction` columns fail with a clear error pointing to `finalizeAggregation`.

### Cleanup and performance

- **Dependencies removed:**
  - `build.rs` and `rustc_version` (dead);
  - `paste` (unmaintained);
  - `compiler-tools` and its derive. A small hand-written lexer replaces it for `$N` arguments and statement splitting, with the same behaviour plus tests on quoted text, comments and heredocs.
- **Derive on `syn` 3:** the derive no longer panics on unusual generic bounds (`todo!()` removed).
- **Type dispatch:** one codec table instead of four 40-arm matches.
- **Errors:** new `ConnectionClosed`, `Compression` and `Unsupported` variants. `ProtocolError` is kept for real protocol violations by the server. Malformed offsets and maps are errors, not panics.
- **Faster decoding:**
  - fixed-size columns and offsets are read and written in one piece instead of one `await` per value;
  - inserts resolve columns once per block instead of hashing each cell;
  - rows are preallocated.

  Measured with `examples/throughput.rs` (2M rows × 5 columns, ClickHouse 26.9 on localhost):

  | | before | after |
  |---|---|---|
  | SELECT, blocks | 4.0 M rows/s | 6.1 M rows/s |
  | SELECT, derived rows | 2.8 M rows/s | 3.6 M rows/s |
  | INSERT, derived rows | 0.94 M rows/s | 1.5 M rows/s |

  The remaining time is mostly compression (ZSTD from the server, LZ4 on inserts) and the `Value` allocated per cell.

### Breaking changes and how to migrate

- **`Type`, `Value`, `NativeclickError` are `#[non_exhaustive]`, and `Type`/`Value` have new variants.** An exhaustive `match` on them needs a `_ =>` arm.
- **`Bool` columns now read as `Value::Bool`, not `Value::UInt8`.** A `u8` field still reads them, a `bool` field reads both, and `bool` values are written as `Bool` into `Bool` columns.
- **`ClientOptions` has new fields.** A struct literal needs `..Default::default()`.
- **`Progress` and `BlockInfo` are `#[non_exhaustive]` and have new fields.** Build them with `Default::default()`.
- **`DateTime64`/`DynDateTime64` keep their `u64` field.** It holds the raw bits of the signed value; use `from_ticks()`/`ticks()` for dates before 1970.
- **New error variants `Timeout`, `ConnectionClosed`, `Compression`, `Unsupported`.** Some errors moved out of `ProtocolError`:
  - a closed connection is `ConnectionClosed`;
  - a corrupt frame is `Compression`;
  - oversized data is `DeserializeError`.
- **The bfloat16 helper functions are no longer public.** These are `default_bf16_value`, `deserialize_bf16_from_bits`, `serialize_bf16_to_bits`, `hash_bf16` and `is_bfloat16_enabled`.
- **Type names are printed as the server prints them,** e.g. `DateTime64(3, 'UTC')`, `Map(K, V)`.
- **`FromSql` has a new provided method, `from_sql_column`,** which converts a value as read from a column. Existing implementations need no change. Code that calls `FromSql::from_sql` directly on a column type should call `nativeclick::from_sql_resolved` instead, to look through `LowCardinality`, `Variant`/`Dynamic` rows and similar wrappers.
- **Each query now sends two settings:** `output_format_native_write_json_as_string` and `output_format_native_use_flattened_dynamic_and_json_serialization`. They select the JSON and Dynamic formats this client reads, and a caller's own settings override them.
- **The reported client name and version are now `ClickHouse nativeclick` 26.9** (was 22.9), and `distributed_depth` is 0.

## 0.15.x

Fork of [Protryon/klickhouse](https://github.com/Protryon/klickhouse), renamed `nativeclick`.
