# Why nativeclick was forked from klickhouse

Nativeclick started in October 2026 as a fork of [Protryon/klickhouse](https://github.com/Protryon/klickhouse) at version 0.15 (commit `263cab6`, protocol revision 54448). The table below is the reason: what klickhouse 0.15 did when the fork was made, next to what nativeclick does today.

**Nativeclick no longer follows upstream.** It is an independent project: it has left the GitHub fork network, it does not merge klickhouse changes, and it does not send pull requests there. The two code bases have diverged too far (protocol layer, error model, type system, test suite) for merges in either direction to be useful.

The klickhouse column is a snapshot of 0.15. Klickhouse has kept moving since (it added ZSTD support in 0.17, for example), and this page is not updated to track it. The original MIT / Apache-2.0 licenses and copyright are kept.

## nativeclick vs klickhouse 0.15

| | klickhouse 0.15 | nativeclick 0.26.11 |
|---|---|---|
| **Compatibility** | | |
| Protocol revision | 54448 (ClickHouse 22.x era) | 54493, negotiated per connection |
| ClickHouse 26.9 (ZSTD answers by default) | ❌ empty results, then the connection dies | ✅ |
| Versions tested in CI | 25.8 | 26.1 → 26.11 (11 versions) |
| Compressed answers read | LZ4 only | LZ4, ZSTD, none |
| Sparse / replicated columns, size-stream strings | ❌ (revision too old to receive them) | ✅ |
| **Reliability** | | |
| Unsupported column type | ❌ "OK, 0 rows", then the connection silently dies | ✅ clear error naming the type |
| Concurrent use of a cloned `Client` | ❌ can corrupt the stream | ✅ |
| INSERT row that fails to serialize | ❌ silently skipped | ✅ error, nothing sent for that block |
| Server-side INSERT errors (constraints…) | ❌ lost | ✅ returned |
| `DateTime64` before 1970 | ❌ panics | ✅ |
| `Decimal(P, 0)`, `DateTime64(0)` inserts | ❌ rejected | ✅ |
| Server log packets (`send_logs_level`) | ❌ panic the connection | ✅ |
| Malformed server data | panics (`unimplemented!`, asserts) | errors for offsets, maps, kinds, packets |
| **Features** | | |
| Per-query settings | ❌ | ✅ `QueryOptions::setting` |
| Server-side `{name:Type}` parameters | ❌ | ✅ `param`, `param_string` |
| Query id | random, hidden | ✅ settable, used in progress events |
| Query timeout | ❌ | ✅ cancels on the server |
| Cancel a running query | ❌ keeps running | ✅ on stream drop or timeout |
| Connect timeout, quota key | ❌ | ✅ `ClientOptions` |
| Ping, server info (version, timezone, profile settings) | ❌ | ✅ `ping()`, `server_info()` |
| TLS in the bb8 pool | ❌ | ✅ `ConnectionManager::with_tls` |
| **Types** | | |
| `Bool` | as `UInt8` | ✅ own type (`u8` still reads it) |
| `Date32`, `Time`, `Time64`, `Interval*` | ❌ | ✅ |
| `Nothing` (`SELECT NULL`, `[]`) | ❌ | ✅ |
| Named tuples | ❌ | ✅ |
| `Enum` names with `,` `'` `(` | ❌ misparsed | ✅, read/write by value or by name |
| `LineString`, `MultiLineString`, `MultiPoint`, `Geometry` | ❌ | ✅ |
| `Variant`, `Dynamic`, `JSON` | ❌ | ✅ |
| `SimpleAggregateFunction` | ❌ | ✅ |
| `AggregateFunction` | ❌ | ❌ by design, explicit error pointing to `finalizeAggregation` |
| **Code health** | | |
| Unmaintained / dead dependencies | `paste`, `compiler-tools`, `rustc_version` + dead `build.rs` | removed |
| Error kinds | catch-all `ProtocolError(String)` | `ConnectionClosed`, `Timeout`, `Compression`, `Unsupported`, … |
| Tests | 13 integration tests, run on one version | 116 unit + 61 integration, on 11 versions |

## Decoding speed

Current figures are on the [Performance](Performance) page. This table is the gain of the 0.26.9 optimizations.

Decoding speed of this crate's decoder before and after the 0.26.9 optimizations. Measured with `examples/throughput.rs` (2M rows × 5 columns, ClickHouse 26.9 on localhost, ZSTD answers):

| | before | after |
|---|---|---|
| SELECT, blocks | 4.0 M rows/s | 6.1 M rows/s |
| SELECT, derived rows | 2.8 M rows/s | 3.6 M rows/s |
| INSERT, derived rows | 0.94 M rows/s | 1.5 M rows/s |
