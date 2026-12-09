# ClickHouse coverage

What nativeclick supports of the ClickHouse native protocol and data types, and what is still missing. Checked against the ClickHouse documentation (data types, native protocol) and the server's protocol definitions on 2026-12-09.

The client speaks protocol revision **54493**. The server's current revision is 54499.

## Supported

- **Packets read:** Data, Exception, Progress, Pong, EndOfStream, ProfileInfo, Totals, Extremes, Log, ProfileEvents, TableColumns, TimezoneUpdate.
- **Column formats:** sparse and replicated columns, strings with a separate size stream.
- **Compression:** reads LZ4, ZSTD and uncompressed frames; writes LZ4, in frames of at most 1 MiB.
- **Queries:** settings, server-side `{name:Type}` parameters, query id, timeout, cancellation, progress events, `WITH TOTALS`, extremes, row count before `LIMIT`.
- **Connection:** user and password, JWT, TLS, quota key, connect timeout, ping, server info, bb8 pool.
- **Types:** every type of the documentation except those listed below. See the [type table](https://github.com/Sn0wAlice/nativeclick#types).

## Not supported yet

### Protocol

| Missing | Effect |
| --- | --- |
| `INSERT ... RETURNING` (revision 54495) | The query fails with the server's `NOT_IMPLEMENTED` error. |
| Revisions 54494 to 54499 | Apart from `RETURNING`, these mostly concern server-to-server exchanges; 54499 adds two fields to the client info. |
| Choice of the compression sent | Data is always sent as LZ4 when the `compression` feature is on: no ZSTD, no per-connection switch. |
| External tables | A query cannot carry a temporary table (for `GLOBAL IN` or a `JOIN` on local data). |
| Server logs and profile events | `Log` and `ProfileEvents` packets are read, then dropped: `send_logs_level` returns nothing to the caller. |
| OpenTelemetry trace context | Never sent. |
| Chunked packets | The client announces `notchunked`. A server configured to require chunked packets refuses the connection. |
| SSH key authentication | The `SshChallenge` packet is an error. |
| Several hosts | The pool takes one address: no failover, no load balancing between replicas. |

### Types

| Type | State |
| --- | --- |
| `QBit(type, dimension[, stride])` | Not recognised: the query fails. |
| `Nested` without `flatten_nested = 1` | Rejected with an explicit error. |
| `AggregateFunction` | Rejected by design: states have no generic format. Select `finalizeAggregation(column)` instead. |
| `JSON` | Read and written as text only; typed paths are not decoded as columns. |
| `Dynamic` | The flattened layout only. |

### Not verified

- JWT authentication is only accepted by ClickHouse Cloud. It is implemented from the server's source and checked by a unit test on the handshake bytes, not against a live service.
