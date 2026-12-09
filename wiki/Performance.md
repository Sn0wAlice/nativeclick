# Performance

How fast nativeclick reads and writes, how to measure it on your own setup, and which choices matter.

## Measurements

Measured on 2026-12-09 with nativeclick 0.26.11 against ClickHouse 26.11 in Docker Desktop on an Apple M1 Pro, client and server on the same machine. The workload is 2 million rows of 5 columns (`UInt64`, `String`, `Float64`, `Array(String)`, `Nullable(UInt8)`); inserts go to a `Null` table, in blocks of 100 000 rows. Each figure is the best of 6 runs.

| Compression | SELECT, blocks | SELECT, derived rows | INSERT, derived rows |
| --- | --- | --- | --- |
| `Lz4` (default) | 5.6 M rows/s | 3.5 M rows/s | 1.3 M rows/s |
| `Zstd` | 5.7 M rows/s | 3.5 M rows/s | 1.5 M rows/s |
| `None` | 2.0 M rows/s | 2.1 M rows/s | 1.4 M rows/s |

How to read them:

- **They are noisy.** Runs of the same configuration varied by up to a factor of two. Treat differences under 20 % as equal.
- **They measure the client and a loopback link**, not ClickHouse: the query generates its rows from `numbers()` and the insert target stores nothing.
- **`None` is slower here because of Docker's port forwarding**, which is the bottleneck of this setup: fewer bytes cross it when the data is compressed. On a direct loopback or a fast local network, uncompressed data can win instead. Measure on your own link.

### Reproduce

```sh
docker run -d --name clickhouse -p 19000:9000 -e CLICKHOUSE_SKIP_USER_SETUP=1 --ulimit nofile=262144:262144 clickhouse/clickhouse-server:26.11
NATIVECLICK_TEST_ADDR=127.0.0.1:19000 cargo run --release --example throughput
```

The example reads its options from the environment:

| Variable | Meaning | Default |
| --- | --- | --- |
| `THROUGHPUT_COMPRESSION` | `lz4`, `zstd` or `none`, for both directions | `lz4` |
| `THROUGHPUT_BATCH` | rows per inserted block | `100000` |
| `THROUGHPUT_ROUNDS` | repetitions of the two SELECTs | `2` |
| `THROUGHPUT_INSERT_ROUNDS` | repetitions of the INSERT | `1` |

## Compression

`ClientOptions::compression` sets the codec of the blocks the client sends, and whether the server compresses its answers:

```rust
use nativeclick::{ClientOptions, Compression};

let options = ClientOptions {
    compression: Compression::Zstd,
    ..Default::default()
};
```

- **`Lz4`** is the default: cheap on the CPU, a good choice on most links.
- **`Zstd`** compresses better, for slow or metered links. In the measurements above it cost nothing compared to `Lz4`.
- **`None`** skips the work, for a link faster than the compressor.

The server picks the codec of its **answers** itself, with its setting `network_compression_method` (`ZSTD` by default since ClickHouse 26.9), whatever the client sends. To change it, pass the setting with the query: `QueryOptions::new().setting("network_compression_method", "LZ4")`. The client reads every codec.

## Reading

| Method | What it does | Use it for |
| --- | --- | --- |
| `query_raw` | a stream of column blocks, as received | the fastest path: 5.6 M against 3.5 M rows/s above, when you can work on columns |
| `query` | a stream of rows of a `#[derive(Row)]` struct | large results: rows are produced block by block |
| `query_collect` | the same rows, in a `Vec` | results that fit in memory |
| `query_one`, `query_opt` | the first row | lookups |

- **Streaming is bounded in memory.** The client holds at most 32 blocks that the caller has not read yet; past that, it stops reading the socket until the caller catches up.
- **Dropping a stream cancels the query** on the server, so stopping early is free.
- **Select only the columns you read.** Every column sent is decoded, whether a field uses it or not.

## Inserts

`insert_native` takes a stream of `Vec<T>`: each item is sent as one block, as soon as the stream yields it.

- **Send blocks, not rows.** One INSERT statement per row costs a round trip each; one INSERT with a stream of blocks costs one.
- **Block size matters little for the client, up to a point.** Measured with `Lz4`, same workload:

  | Rows per block | INSERT |
  | --- | --- |
  | 1 000 | 1.2 M rows/s |
  | 10 000 | 1.4 M rows/s |
  | 100 000 | 1.4 M rows/s |
  | 1 000 000 | 0.9 M rows/s |

  Very large blocks are slower: each one is built, serialized and compressed in memory before it leaves.
- **This says nothing about the server.** The target here is a `Null` table. On a `MergeTree` table, how ClickHouse groups inserted blocks into parts decides most of the cost: see its [bulk insert guidance](https://clickhouse.com/docs/optimize/bulk-inserts).
- **Stream instead of collecting.** A stream that yields blocks as they are produced keeps one block in memory, where `insert_native_block` holds every row at once.

## Connections

- **One `Client` is one TCP connection.** It is cheap to clone and usable from many tasks, but its queries run one after the other: clones share the connection, they do not add capacity.
- **For queries in parallel, use several connections**, for example the bb8 pool (feature `bb8`):

  ```rust
  let manager = nativeclick::ConnectionManager::new("127.0.0.1:9000", ClientOptions::default()).await?;
  let pool = nativeclick::bb8::Pool::builder().max_size(8).build(manager).await?;
  let client = pool.get().await?;
  ```
- **A long query blocks the ones queued behind it** on the same connection. Give long-running queries their own connection, or a `QueryOptions::timeout`.
