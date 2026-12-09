# nativeclick

**A pure Rust client for [ClickHouse](https://clickhouse.com/docs) over the native TCP protocol**, for async (tokio) applications, with derive-based rows.

The crate version follows the ClickHouse version it targets (`0.26.11` targets ClickHouse 26.11), and each release supports the targeted version and the 10 releases before it.

## Pages

| Page | What it covers |
| --- | --- |
| [ClickHouse coverage](ClickHouse-Coverage) | What the client supports of the native protocol and the data types, and what is still missing. |
| [Performance](Performance) | Measured throughput, how to reproduce it, and the choices that matter: compression, reading, inserts, connections. |
| [Why a fork](Why-Fork) | Why nativeclick was forked from klickhouse 0.15, and why it no longer follows it. |

## Using the crate

The usage guide lives in the [README](https://github.com/Sn0wAlice/nativeclick#readme), where its examples are compiled by the test suite:

- [Getting started](https://github.com/Sn0wAlice/nativeclick#getting-started)
- [Queries](https://github.com/Sn0wAlice/nativeclick#queries), per-query options, connection, errors
- [Types](https://github.com/Sn0wAlice/nativeclick#types)
- [Feature flags](https://github.com/Sn0wAlice/nativeclick#feature-flags)
- [Running the tests](https://github.com/Sn0wAlice/nativeclick#running-the-tests)
- [Changelog](https://github.com/Sn0wAlice/nativeclick/blob/master/CHANGELOG.md)

---

This wiki is generated from the [`wiki/`](https://github.com/Sn0wAlice/nativeclick/tree/master/wiki) folder of the repository. Edit the files there: changes made in the wiki web UI are overwritten on the next sync.
