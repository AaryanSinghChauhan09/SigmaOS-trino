# SigmaOS-trino

> Trino/Presto distributed SQL query federation client in Rust

Connects SigmaOS to Trino/Presto clusters: catalog/schema management,
credential headers, and query submission across federated datasources
(PostgreSQL, Hive, Iceberg, Kafka, memory catalogs).

## Details

- **Kind:** binary + library (`sigmaos-trino`)
- **Language:** Rust
- **Maturity:** implemented — see `COMPONENT.toml`
- **License:** GPL-3.0-or-later

## Build & Test

```sh
cargo build --release
cargo test
cargo clippy -- -D warnings
cargo fmt --check
```

## Usage

```sh
sigmaos-trino <show|set|add|validate> [catalog|schema] [url] [key=value]
sigmaos-trino catalogs / catalog / headers / config
sigmaos-trino --help
```

Manages connection profiles under a config dir; `validate` checks a
catalog endpoint before use.

## What's next

- Harden edge cases, extend differential tests against the reference behavior, and wire the component into the ISO image / dependent suites.
- Agent entry points: `AGENTS.md` (rules), `STATUS.md` (current state + fleet connections), `COMPONENT.toml` (contract), `wiki/` (full docs).

## See Also

- [SigmaOS-duckdb](https://github.com/AaryanSinghChauhan09/SigmaOS-duckdb) —
  embedded analytics counterpart
- [SigmaOS-postgresql](https://github.com/AaryanSinghChauhan09/SigmaOS-postgresql)
