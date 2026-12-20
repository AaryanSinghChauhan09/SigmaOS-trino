# SigmaOS-trino

Trino/Presto distributed SQL query federation client in Rust for SigmaOS.

## Features

- Coordinator endpoint validation and `/v1/statement` URL builder
- Trino protocol HTTP header construction (`X-Trino-User`, `X-Trino-Catalog`, `X-Trino-Schema`, `X-Trino-Session`)
- Multi-catalog federation registry and table reference parser (`catalog.schema.table`)
- Query state machine and execution statistics tracking

## Usage

```bash
cargo run -- endpoint
cargo test
```

## License

GPL-3.0-or-later

## See Also

Related SigmaOS **big-data** repositories:

- [SigmaOS-duckdb](https://github.com/AaryanSinghChauhan09/SigmaOS-duckdb) — DuckDB integration layer with query planner wrappers and embedded analytics in Rust
