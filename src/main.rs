//! sigmaos-trino — SigmaOS Trino federation client CLI
#![forbid(unsafe_code)]
//! Backed by `sigmaos_trino::{TrinoClient, TrinoConfig, CatalogSource}`.
//! Config + catalogs persist as JSON under `$XDG_CONFIG_HOME/sigmaos/trino.json`.

use serde::{Deserialize, Serialize};
use sigmaos_trino::{CatalogSource, ConnectorKind, FederatedQuery, TrinoClient, TrinoConfig};
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::exit;

#[derive(Serialize, Deserialize, Default)]
struct State {
    config: Option<TrinoConfig>,
    catalogs: Vec<CatalogSource>,
}

fn state_path() -> PathBuf {
    let base = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let mut p = env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("/tmp"));
            p.push(".config");
            p
        });
    base.join("sigmaos/trino.json")
}

fn load() -> State {
    fs::read_to_string(state_path())
        .ok()
        .and_then(|t| serde_json::from_str::<State>(&t).ok())
        .unwrap_or_default()
}

fn save(s: &State) -> Result<(), String> {
    let path = state_path();
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    }
    let text = serde_json::to_string_pretty(s).map_err(|e| e.to_string())?;
    fs::write(&path, text).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

fn client(s: &State) -> Result<TrinoClient, String> {
    let config = s.config.clone().ok_or_else(|| {
        "no config — run 'sigmaos-trino config set <coordinator-url> <user>' first".to_string()
    })?;
    let mut c = TrinoClient::new(config).map_err(|e| e.to_string())?;
    for cat in &s.catalogs {
        c.register_catalog(cat.clone());
    }
    Ok(c)
}

fn parse_connector(s: &str) -> Result<ConnectorKind, String> {
    match s.to_lowercase().as_str() {
        "hive" => Ok(ConnectorKind::Hive),
        "iceberg" => Ok(ConnectorKind::Iceberg),
        "postgres" | "postgresql" => Ok(ConnectorKind::Postgres),
        "kafka" => Ok(ConnectorKind::Kafka),
        "memory" => Ok(ConnectorKind::Memory),
        other => Err(format!("invalid connector '{other}'")),
    }
}

fn usage() -> ! {
    eprintln!("usage: sigmaos-trino <command> [args]");
    eprintln!("commands:");
    eprintln!("  config set <coordinator-url> <user> [catalog] [schema] [source] [timeout-secs]");
    eprintln!("  config show");
    eprintln!("  catalog add <name> <connector> [key=value...]");
    eprintln!("  catalogs");
    eprintln!("  url                                  statement endpoint URL");
    eprintln!("  headers \"<sql>\" [catalog] [schema]    build protocol headers for a query");
    eprintln!("  validate <catalog.schema.table>      validate a table reference");
    exit(2);
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.len() < 2 {
        usage();
    }
    let mut state = load();
    let result: Result<(), String> = (|| {
        match (args[0].as_str(), args[1].as_str()) {
            ("config", "set") => {
                if args.len() < 4 {
                    return Err("usage: sigmaos-trino config set <coordinator-url> <user> [catalog] [schema] [source] [timeout-secs]".into());
                }
                let mut cfg = TrinoConfig::default();
                cfg.coordinator_url = args[2].clone();
                cfg.user = args[3].clone();
                if let Some(v) = args.get(4) {
                    cfg.default_catalog = v.clone();
                }
                if let Some(v) = args.get(5) {
                    cfg.default_schema = v.clone();
                }
                if let Some(v) = args.get(6) {
                    cfg.source = v.clone();
                }
                if let Some(v) = args.get(7) {
                    cfg.query_timeout_secs =
                        v.parse().map_err(|_| "invalid timeout".to_string())?;
                }
                // validate via client construction
                let mut probe = TrinoClient::new(cfg.clone()).map_err(|e| e.to_string())?;
                for cat in &state.catalogs {
                    probe.register_catalog(cat.clone());
                }
                drop(probe);
                state.config = Some(cfg);
                save(&state)?;
                println!("config saved");
            }
            ("config", "show") => match &state.config {
                Some(c) => {
                    println!("coordinator: {}", c.coordinator_url);
                    println!("user: {}", c.user);
                    println!(
                        "default catalog/schema: {}/{}",
                        c.default_catalog, c.default_schema
                    );
                    println!("source: {}", c.source);
                    println!("timeout: {}s", c.query_timeout_secs);
                }
                None => println!("(no config)"),
            },
            ("catalog", "add") => {
                if args.len() < 4 {
                    return Err(
                        "usage: sigmaos-trino catalog add <name> <connector> [key=value...]".into(),
                    );
                }
                let mut props = BTreeMap::new();
                for kv in &args[4..] {
                    let (k, v) = kv
                        .split_once('=')
                        .ok_or_else(|| format!("invalid property '{kv}' (want key=value)"))?;
                    props.insert(k.to_string(), v.to_string());
                }
                let cat = CatalogSource {
                    name: args[2].clone(),
                    connector: parse_connector(&args[3])?,
                    properties: props,
                };
                state.catalogs.retain(|c| c.name != cat.name);
                state.catalogs.push(cat);
                save(&state)?;
                println!("catalog '{}' added", args[2]);
            }
            ("catalogs", _) => {
                for c in &state.catalogs {
                    println!(
                        "{} ({:?}) props={}",
                        c.name,
                        c.connector,
                        c.properties.len()
                    );
                }
                if state.catalogs.is_empty() {
                    println!("(no catalogs)");
                }
            }
            ("url", _) => println!("{}", client(&state)?.statement_url()),
            ("headers", _) => {
                if args.len() < 3 {
                    return Err("usage: sigmaos-trino headers <sql> [catalog] [schema]".into());
                }
                let c = client(&state)?;
                let q = FederatedQuery {
                    sql: args[2].clone(),
                    catalog: args.get(3).cloned(),
                    schema: args.get(4).cloned(),
                    session_properties: BTreeMap::new(),
                };
                for (k, v) in c.build_headers(&q).map_err(|e| e.to_string())? {
                    println!("{k}: {v}");
                }
            }
            ("validate", _) => {
                if args.len() != 3 {
                    return Err("usage: sigmaos-trino validate <catalog.schema.table>".into());
                }
                let t = client(&state)?
                    .validate_table_ref(&args[2])
                    .map_err(|e| e.to_string())?;
                println!("{}.{}/{}", t.catalog, t.schema, t.table);
            }
            (other, _) => return Err(format!("unknown command: {other}")),
        }
        Ok(())
    })();
    match result {
        Ok(()) => {}
        Err(e) => {
            eprintln!("sigmaos-trino: {e}");
            if e.starts_with("unknown command") {
                usage();
            }
            exit(1);
        }
    }
}
