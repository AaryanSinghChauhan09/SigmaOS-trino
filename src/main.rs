use sigmaos_trino::{FederatedQuery, TrinoClient, TrinoConfig};
use std::collections::BTreeMap;
use std::env;
use std::process;

fn main() {
    let args: Vec<String> = env::args().collect();
    let cmd = args.get(1).map(String::as_str).unwrap_or("help");

    let client = TrinoClient::new(TrinoConfig::default()).unwrap_or_else(|e| {
        eprintln!("Error: {}", e);
        process::exit(1);
    });

    match cmd {
        "endpoint" => {
            println!("{}", client.statement_url());
        }
        "headers" => {
            let sql = args
                .get(2)
                .cloned()
                .unwrap_or_else(|| "SELECT 1".to_string());
            let query = FederatedQuery {
                sql,
                catalog: None,
                schema: None,
                session_properties: BTreeMap::new(),
            };
            match client.build_headers(&query) {
                Ok(headers) => {
                    for (k, v) in headers {
                        println!("{}: {}", k, v);
                    }
                }
                Err(e) => {
                    eprintln!("Error: {}", e);
                    process::exit(1);
                }
            }
        }
        _ => {
            println!("sigmaos-trino - Trino Query Federation Client");
            println!("Usage:");
            println!("  sigmaos-trino endpoint");
            println!("  sigmaos-trino headers [sql]");
        }
    }
}
