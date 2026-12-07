#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

/// Errors returned by the Trino query federation client.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum TrinoError {
    #[error("invalid coordinator URL '{0}': must start with http:// or https://")]
    InvalidCoordinatorUrl(String),

    #[error("user name cannot be empty")]
    EmptyUser,

    #[error("query SQL cannot be empty")]
    EmptySql,

    #[error("query timeout must be greater than 0 seconds")]
    InvalidTimeout,

    #[error("catalog '{0}' is not registered")]
    UnknownCatalog(String),

    #[error("invalid qualified table name '{0}': expected catalog.schema.table")]
    InvalidTableReference(String),
}

/// Supported Trino connector types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConnectorKind {
    Hive,
    Iceberg,
    Postgres,
    Kafka,
    Memory,
}

/// Catalog registration metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSource {
    pub name: String,
    pub connector: ConnectorKind,
    pub properties: BTreeMap<String, String>,
}

/// Trino coordinator connection configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrinoConfig {
    pub coordinator_url: String,
    pub default_catalog: String,
    pub default_schema: String,
    pub user: String,
    pub source: String,
    pub query_timeout_secs: u64,
}

impl Default for TrinoConfig {
    fn default() -> Self {
        Self {
            coordinator_url: "https://trino.internal:8443".to_string(),
            default_catalog: "iceberg".to_string(),
            default_schema: "analytics".to_string(),
            user: "sigmaos".to_string(),
            source: "sigmaos-trino-client".to_string(),
            query_timeout_secs: 300,
        }
    }
}

/// Execution state of a Trino query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum QueryState {
    Queued,
    Planning,
    Running,
    Finished,
    Failed,
}

/// Execution statistics reported by the coordinator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryStats {
    pub state: QueryState,
    pub queued_time_ms: u64,
    pub elapsed_time_ms: u64,
    pub processed_rows: u64,
    pub processed_bytes: u64,
}

/// A federated SQL query request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederatedQuery {
    pub sql: String,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub session_properties: BTreeMap<String, String>,
}

/// Parsed three-part Trino table reference (`catalog.schema.table`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QualifiedTable {
    pub catalog: String,
    pub schema: String,
    pub table: String,
}

impl QualifiedTable {
    pub fn parse(reference: &str) -> Result<Self, TrinoError> {
        let parts: Vec<&str> = reference.split('.').collect();
        if parts.len() != 3 || parts.iter().any(|p| p.trim().is_empty()) {
            return Err(TrinoError::InvalidTableReference(reference.to_string()));
        }
        Ok(Self {
            catalog: parts[0].to_string(),
            schema: parts[1].to_string(),
            table: parts[2].to_string(),
        })
    }
}

/// Trino query federation client.
#[derive(Debug, Clone)]
pub struct TrinoClient {
    config: TrinoConfig,
    catalogs: BTreeMap<String, CatalogSource>,
}

impl TrinoClient {
    /// Creates a new validated `TrinoClient`.
    pub fn new(config: TrinoConfig) -> Result<Self, TrinoError> {
        if !(config.coordinator_url.starts_with("http://")
            || config.coordinator_url.starts_with("https://"))
        {
            return Err(TrinoError::InvalidCoordinatorUrl(config.coordinator_url));
        }
        if config.user.trim().is_empty() {
            return Err(TrinoError::EmptyUser);
        }
        if config.query_timeout_secs == 0 {
            return Err(TrinoError::InvalidTimeout);
        }
        Ok(Self {
            config,
            catalogs: BTreeMap::new(),
        })
    }

    pub fn register_catalog(&mut self, source: CatalogSource) {
        self.catalogs.insert(source.name.clone(), source);
    }

    /// Returns the Trino `/v1/statement` endpoint URL.
    pub fn statement_url(&self) -> String {
        format!(
            "{}/v1/statement",
            self.config.coordinator_url.trim_end_matches('/')
        )
    }

    /// Builds Trino protocol HTTP headers for a federated query.
    pub fn build_headers(
        &self,
        query: &FederatedQuery,
    ) -> Result<Vec<(String, String)>, TrinoError> {
        if query.sql.trim().is_empty() {
            return Err(TrinoError::EmptySql);
        }
        let catalog = query
            .catalog
            .as_deref()
            .unwrap_or(&self.config.default_catalog);
        let schema = query
            .schema
            .as_deref()
            .unwrap_or(&self.config.default_schema);

        if !self.catalogs.is_empty() && !self.catalogs.contains_key(catalog) {
            return Err(TrinoError::UnknownCatalog(catalog.to_string()));
        }

        let mut headers = vec![
            ("X-Trino-User".to_string(), self.config.user.clone()),
            ("X-Trino-Catalog".to_string(), catalog.to_string()),
            ("X-Trino-Schema".to_string(), schema.to_string()),
            ("X-Trino-Source".to_string(), self.config.source.clone()),
        ];

        for (k, v) in &query.session_properties {
            headers.push(("X-Trino-Session".to_string(), format!("{}={}", k, v)));
        }

        Ok(headers)
    }

    /// Validates that a `catalog.schema.table` reference targets a registered catalog.
    pub fn validate_table_ref(&self, reference: &str) -> Result<QualifiedTable, TrinoError> {
        let parsed = QualifiedTable::parse(reference)?;
        if !self.catalogs.contains_key(&parsed.catalog) {
            return Err(TrinoError::UnknownCatalog(parsed.catalog));
        }
        Ok(parsed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statement_url_and_headers_aaa() {
        // Arrange
        let cfg = TrinoConfig {
            coordinator_url: "https://trino.sigma.local:8443/".to_string(),
            ..Default::default()
        };
        let client = TrinoClient::new(cfg).expect("valid client");
        let mut session = BTreeMap::new();
        session.insert("query_max_memory".to_string(), "4GB".to_string());
        let query = FederatedQuery {
            sql: "SELECT count(*) FROM events".to_string(),
            catalog: Some("hive".to_string()),
            schema: None,
            session_properties: session,
        };

        // Act
        let url = client.statement_url();
        let headers = client.build_headers(&query).expect("build headers");

        // Assert
        assert_eq!(url, "https://trino.sigma.local:8443/v1/statement");
        assert!(headers.contains(&("X-Trino-Catalog".to_string(), "hive".to_string())));
        assert!(headers.contains(&("X-Trino-Schema".to_string(), "analytics".to_string())));
        assert!(headers.contains(&(
            "X-Trino-Session".to_string(),
            "query_max_memory=4GB".to_string()
        )));
    }

    #[test]
    fn test_invalid_coordinator_url_rejected_aaa() {
        // Arrange
        let cfg = TrinoConfig {
            coordinator_url: "ftp://trino.local".to_string(),
            ..Default::default()
        };

        // Act
        let res = TrinoClient::new(cfg);

        // Assert
        assert!(matches!(res, Err(TrinoError::InvalidCoordinatorUrl(_))));
    }

    #[test]
    fn test_qualified_table_validation_aaa() {
        // Arrange
        let mut client = TrinoClient::new(TrinoConfig::default()).expect("valid client");
        client.register_catalog(CatalogSource {
            name: "iceberg".to_string(),
            connector: ConnectorKind::Iceberg,
            properties: BTreeMap::new(),
        });

        // Act
        let valid = client.validate_table_ref("iceberg.analytics.orders");
        let missing = client.validate_table_ref("postgres.public.users");

        // Assert
        assert_eq!(
            valid,
            Ok(QualifiedTable {
                catalog: "iceberg".to_string(),
                schema: "analytics".to_string(),
                table: "orders".to_string(),
            })
        );
        assert_eq!(
            missing,
            Err(TrinoError::UnknownCatalog("postgres".to_string()))
        );
    }

    #[test]
    fn test_empty_user_rejected() {
        // Arrange
        let cfg = TrinoConfig {
            user: "  ".to_string(),
            ..Default::default()
        };

        // Act
        let result = TrinoClient::new(cfg);

        // Assert
        assert!(matches!(result, Err(TrinoError::EmptyUser)));
    }

    #[test]
    fn test_invalid_timeout_rejected() {
        // Arrange
        let cfg = TrinoConfig {
            query_timeout_secs: 0,
            ..Default::default()
        };

        // Act
        let result = TrinoClient::new(cfg);

        // Assert
        assert!(matches!(result, Err(TrinoError::InvalidTimeout)));
    }

    #[test]
    fn test_empty_sql_rejected() {
        // Arrange
        let client = TrinoClient::new(TrinoConfig::default()).unwrap();
        let query = FederatedQuery {
            sql: "  ".to_string(),
            catalog: None,
            schema: None,
            session_properties: BTreeMap::new(),
        };

        // Act
        let result = client.build_headers(&query);

        // Assert
        assert_eq!(result, Err(TrinoError::EmptySql));
    }

    #[test]
    fn test_unknown_catalog_in_headers() {
        // Arrange
        let mut client = TrinoClient::new(TrinoConfig::default()).unwrap();
        client.register_catalog(CatalogSource {
            name: "iceberg".to_string(),
            connector: ConnectorKind::Iceberg,
            properties: BTreeMap::new(),
        });
        let query = FederatedQuery {
            sql: "SELECT 1".to_string(),
            catalog: Some("hive".to_string()),
            schema: None,
            session_properties: BTreeMap::new(),
        };

        // Act
        let result = client.build_headers(&query);

        // Assert
        assert_eq!(result, Err(TrinoError::UnknownCatalog("hive".to_string())));
    }

    #[test]
    fn test_qualified_table_parse_invalid() {
        // Arrange / Act / Assert
        assert!(QualifiedTable::parse("catalog.schema").is_err());
        assert!(QualifiedTable::parse("catalog.schema.table.extra").is_err());
        assert!(QualifiedTable::parse("catalog..table").is_err());
        assert!(QualifiedTable::parse("..").is_err());
    }

    #[test]
    fn test_qualified_table_parse_valid() {
        // Arrange / Act
        let result = QualifiedTable::parse("iceberg.analytics.orders").unwrap();

        // Assert
        assert_eq!(result.catalog, "iceberg");
        assert_eq!(result.schema, "analytics");
        assert_eq!(result.table, "orders");
    }

    #[test]
    fn test_connector_kinds() {
        // Arrange / Act / Assert
        assert_ne!(ConnectorKind::Hive, ConnectorKind::Iceberg);
        assert_ne!(ConnectorKind::Postgres, ConnectorKind::Kafka);
    }

    #[test]
    fn test_query_states() {
        // Arrange / Act / Assert
        assert_ne!(QueryState::Queued, QueryState::Running);
        assert_ne!(QueryState::Finished, QueryState::Failed);
    }

    #[test]
    fn test_default_config() {
        // Arrange / Act
        let cfg = TrinoConfig::default();

        // Assert
        assert_eq!(cfg.coordinator_url, "https://trino.internal:8443");
        assert_eq!(cfg.default_catalog, "iceberg");
        assert_eq!(cfg.query_timeout_secs, 300);
    }
}
