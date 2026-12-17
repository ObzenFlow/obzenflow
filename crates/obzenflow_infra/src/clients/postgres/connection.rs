// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::ConnectOptions as _;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;
use url::Url;

const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

/// A connection configuration error, found without opening a socket.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PostgresConfigError {
    #[error("PostgreSQL environment variable '{0}' is missing or is not valid Unicode")]
    MissingEnvironment(String),
    #[error("PostgreSQL connection options are invalid")]
    InvalidConnection,
    #[error("PostgreSQL URL transport mode conflicts with the explicit transport policy")]
    ConflictingTransport,
    #[error("PostgreSQL timeouts must be strictly positive")]
    InvalidTimeout,
}

/// The transport assurance an application states, whatever the URL says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PostgresTransport {
    /// Require certificate-chain and hostname verification.
    VerifiedTls,
    /// Plaintext, because another boundary, such as loopback, a Unix socket, a
    /// sidecar or a tunnel, protects the connection.
    ExternallyProtectedPlaintext,
}

impl PostgresTransport {
    fn ssl_mode(self) -> PgSslMode {
        match self {
            Self::VerifiedTls => PgSslMode::VerifyFull,
            Self::ExternallyProtectedPlaintext => PgSslMode::Disable,
        }
    }

    fn agrees_with(self, mode: PgSslMode) -> bool {
        matches!(
            (self, mode),
            (Self::VerifiedTls, PgSslMode::VerifyFull)
                | (Self::ExternallyProtectedPlaintext, PgSslMode::Disable)
        )
    }
}

/// Parsed connection options whose formatting never shows the URL or password.
#[derive(Clone)]
pub struct PostgresConnection {
    pub(super) options: Box<PgConnectOptions>,
    transport: PostgresTransport,
    pub(super) acquire_timeout: Duration,
    pub(super) operation_timeout: Duration,
}

impl PostgresConnection {
    /// Read a PostgreSQL URL from the environment variable `name`.
    pub fn from_env(
        name: impl AsRef<str>,
        transport: PostgresTransport,
    ) -> Result<Self, PostgresConfigError> {
        let name = name.as_ref();
        let value = std::env::var(name)
            .map_err(|_| PostgresConfigError::MissingEnvironment(name.to_string()))?;
        Self::from_url(&value, transport)
    }

    /// Parse a PostgreSQL URL without DNS, authentication or socket I/O. The
    /// transport policy overrides the URL's SSL mode, and a URL that
    /// contradicts it is refused.
    pub fn from_url(url: &str, transport: PostgresTransport) -> Result<Self, PostgresConfigError> {
        preflight_url(url, transport)?;
        let options =
            PgConnectOptions::from_str(url).map_err(|_| PostgresConfigError::InvalidConnection)?;
        Ok(Self {
            options: Box::new(
                options
                    .ssl_mode(transport.ssl_mode())
                    .disable_statement_logging(),
            ),
            transport,
            acquire_timeout: DEFAULT_ACQUIRE_TIMEOUT,
            operation_timeout: DEFAULT_OPERATION_TIMEOUT,
        })
    }

    /// How long a statement waits for its connection.
    pub fn with_acquire_timeout(mut self, acquire_timeout: Duration) -> Self {
        self.acquire_timeout = acquire_timeout;
        self
    }

    /// How long one statement may run once it has its connection.
    pub fn with_operation_timeout(mut self, operation_timeout: Duration) -> Self {
        self.operation_timeout = operation_timeout;
        self
    }

    /// `PostgresConnection::table_address` returns the address of the table `schema.table` on the
    /// server and the database of this connection. For a connection through a Unix socket, the
    /// host is the path of the socket file. When the URL and `PGDATABASE` hold no database name,
    /// PostgreSQL connects to the database that has the name of the user. The address then holds
    /// that name. The address holds no password.
    pub fn table_address(
        &self,
        schema: impl Into<String>,
        table: impl Into<String>,
    ) -> obzenflow_runtime::systems::SystemAddress {
        let port = self.options.get_port();
        let host = self.options.get_host();
        let socket = self
            .options
            .get_socket()
            .map(PathBuf::as_path)
            .or_else(|| host.starts_with('/').then_some(Path::new(host)));
        let host = match socket {
            Some(directory) => directory
                .join(format!(".s.PGSQL.{port}"))
                .display()
                .to_string(),
            None => host
                .parse::<IpAddr>()
                .map(|ip| SocketAddr::new(ip, port).to_string())
                .unwrap_or_else(|_| format!("{host}:{port}")),
        };
        obzenflow_runtime::systems::SystemAddress::Database {
            host,
            database: self
                .options
                .get_database()
                .unwrap_or(self.options.get_username())
                .to_string(),
            schema: schema.into(),
            table: table.into(),
        }
    }
}

impl fmt::Debug for PostgresConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresConnection")
            .field("transport", &self.transport)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("operation_timeout", &self.operation_timeout)
            .finish()
    }
}

fn preflight_url(url: &str, transport: PostgresTransport) -> Result<(), PostgresConfigError> {
    let parsed = Url::parse(url).map_err(|_| PostgresConfigError::InvalidConnection)?;
    if !matches!(parsed.scheme(), "postgres" | "postgresql") {
        return Err(PostgresConfigError::InvalidConnection);
    }
    for (key, value) in parsed.query_pairs() {
        let supported = matches!(
            key.as_ref(),
            "sslmode"
                | "ssl-mode"
                | "sslrootcert"
                | "ssl-root-cert"
                | "ssl-ca"
                | "sslcert"
                | "ssl-cert"
                | "sslkey"
                | "ssl-key"
                | "statement-cache-capacity"
                | "host"
                | "hostaddr"
                | "port"
                | "dbname"
                | "user"
                | "password"
                | "application_name"
                | "options"
        ) || (key.starts_with("options[") && key.ends_with(']'));
        if !supported {
            return Err(PostgresConfigError::InvalidConnection);
        }
        if matches!(key.as_ref(), "sslmode" | "ssl-mode") {
            let mode = PgSslMode::from_str(value.as_ref())
                .map_err(|_| PostgresConfigError::InvalidConnection)?;
            if !transport.agrees_with(mode) {
                return Err(PostgresConfigError::ConflictingTransport);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_contradicting_transport_refused() {
        assert_eq!(
            PostgresConnection::from_url(
                "postgres://user@localhost/db?sslmode=disable",
                PostgresTransport::VerifiedTls,
            )
            .unwrap_err(),
            PostgresConfigError::ConflictingTransport
        );
    }

    #[test]
    fn unsupported_url_option_refused() {
        assert_eq!(
            PostgresConnection::from_url(
                "postgres://user@localhost/db?unknown=1",
                PostgresTransport::ExternallyProtectedPlaintext,
            )
            .unwrap_err(),
            PostgresConfigError::InvalidConnection
        );
    }

    #[test]
    fn connection_debug_omits_password() {
        let connection = PostgresConnection::from_url(
            "postgres://user:sentinel@localhost/db",
            PostgresTransport::ExternallyProtectedPlaintext,
        )
        .unwrap();
        assert!(!format!("{connection:?}").contains("sentinel"));
    }

    #[test]
    fn table_address_without_database_returns_user() {
        let connection = PostgresConnection::from_url(
            "postgres://reports:sentinel@localhost:6543",
            PostgresTransport::ExternallyProtectedPlaintext,
        )
        .unwrap();
        let database = std::env::var("PGDATABASE").unwrap_or_else(|_| "reports".into());
        assert_eq!(
            connection.table_address("public", "digests"),
            obzenflow_runtime::systems::SystemAddress::Database {
                host: "localhost:6543".into(),
                database,
                schema: "public".into(),
                table: "digests".into(),
            }
        );
    }

    #[test]
    fn table_address_socket_returns_socket_path() {
        let connection = PostgresConnection::from_url(
            "postgres://reports@%2Fvar%2Frun%2Fpostgresql:6543/ledger",
            PostgresTransport::ExternallyProtectedPlaintext,
        )
        .unwrap();
        assert_eq!(
            connection.table_address("public", "digests"),
            obzenflow_runtime::systems::SystemAddress::Database {
                host: "/var/run/postgresql/.s.PGSQL.6543".into(),
                database: "ledger".into(),
                schema: "public".into(),
                table: "digests".into(),
            }
        );
    }

    #[test]
    fn table_address_ipv6_host_returns_brackets() {
        let connection = PostgresConnection::from_url(
            "postgres://reports@localhost:6543/ledger?hostaddr=::1",
            PostgresTransport::ExternallyProtectedPlaintext,
        )
        .unwrap();
        assert_eq!(
            connection.table_address("public", "digests"),
            obzenflow_runtime::systems::SystemAddress::Database {
                host: "[::1]:6543".into(),
                database: "ledger".into(),
                schema: "public".into(),
                table: "digests".into(),
            }
        );
    }
}
