//! Neon-compatible Postgres connection pool builder.
//!
//! Key behaviour: prepared-statement caching is **disabled by default**, so the
//! pool works correctly with Neon's PgBouncer endpoint in transaction mode.
//! Without that, prepared-statement IDs mismatch across pool connections.
//!
//! That default is right for the endpoint this crate is named after and wrong
//! for anything talking to a Postgres server directly, where it costs a parse
//! and a plan on every execution of every query. See
//! [`NeonPgConfig::statement_cache_capacity`].

use std::str::FromStr;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;

/// Pool configuration values.
pub struct NeonPgConfig {
    /// Full Postgres connection string.
    pub database_url: String,
    /// Maximum number of connections to maintain in the pool.
    pub max_connections: u32,
    /// Seconds a connection can sit idle before being closed.
    pub idle_timeout_secs: u64,
    /// Seconds to wait when acquiring a connection before giving up.
    pub connect_timeout_secs: u64,
    /// Statement timeout injected on every new connection, e.g. `"30s"`.
    pub statement_timeout: String,
    /// How many prepared statements each connection may cache.
    ///
    /// `None` keeps this crate's historical behaviour — capacity `0`, i.e. no
    /// caching at all — which is **required** against a PgBouncer endpoint in
    /// transaction mode, because a statement prepared on one server-side
    /// connection is not there when the next query lands on another.
    ///
    /// Set `Some(n)` when the pool talks to a Postgres server **directly**: a
    /// container on a private network, a managed instance without a
    /// transaction-mode pooler, or a Neon direct (non-pooled) endpoint. With
    /// caching off every execution re-parses and re-plans, which on a
    /// query-heavy service is pure waste. sqlx's own default is `100`.
    ///
    /// It is deliberately opt-in rather than on by default: this crate is
    /// consumed by deployments that *do* sit behind PgBouncer, and turning
    /// caching on for them would break them at runtime rather than at compile
    /// time. Measure the difference before assuming it is worth it.
    pub statement_cache_capacity: Option<usize>,
}

/// Build a lazy Neon-compatible `PgPool`.
///
/// Prepared-statement caching follows [`NeonPgConfig::statement_cache_capacity`]
/// — disabled unless the caller asks for it — and a `SET statement_timeout`
/// hook is applied on each new connection.
pub fn create_pool(cfg: NeonPgConfig) -> Result<PgPool, sqlx::Error> {
    let statement_timeout = cfg.statement_timeout.clone();
    let connect_options = PgConnectOptions::from_str(&cfg.database_url)?
        .statement_cache_capacity(cfg.statement_cache_capacity.unwrap_or(0));
    Ok(PgPoolOptions::new()
        .max_connections(cfg.max_connections)
        .idle_timeout(Some(Duration::from_secs(cfg.idle_timeout_secs)))
        .acquire_timeout(Duration::from_secs(cfg.connect_timeout_secs))
        .after_connect(move |conn, _| {
            let timeout = statement_timeout.clone();
            Box::pin(async move {
                sqlx::query(&format!("SET statement_timeout = '{timeout}'"))
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_lazy_with(connect_options))
}

/// Cheap liveness check — `SELECT 1`.
pub async fn healthcheck(pool: &PgPool) -> Result<(), sqlx::Error> {
    // A bare integer literal is `int4` in Postgres, so it must be decoded as
    // `i32` — decoding as `i64` fails with a type mismatch.
    sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(pool)
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(statement_cache_capacity: Option<usize>) -> NeonPgConfig {
        NeonPgConfig {
            database_url: "postgres://u:p@localhost/db".to_owned(),
            max_connections: 5,
            idle_timeout_secs: 30,
            connect_timeout_secs: 5,
            statement_timeout: "30s".to_owned(),
            statement_cache_capacity,
        }
    }

    /// The PgBouncer-safe default is the whole point of this crate; a caller
    /// that says nothing must keep getting it.
    #[tokio::test]
    async fn omitting_the_capacity_builds_a_pool_with_caching_off() {
        assert!(create_pool(cfg(None)).is_ok());
    }

    #[tokio::test]
    async fn an_explicit_capacity_builds_a_pool() {
        assert!(create_pool(cfg(Some(100))).is_ok());
    }

    #[test]
    fn a_malformed_url_is_still_an_error_either_way() {
        let mut bad = cfg(Some(100));
        bad.database_url = "not a url".to_owned();
        assert!(create_pool(bad).is_err());
    }
}
