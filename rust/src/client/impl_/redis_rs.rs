//! redis-rs driver using the published `redis` crate with an `r2d2` connection
//! pool.
//!
//! Unlike GLIDE (which multiplexes over one socket), a sync `redis::Connection`
//! is single-threaded, so concurrent `pipeline_depth` workers each need their
//! own connection. This driver therefore holds an `r2d2::Pool` sized to
//! `pipeline_depth`: `sockets_per_client == pipeline_depth`, and `prime` opens
//! those sockets before the timed workload. This is the same model the Python
//! `redis-py` and Node `ioredis` drivers use.
//!
//! There is no way to give a sync redis-rs connection real in-flight depth on a
//! single socket, so a pool is the honest representation of `pipeline_depth`.
//!
//! Protocol note: the published `redis` 0.25 crate speaks RESP2 only — its
//! `RedisConnectionInfo` has no protocol field and it sends no `HELLO 3`. The
//! metadata therefore reports `resp_protocol: 2` (honest about what is on the
//! wire), in contrast to GLIDE's negotiated RESP3.

use std::time::{Duration, Instant};

use redis::cluster::ClusterClient;
use redis::{Commands, ConnectionInfo, ConnectionLike, IntoConnectionInfo};

use crate::client::{BenchmarkClient, TimedResult};
use crate::config::DriverConfig;

enum Pool {
    Standalone(r2d2::Pool<TimeoutManager>),
    // One pooled ClusterConnection per in-flight slot (each holds a socket per node).
    Cluster(r2d2::Pool<ClusterClient>),
}

/// Run `f` on a checked-out pooled connection of either kind.
macro_rules! with_conn {
    ($pool:expr, |$c:ident| $body:expr) => {
        match $pool {
            Some(Pool::Standalone(p)) => match p.get() {
                Ok(mut $c) => $body,
                Err(_) => Err(()),
            },
            Some(Pool::Cluster(p)) => match p.get() {
                Ok(mut $c) => $body,
                Err(_) => Err(()),
            },
            None => Err(()),
        }
    };
}

/// A pooled `redis::Connection` that remembers whether a command on it failed.
///
/// A sync redis connection is stateful: if a command errors mid-flight (most
/// importantly a read timeout against a stalled server), the server's reply may
/// still be in transit. Returning such a socket to the pool unchanged would let
/// the next checkout read that stale reply as its own response — undercounting
/// errors and shifting latencies for the rest of the phase. We flag the
/// connection on any error and report it via `ManageConnection::has_broken`, so
/// r2d2 discards it and opens a fresh one.
///
/// `ConnectionLike` is implemented by delegating to the inner connection and
/// setting the flag whenever a request returns `Err`, so every command path
/// (`get`/`set`/`PING`) poisons automatically without per-call bookkeeping.
struct ManagedConn {
    inner: redis::Connection,
    broken: bool,
}

impl ConnectionLike for ManagedConn {
    fn req_packed_command(&mut self, cmd: &[u8]) -> redis::RedisResult<redis::Value> {
        let r = self.inner.req_packed_command(cmd);
        if r.is_err() {
            self.broken = true;
        }
        r
    }

    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> redis::RedisResult<Vec<redis::Value>> {
        let r = self.inner.req_packed_commands(cmd, offset, count);
        if r.is_err() {
            self.broken = true;
        }
        r
    }

    fn get_db(&self) -> i64 {
        self.inner.get_db()
    }

    fn check_connection(&mut self) -> bool {
        self.inner.check_connection()
    }

    fn is_open(&self) -> bool {
        self.inner.is_open()
    }
}

/// An r2d2 connection manager that opens plain `redis::Connection`s and applies
/// a fixed read/write timeout to each one. r2d2's own `connection_timeout` only
/// bounds `pool.get()`; it does nothing for a command that stalls mid-flight.
/// Setting the socket read/write timeout is what actually bounds a command, so
/// a paused server surfaces as a timed-out error rather than an unbounded wait
/// recorded as a success.
#[derive(Clone)]
struct TimeoutManager {
    info: ConnectionInfo,
    op_timeout: Option<Duration>,
}

impl r2d2::ManageConnection for TimeoutManager {
    type Connection = ManagedConn;
    type Error = redis::RedisError;

    fn connect(&self) -> Result<ManagedConn, redis::RedisError> {
        let client = redis::Client::open(self.info.clone())?;
        let conn = match self.op_timeout {
            Some(t) => client.get_connection_with_timeout(t)?,
            None => client.get_connection()?,
        };
        // Bound every subsequent command (not just connect) on the socket.
        if let Some(t) = self.op_timeout {
            conn.set_read_timeout(Some(t))?;
            conn.set_write_timeout(Some(t))?;
        }
        Ok(ManagedConn {
            inner: conn,
            broken: false,
        })
    }

    fn is_valid(&self, conn: &mut ManagedConn) -> Result<(), redis::RedisError> {
        redis::cmd("PING").query::<()>(conn)
    }

    fn has_broken(&self, conn: &mut ManagedConn) -> bool {
        // Discard any connection that saw a command error (e.g. a read timeout):
        // its socket may still hold a pending reply that would be mis-read by the
        // next checkout.
        conn.broken
    }
}

pub struct RedisRsClient {
    pool: Option<Pool>,
    max_in_flight: u32,
    tls_enabled: bool,
}

impl RedisRsClient {
    pub fn new() -> Self {
        RedisRsClient {
            pool: None,
            max_in_flight: 1,
            tls_enabled: false,
        }
    }

    fn measure<F>(f: F) -> TimedResult
    where
        F: FnOnce() -> Result<(), ()>,
    {
        let start = Instant::now();
        let outcome = f();
        let mut micros = start.elapsed().as_micros() as u64;
        if micros < 1 {
            micros = 1;
        }
        match outcome {
            Ok(()) => TimedResult::ok(micros),
            Err(()) => TimedResult::err(micros),
        }
    }
}

impl Default for RedisRsClient {
    fn default() -> Self {
        Self::new()
    }
}

impl BenchmarkClient for RedisRsClient {
    fn connect(&mut self, host: &str, port: u16, config: &DriverConfig) -> Result<(), String> {
        self.tls_enabled = config.tls_enabled();
        let scheme = if self.tls_enabled { "rediss" } else { "redis" };
        let mut info: ConnectionInfo = format!("{scheme}://{host}:{port}/")
            .into_connection_info()
            .map_err(|e| format!("redis-rs connection info: {e}"))?;
        if let Some((u, p)) = config.auth_credentials() {
            let mut rs = info.redis_settings().clone();
            if let Some(u) = u {
                rs = rs.set_username(u);
            }
            if let Some(p) = p {
                rs = rs.set_password(p);
            }
            info = info.set_redis_settings(rs);
        }

        let op_timeout = config
            .command_timeout_ms
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis);
        let max = self.max_in_flight.max(1);
        fn builder<M: r2d2::ManageConnection>(max: u32, t: Option<Duration>) -> r2d2::Builder<M> {
            let b = r2d2::Pool::builder().max_size(max).min_idle(Some(0)).test_on_check_out(false);
            match t {
                Some(t) => b.connection_timeout(t),
                None => b,
            }
        }
        self.pool = Some(if config.is_cluster() {
            let mut cb = redis::cluster::ClusterClientBuilder::new(vec![info]);
            if let Some(t) = op_timeout {
                cb = cb.connection_timeout(t).response_timeout(t);
            }
            let client = cb.build().map_err(|e| format!("redis-rs cluster client: {e}"))?;
            Pool::Cluster(builder(max, op_timeout).build_unchecked(client))
        } else {
            Pool::Standalone(builder(max, op_timeout).build_unchecked(TimeoutManager { info, op_timeout }))
        });
        Ok(())
    }

    fn get(&self, key: &str) -> TimedResult {
        Self::measure(|| {
            with_conn!(&self.pool, |conn| conn
                .get::<_, Option<String>>(key)
                .map(|_| ())
                .map_err(|_| ()))
        })
    }

    fn set(&self, key: &str, value: &[u8]) -> TimedResult {
        Self::measure(|| with_conn!(&self.pool, |conn| conn.set::<_, _, ()>(key, value).map_err(|_| ())))
    }

    fn mget(&self, keys: &[String]) -> TimedResult {
        Self::measure(|| {
            with_conn!(&self.pool, |conn| conn
                .mget::<_, redis::Value>(keys)
                .map(|_| ())
                .map_err(|_| ()))
        })
    }

    fn mset(&self, keys: &[String], value: &[u8]) -> TimedResult {
        let items: Vec<(&str, &[u8])> = keys.iter().map(|k| (k.as_str(), value)).collect();
        Self::measure(|| with_conn!(&self.pool, |conn| conn.mset::<_, _, ()>(&items).map_err(|_| ())))
    }

    fn ping(&self) -> TimedResult {
        Self::measure(|| {
            with_conn!(&self.pool, |conn| redis::cmd("PING")
                .query::<String>(&mut *conn)
                .map(|_| ())
                .map_err(|_| ()))
        })
    }

    fn close(&mut self) {
        // r2d2 closes idle connections when the pool is dropped.
        self.pool = None;
    }

    fn set_max_in_flight(&mut self, depth: u32) {
        self.max_in_flight = depth.max(1);
    }

    fn prime(&mut self) -> Result<(), String> {
        // Pre-open the pool's sockets so the timed workload does not pay for
        // connection establishment. Checking out `max_size` connections at once
        // forces the pool to create them, then they return on drop.
        match &self.pool {
            Some(Pool::Standalone(pool)) => {
                let mut held = Vec::new();
                for _ in 0..self.max_in_flight {
                    held.push(pool.get().map_err(|e| format!("redis-rs prime: {e}"))?);
                }
            }
            Some(Pool::Cluster(pool)) => {
                let mut held = Vec::new();
                for _ in 0..self.max_in_flight {
                    held.push(pool.get().map_err(|e| format!("redis-rs prime: {e}"))?);
                }
            }
            None => {}
        }
        Ok(())
    }

    fn sockets_per_client(&self) -> u32 {
        // A pooling driver holds one socket per in-flight slot.
        self.max_in_flight
    }

    fn driver_version(&self) -> String {
        // The redis crate does not expose its version at runtime; this is the Cargo.toml pin.
        "1.8.3".to_string()
    }

    fn driver_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        // redis 0.25 speaks RESP2 only (no HELLO 3). Report that honestly so the
        // GLIDE (RESP3) vs redis-rs (RESP2) comparison is not mislabeled.
        m.insert("resp_protocol".to_string(), 2.into());
        m.insert("response_parser".to_string(), "redis-rs".into());
        m.insert("retries".to_string(), 0.into());
        m.insert("tls".to_string(), self.tls_enabled.into());
        m.insert(
            "pipelining".to_string(),
            "connection pool (1 socket per in-flight slot)".into(),
        );
        m
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::parse_driver_config_str;

    // Building the pool must not parse credentials through a URL. A password with
    // URL-reserved characters (`#`, `%`, `@`) that would break or be mangled by a
    // redis:// URL must be accepted verbatim. The pool creates connections
    // lazily and test_on_check_out is off, so connect() opens no socket and this
    // runs without a server.
    #[test]
    fn connect_accepts_url_reserved_password_chars() {
        let cfg = parse_driver_config_str(
            r#"{"schema_version":"1.0","driver_id":"redis-rs","mode":"standalone","auth":{"username":"u","password":"ab#cd%41@x"}}"#,
        )
        .unwrap();
        let mut client = RedisRsClient::new();
        client.set_max_in_flight(2);
        // Localhost:1 has no listener, but connect() only builds the (lazy) pool;
        // it must not fail parsing the password.
        client
            .connect("127.0.0.1", 1, &cfg)
            .expect("connect built the pool with a reserved-char password");
    }

    #[test]
    fn cluster_mode_builds_cluster_pool() {
        let cfg = parse_driver_config_str(
            r#"{"schema_version":"1.0","driver_id":"redis-rs","mode":"cluster"}"#,
        )
        .unwrap();
        let mut client = RedisRsClient::new();
        client.connect("127.0.0.1", 1, &cfg).expect("cluster pool built lazily");
        assert!(matches!(client.pool, Some(Pool::Cluster(_))));
    }

    #[test]
    fn metadata_reports_resp2_and_tls_flag() {
        let cfg = parse_driver_config_str(
            r#"{"schema_version":"1.0","driver_id":"redis-rs","mode":"standalone"}"#,
        )
        .unwrap();
        let mut client = RedisRsClient::new();
        client.connect("127.0.0.1", 1, &cfg).unwrap();
        let d = client.driver_details();
        assert_eq!(d["resp_protocol"], 2);
        assert_eq!(d["tls"], false);
    }

    fn live_server() -> Option<(String, u16)> {
        let host = std::env::var("VALKEY_HOST").ok()?;
        let port = std::env::var("VALKEY_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(6379);
        Some((host, port))
    }

    // A command that times out leaves its reply pending on the socket; reusing
    // that connection makes the NEXT command read the stale reply. This drives
    // the production TimeoutManager/ManagedConn through a size-1 r2d2 pool (so a
    // reused connection is the SAME socket) and asserts the actual returned
    // value: after a timed-out `GET k0`, a `GET k1` must return k1's value, not
    // k0's stale reply. Reverting has_broken to `false` makes this fail.
    #[test]
    #[ignore = "requires a live Valkey server (VALKEY_HOST)"]
    fn timed_out_connection_is_discarded_not_reused_with_stale_reply() {
        let (host, port) = match live_server() {
            Some(v) => v,
            None => return,
        };

        // Seed two distinct keys via a control connection.
        let client = redis::Client::open(format!("redis://{host}:{port}/")).unwrap();
        let mut ctrl = client.get_connection().unwrap();
        let _: () = redis::cmd("SET")
            .arg("stale:k0")
            .arg("VALUE_K0")
            .query(&mut ctrl)
            .unwrap();
        let _: () = redis::cmd("SET")
            .arg("stale:k1")
            .arg("VALUE_K1")
            .query(&mut ctrl)
            .unwrap();

        // Size-1 pool with a 300ms command timeout, built the same way connect()
        // builds it. Prime the single socket.
        let manager = TimeoutManager {
            info: ConnectionInfo {
                addr: ConnectionAddr::Tcp(host.clone(), port),
                redis: RedisConnectionInfo {
                    db: 0,
                    username: None,
                    password: None,
                },
            },
            op_timeout: Some(Duration::from_millis(300)),
        };
        let pool: Pool = r2d2::Pool::builder()
            .max_size(1)
            .min_idle(Some(0))
            .test_on_check_out(false)
            .connection_timeout(Duration::from_millis(300))
            .build_unchecked(manager);
        {
            let mut conn = pool.get().unwrap();
            let v: String = redis::cmd("GET").arg("stale:k0").query(&mut *conn).unwrap();
            assert_eq!(v, "VALUE_K0");
        }

        // Pause ALL for 2s so the next GET times out at 300ms, poisoning the one
        // pooled socket.
        let _: () = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(2000)
            .arg("ALL")
            .query(&mut ctrl)
            .unwrap();
        {
            let mut conn = pool.get().unwrap();
            let r: redis::RedisResult<String> = redis::cmd("GET").arg("stale:k0").query(&mut *conn);
            assert!(r.is_err(), "GET during full pause should have timed out");
            // Dropping `conn` returns it to the pool; has_broken must evict it.
        }

        // After the pause lifts, a GET of the OTHER key must return k1's value.
        // If the poisoned socket were reused, this would instead read k0's late
        // reply ("VALUE_K0") or hit a protocol desync error.
        std::thread::sleep(Duration::from_millis(2200));
        let mut conn = pool.get().unwrap();
        let got: String = redis::cmd("GET").arg("stale:k1").query(&mut *conn).unwrap();
        assert_eq!(
            got, "VALUE_K1",
            "reused a timed-out connection and read a stale reply"
        );
    }
}
