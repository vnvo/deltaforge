//! TLS against a real PostgreSQL 17 that accepts TLS connections only
//! (`hostnossl ... reject`), with a test CA, a server certificate for
//! `localhost` and a client certificate for the role `certuser`
//! (`cert clientcert=verify-full`).

use std::path::PathBuf;
use std::time::Duration;

use gate_ownership::GateOwned;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair,
};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

struct Ca {
    cert: Certificate,
    key: KeyPair,
}

fn ca(name: &str) -> Ca {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(DnType::CommonName, name);
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    Ca { cert, key }
}

/// A certificate signed by `ca` for `names`, with common name `cn`:
/// `(cert pem, key pem)`.
fn leaf(ca: &Ca, names: &[&str], cn: &str) -> (String, String) {
    let mut params = CertificateParams::new(
        names.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
    )
    .unwrap();
    params.distinguished_name.push(DnType::CommonName, cn);
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
    (cert.pem(), key.serialize_pem())
}

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
    dir: PathBuf,
}

impl Server {
    fn file(&self, name: &str) -> String {
        self.dir.join(name).display().to_string()
    }

    fn dsn(&self, host: &str, user: &str, extra: &str) -> String {
        format!(
            "host={host} port={} user={user} password=pw dbname=postgres \
             connect_timeout=10 {extra}",
            self.port
        )
    }
}

const HBA: &str = "\
local all all trust
hostssl all certuser all cert clientcert=verify-full
hostssl all all all scram-sha-256
hostnossl all all all reject
";

const INIT: &str = "CREATE ROLE certuser LOGIN;";

async fn server() -> Server {
    let ca = ca("df test CA");
    let other = self::ca("another CA");
    let (srv_cert, srv_key) = leaf(&ca, &["localhost"], "localhost");
    let (cli_cert, cli_key) = leaf(&ca, &[], "certuser");
    let dir = std::env::temp_dir().join(format!(
        "pg-tls-e2e-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, body) in [
        ("ca.pem", ca.cert.pem()),
        ("other-ca.pem", other.cert.pem()),
        ("client.pem", cli_cert),
        ("client.key", cli_key),
    ] {
        std::fs::write(dir.join(name), body).unwrap();
    }
    // The server key must belong to postgres with mode 0600.
    let start = "install -d -o postgres /tls && \
        install -o postgres -m 600 /in/server.key /tls/server.key && \
        install -o postgres -m 644 /in/server.pem /tls/server.pem && \
        install -o postgres -m 644 /in/ca.pem /tls/ca.pem && \
        install -o postgres -m 644 /in/hba.conf /tls/hba.conf && \
        exec docker-entrypoint.sh postgres -c ssl=on \
        -c ssl_cert_file=/tls/server.pem -c ssl_key_file=/tls/server.key \
        -c ssl_ca_file=/tls/ca.pem -c hba_file=/tls/hba.conf";
    let c = GenericImage::new("postgres", "17")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_entrypoint("bash")
        .with_cmd(["-c", start])
        .with_env_var("POSTGRES_PASSWORD", "pw")
        .with_copy_to("/in/server.pem", srv_cert.into_bytes())
        .with_copy_to("/in/server.key", srv_key.into_bytes())
        .with_copy_to("/in/ca.pem", ca.cert.pem().into_bytes())
        .with_copy_to("/in/hba.conf", HBA.as_bytes().to_vec())
        .with_copy_to(
            "/docker-entrypoint-initdb.d/certuser.sql",
            INIT.as_bytes().to_vec(),
        )
        .with_startup_timeout(Duration::from_secs(120))
        .gate_owned()
        .start()
        .await
        .expect("start PostgreSQL with TLS");
    let port = c.get_host_port_ipv4(5432).await.unwrap();
    let s = Server { _c: c, port, dir };
    // The image restarts the server after its init scripts: wait for the
    // final one.
    let dsn = s.dsn("localhost", "postgres", "sslmode=require");
    for _ in 0..120 {
        if encrypted(&dsn).await.is_ok() {
            return s;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("PostgreSQL never accepted a TLS connection");
}

/// Connect and return whether the session is encrypted.
async fn encrypted(dsn: &str) -> Result<bool, df_tls::ConnectError> {
    let (client, conn) = df_tls::connect(dsn).await?;
    tokio::spawn(conn);
    let row = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .expect("query");
    Ok(row.get(0))
}

fn tls_err(r: Result<bool, df_tls::ConnectError>) -> String {
    let e = r.expect_err("refused");
    assert!(e.is_tls(), "not a TLS error: {e}");
    e.to_string()
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_tls_modes_against_a_tls_only_server() {
    let s = server().await;
    let ca = s.file("ca.pem");

    // verify-full (the default) with the test CA and the certificate's name.
    assert!(
        encrypted(&s.dsn(
            "localhost",
            "postgres",
            &format!("sslrootcert={ca}")
        ))
        .await
        .unwrap()
    );
    // The default trusts only the public roots: the test CA is unknown.
    let e = tls_err(encrypted(&s.dsn("localhost", "postgres", "")).await);
    assert!(e.to_lowercase().contains("unknown"), "{e}");
    // Another CA.
    let other = s.file("other-ca.pem");
    tls_err(
        encrypted(&s.dsn(
            "localhost",
            "postgres",
            &format!("sslrootcert={other}"),
        ))
        .await,
    );
    // A name the certificate does not carry: refused by verify-full,
    // accepted by verify-ca.
    let e = tls_err(
        encrypted(&s.dsn(
            "127.0.0.1",
            "postgres",
            &format!("sslrootcert={ca}"),
        ))
        .await,
    );
    assert!(e.to_lowercase().contains("not valid for"), "{e}");
    assert!(
        encrypted(&s.dsn(
            "127.0.0.1",
            "postgres",
            &format!("sslmode=verify-ca sslrootcert={ca}")
        ))
        .await
        .unwrap()
    );
    // verify-ca still checks the chain.
    tls_err(
        encrypted(&s.dsn(
            "127.0.0.1",
            "postgres",
            &format!("sslmode=verify-ca sslrootcert={other}"),
        ))
        .await,
    );
    // require encrypts without verifying.
    assert!(
        encrypted(&s.dsn("127.0.0.1", "postgres", "sslmode=require"))
            .await
            .unwrap()
    );
    // disable: plaintext, which this server refuses.
    let e = encrypted(&s.dsn("localhost", "postgres", "sslmode=disable"))
        .await
        .expect_err("plaintext refused");
    assert!(!e.is_tls());
    assert!(e.to_string().contains("no encryption"), "{e:#}");
    // prefer could fall back to plaintext: refused before any handshake.
    let e = tls_err(
        encrypted(&s.dsn("localhost", "postgres", "sslmode=prefer")).await,
    );
    assert!(e.contains("sslmode=prefer is not supported"), "{e}");
    // The URL form.
    assert!(
        encrypted(&format!(
            "postgres://postgres:pw@localhost:{}/postgres?sslrootcert={ca}",
            s.port
        ))
        .await
        .unwrap()
    );
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_client_certificates() {
    let s = server().await;
    let ca = s.file("ca.pem");
    let (cert, key) = (s.file("client.pem"), s.file("client.key"));
    assert!(
        encrypted(&s.dsn(
            "localhost",
            "certuser",
            &format!("sslrootcert={ca} sslcert={cert} sslkey={key}"),
        ))
        .await
        .unwrap()
    );
    // Without its certificate the role is refused by the server.
    let e = encrypted(&s.dsn(
        "localhost",
        "certuser",
        &format!("sslrootcert={ca}"),
    ))
    .await
    .expect_err("no client certificate");
    assert!(e.to_string().contains("certificate"), "{e:#}");
    // A missing key file is a TLS setup error naming the file.
    let e = tls_err(
        encrypted(&s.dsn(
            "localhost",
            "certuser",
            &format!("sslrootcert={ca} sslcert={cert} sslkey=/nonexistent.key"),
        ))
        .await,
    );
    assert!(e.contains("/nonexistent.key"), "{e}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn the_postgres_state_store_connects_over_tls() {
    let s = server().await;
    let ca = s.file("ca.pem");
    // The pool connects, creates its schema and serves queries on a
    // TLS-only server.
    storage::PostgresStorageBackend::connect(&s.dsn(
        "localhost",
        "postgres",
        &format!("sslrootcert={ca}"),
    ))
    .await
    .expect("state store over verify-full");
    // An untrusted server is refused with the reason.
    let other = s.file("other-ca.pem");
    let e = storage::PostgresStorageBackend::connect(&s.dsn(
        "localhost",
        "postgres",
        &format!("sslrootcert={other}"),
    ))
    .await
    .expect_err("untrusted server");
    assert!(format!("{e:#}").contains("UnknownIssuer"), "{e:#}");
}

/// A pooled state store connection made before a certificate file changed
/// is replaced when it is next taken (the pool checks the files every
/// 30 s): here the replaced CA file no longer trusts the server, so the
/// new connection is refused.
#[tokio::test]
#[ignore = "requires docker"]
async fn the_state_store_pool_uses_a_replaced_ca_file() {
    use storage::StorageBackend as _;
    let s = server().await;
    let ca = s.dir.join("store-ca.pem");
    std::fs::copy(s.file("ca.pem"), &ca).unwrap();
    let store = storage::PostgresStorageBackend::connect(&s.dsn(
        "localhost",
        "postgres",
        &format!("sslrootcert={}", ca.display()),
    ))
    .await
    .expect("state store over verify-full");
    store
        .kv_get("reload", "k")
        .await
        .expect("a pooled connection");

    std::fs::copy(s.file("other-ca.pem"), &ca).unwrap();
    tokio::time::sleep(
        df_tls::reload::CLIENT_CHECK_EVERY + Duration::from_secs(1),
    )
    .await;
    let e = store
        .kv_get("reload", "k")
        .await
        .expect_err("the old connection is replaced; the new one refused");
    assert!(format!("{e:#}").contains("UnknownIssuer"), "{e:#}");
}
