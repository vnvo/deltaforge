//! TLS against a real MySQL 8.4 that accepts secure transport only
//! (`require_secure_transport=ON`), with a test CA, a server certificate for
//! `localhost` and a client certificate (RSA key, PKCS#8) for the account
//! `certuser` (`REQUIRE X509`). Both clients are exercised: `mysql_async`
//! through [`sources::mysql::connect_opts`], and the vendored binlog
//! connector's handshake with the configuration every DeltaForge TLS client
//! builds ([`df_tls::client_config_for`]).

use std::sync::Arc;
use std::time::Duration;

use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use mysql_binlog_connector_rust::binlog_error::BinlogError;
use mysql_binlog_connector_rust::command::authenticator::Authenticator;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, PKCS_RSA_SHA256,
};
use rustls::pki_types::ServerName;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const ROOT_PW: &str = "rootpw";

/// A throwaway RSA key (test fixture), PKCS#8.
const RSA_KEY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../df-tls/tests/fixtures/rsa-test-key.pkcs8.pem"
);

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
    dir: std::path::PathBuf,
}

impl Server {
    fn file(&self, name: &str) -> String {
        self.dir.join(name).display().to_string()
    }

    fn dsn(&self, host: &str, user: &str, query: &str) -> String {
        format!("mysql://{user}:pw@{host}:{}/?{query}", self.port)
    }
}

fn ca(name: &str) -> (rcgen::Certificate, KeyPair) {
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.distinguished_name.push(DnType::CommonName, name);
    let key = KeyPair::generate().unwrap();
    let cert = p.self_signed(&key).unwrap();
    (cert, key)
}

async fn server() -> Server {
    let (ca_cert, ca_key) = ca("df mysql test CA");
    let (other, _) = ca("another CA");
    let mut srv =
        CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    srv.distinguished_name.push(DnType::CommonName, "localhost");
    let srv_key = KeyPair::generate().unwrap();
    let srv = srv.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();
    let rsa_pem = std::fs::read_to_string(RSA_KEY).unwrap();
    let cli_key =
        KeyPair::from_pem_and_sign_algo(&rsa_pem, &PKCS_RSA_SHA256).unwrap();
    let mut cli = CertificateParams::new(Vec::<String>::new()).unwrap();
    cli.distinguished_name.push(DnType::CommonName, "certuser");
    let cli = cli.signed_by(&cli_key, &ca_cert, &ca_key).unwrap();

    let dir = std::env::temp_dir().join(format!(
        "mysql-tls-e2e-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, body) in [
        ("ca.pem", ca_cert.pem()),
        ("other-ca.pem", other.pem()),
        ("client.pem", cli.pem()),
    ] {
        std::fs::write(dir.join(name), body).unwrap();
    }
    let init =
        "CREATE USER 'df'@'%' IDENTIFIED WITH caching_sha2_password BY 'pw';
        GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'df'@'%';
        CREATE USER 'certuser'@'%' IDENTIFIED BY 'pw' REQUIRE X509;
        GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'certuser'@'%';";
    let c = GenericImage::new("mysql", "8.4")
        .with_exposed_port(3306.tcp())
        .with_wait_for(WaitFor::message_on_stderr("ready for connections"))
        .with_env_var("MYSQL_ROOT_PASSWORD", ROOT_PW)
        .with_copy_to("/tls/ca.pem", ca_cert.pem().into_bytes())
        .with_copy_to("/tls/server.pem", srv.pem().into_bytes())
        .with_copy_to("/tls/server.key", srv_key.serialize_pem().into_bytes())
        .with_copy_to(
            "/docker-entrypoint-initdb.d/users.sql",
            init.as_bytes().to_vec(),
        )
        .with_cmd([
            "--require-secure-transport=ON",
            "--ssl-ca=/tls/ca.pem",
            "--ssl-cert=/tls/server.pem",
            "--ssl-key=/tls/server.key",
        ])
        .with_startup_timeout(Duration::from_secs(180))
        .gate_owned()
        .start()
        .await
        .expect("start MySQL with TLS");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    let s = Server { _c: c, port, dir };
    // The entrypoint restarts mysqld after its init: wait for the real one.
    let ca = s.file("ca.pem");
    let dsn = s.dsn("localhost", "df", &format!("ssl-ca={ca}"));
    for _ in 0..240 {
        if cipher(&dsn).await.is_ok() {
            return s;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("MySQL never accepted a TLS connection");
}

/// Connect with `mysql_async` and return the session's cipher.
async fn cipher(dsn: &str) -> Result<String, String> {
    let opts = sources::mysql::connect_opts(dsn)?;
    let mut c = mysql_async::Conn::new(opts)
        .await
        .map_err(|e| describe(&e))?;
    let row: Option<(String, String)> = c
        .query_first("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
        .await
        .map_err(|e| e.to_string())?;
    let _ = c.disconnect().await;
    Ok(row.map(|r| r.1).unwrap_or_default())
}

fn describe(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        out.push_str(&format!(": {c}"));
        cause = c.source();
    }
    out
}

/// The binlog connector's handshake: authenticate, with TLS when given.
async fn binlog(
    s: &Server,
    host: &str,
    user: &str,
    tls: Option<df_tls::ClientTls<'_>>,
) -> Result<(), BinlogError> {
    let tls = tls.map(|t| {
        (
            Arc::new(df_tls::client_config_for(&t).unwrap()),
            ServerName::try_from(host.to_string()).unwrap(),
        )
    });
    Authenticator::new(
        &format!("mysql://{user}:pw@{host}:{}/", s.port),
        10,
        None,
    )?
    .with_tls(tls)
    .connect()
    .await
    .map(|_| ())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_tls_modes_against_a_secure_transport_server() {
    let s = server().await;
    let ca = s.file("ca.pem");
    let other = s.file("other-ca.pem");

    // VERIFY_IDENTITY (the default) with the test CA and the right name.
    assert!(
        !cipher(&s.dsn("localhost", "df", &format!("ssl-ca={ca}")))
            .await
            .unwrap()
            .is_empty()
    );
    // The default trusts only the public roots.
    let e = cipher(&s.dsn("localhost", "df", "")).await.unwrap_err();
    assert!(e.contains("UnknownIssuer"), "{e}");
    // Another CA.
    let e = cipher(&s.dsn("localhost", "df", &format!("ssl-ca={other}")))
        .await
        .unwrap_err();
    assert!(e.contains("UnknownIssuer"), "{e}");
    // A name the certificate does not carry.
    let e = cipher(&s.dsn("127.0.0.1", "df", &format!("ssl-ca={ca}")))
        .await
        .unwrap_err();
    assert!(e.contains("not valid for name"), "{e}");
    // VERIFY_CA is refused (the driver would check the name anyway).
    let e = cipher(&s.dsn(
        "127.0.0.1",
        "df",
        &format!("ssl-mode=VERIFY_CA&ssl-ca={ca}"),
    ))
    .await
    .unwrap_err();
    assert!(e.contains("VERIFY_CA is not supported"), "{e}");
    // REQUIRED encrypts without verifying.
    assert!(
        !cipher(&s.dsn("127.0.0.1", "df", "ssl-mode=REQUIRED"))
            .await
            .unwrap()
            .is_empty()
    );
    // DISABLED is plaintext, which this server refuses.
    let e = cipher(&s.dsn("localhost", "df", "ssl-mode=DISABLED"))
        .await
        .unwrap_err();
    assert!(e.contains("3159") || e.contains("secure transport"), "{e}");
    // PREFERRED could fall back to plaintext: refused before connecting.
    let e = cipher(&s.dsn("localhost", "df", "ssl-mode=PREFERRED"))
        .await
        .unwrap_err();
    assert!(e.contains("PREFERRED is not supported"), "{e}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn the_binlog_handshake_runs_over_tls() {
    let s = server().await;
    let ca = s.file("ca.pem");
    let verify = |root| df_tls::ClientTls {
        verify: df_tls::Verify::Full,
        root_cert: Some(root),
        cert: None,
        key: None,
    };
    // A cold caching_sha2 cache: the server asks for the full
    // authentication, which goes over the encrypted channel.
    let mut root = mysql_async::Conn::new(
        sources::mysql::connect_opts(&format!(
            "mysql://root:{ROOT_PW}@localhost:{}/?ssl-ca={ca}",
            s.port
        ))
        .unwrap(),
    )
    .await
    .unwrap();
    root.query_drop("FLUSH PRIVILEGES").await.unwrap();
    binlog(&s, "localhost", "df", Some(verify(&ca)))
        .await
        .expect("full authentication over TLS");
    // Again, now from the cache (fast authentication).
    binlog(&s, "localhost", "df", Some(verify(&ca)))
        .await
        .expect("fast authentication over TLS");
    // Without TLS this server refuses the session.
    let e = binlog(&s, "localhost", "df", None).await.unwrap_err();
    assert!(
        e.to_string().contains("secure transport")
            || e.to_string().contains("3159"),
        "{e}"
    );
    // An untrusted server is a TLS error naming why.
    let other = s.file("other-ca.pem");
    match binlog(&s, "localhost", "df", Some(verify(&other))).await {
        Err(BinlogError::TlsError(m)) => {
            assert!(m.contains("UnknownIssuer"), "{m}")
        }
        other => panic!("expected a TLS error, got {other:?}"),
    }
    // A name the certificate does not carry.
    match binlog(&s, "127.0.0.1", "df", Some(verify(&ca))).await {
        Err(BinlogError::TlsError(m)) => {
            assert!(m.contains("not valid for name"), "{m}")
        }
        other => panic!("expected a TLS error, got {other:?}"),
    }
}

#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_client_certificates() {
    let s = server().await;
    let ca = s.file("ca.pem");
    let cert = s.file("client.pem");
    // The query client, with an RSA key given in PKCS#8.
    assert!(
        !cipher(&s.dsn(
            "localhost",
            "certuser",
            &format!("ssl-ca={ca}&ssl-cert={cert}&ssl-key={RSA_KEY}")
        ))
        .await
        .unwrap()
        .is_empty()
    );
    // Without its certificate the account is refused.
    assert!(
        cipher(&s.dsn("localhost", "certuser", &format!("ssl-ca={ca}")))
            .await
            .is_err()
    );
    // The binlog handshake with the certificate.
    binlog(
        &s,
        "localhost",
        "certuser",
        Some(df_tls::ClientTls {
            verify: df_tls::Verify::Full,
            root_cert: Some(&ca),
            cert: Some(&cert),
            key: Some(RSA_KEY),
        }),
    )
    .await
    .expect("binlog handshake with a client certificate");
}
