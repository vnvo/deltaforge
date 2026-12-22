//! REST API authentication and listener TLS of the real binary (memory
//! store, no containers): bearer tokens with two roles, HTTPS and mutual
//! TLS on the API, HTTPS and a required token on the metrics listener,
//! `/metrics` absent from the API, and the bind rule for an address that is
//! not loopback.
//!
//! Run: cargo test -p runner --test api_auth_e2e

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const ADMIN: &str = "admin-token-0123456789abcdefghijklmnop";
const READ: &str = "read-token-0123456789abcdefghijklmnopqr";

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_runner"))
}

/// A free loopback port (bound and released).
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Files {
    dir: tempfile::TempDir,
}

impl Files {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn write(&self, name: &str, body: &str, mode: u32) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = self.dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode))
            .unwrap();
        path
    }
}

/// The test CA, a server certificate for `localhost`, and a client
/// certificate, written as files.
struct Pki {
    ca: PathBuf,
    server: PathBuf,
    server_key: PathBuf,
    client: PathBuf,
    client_key: PathBuf,
}

fn pki(files: &Files) -> Pki {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.distinguished_name
        .push(DnType::CommonName, "df api test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca = p.self_signed(&ca_key).unwrap();
    let leaf = |names: &[&str]| {
        let p = CertificateParams::new(
            names.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
        )
        .unwrap();
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, &ca, &ca_key).unwrap();
        (cert.pem(), key.serialize_pem())
    };
    let (server, server_key) = leaf(&["localhost", "127.0.0.1"]);
    let (client, client_key) = leaf(&["df-operator"]);
    Pki {
        ca: files.write("ca.pem", &ca.pem(), 0o644),
        server: files.write("server.pem", &server, 0o644),
        server_key: files.write("server.key", &server_key, 0o600),
        client: files.write("client.pem", &client, 0o644),
        client_key: files.write("client.key", &client_key, 0o600),
    }
}

/// The server process; killed on drop.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(args: &[&str], log: &Path) -> Server {
    let out = std::fs::File::create(log).unwrap();
    Server(
        bin()
            .args(["--storage-backend", "memory"])
            .args(args)
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn()
            .expect("start the server"),
    )
}

/// Start the server with the ports `args_for(api_port, metrics_port)`
/// names, and wait until both listeners are bound. A free port can be taken
/// by another process (a parallel test, an outgoing connection) before the
/// server binds it: then the server is started again on new ports.
fn start_listening(
    args_for: impl Fn(u16, u16) -> Vec<String>,
    log: &Path,
) -> (Server, u16, u16) {
    for _ in 0..5 {
        let (api, metrics) = (free_port(), free_port());
        let args = args_for(api, metrics);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let mut server = start(&args, log);
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let text = std::fs::read_to_string(log).unwrap_or_default();
            if text.contains("api listening")
                && text.contains("metrics listener bound")
            {
                return (server, api, metrics);
            }
            if server.0.try_wait().unwrap().is_some() {
                assert!(
                    text.contains("Address already in use"),
                    "the server stopped:\n{text}"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the listeners were not bound within 60 s:\n{text}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    panic!("the ports were taken on 5 attempts");
}

/// A client that trusts the test CA, with or without the client
/// certificate (the production client TLS config).
fn client(pki: &Pki, with_cert: bool) -> reqwest::Client {
    let tls = df_tls::TlsCfg {
        ca_file: Some(pki.ca.display().to_string()),
        cert_file: with_cert.then(|| pki.client.display().to_string()),
        key_file: with_cert.then(|| pki.client_key.display().to_string()),
        insecure_skip_verify: false,
    };
    let mut config = df_tls::client_config_for(&tls.client_tls()).unwrap();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    reqwest::Client::builder()
        .use_preconfigured_tls(config)
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

async fn wait_until_up(client: &reqwest::Client, url: &str, log: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if client
            .get(url)
            .send()
            .await
            .is_ok_and(|r| r.status() == 200)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{url} did not answer within 60 s:\n{}",
            std::fs::read_to_string(log).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn status(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    token: Option<&str>,
) -> u16 {
    let mut req = client.request(method, url);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    req.send().await.expect("a reply").status().as_u16()
}

#[tokio::test]
async fn tokens_roles_and_tls_on_both_listeners() {
    let files = Files::new();
    let pki = pki(&files);
    let tokens =
        files.write("tokens", &format!("admin {ADMIN}\nread {READ}\n"), 0o600);
    let log = files.dir.path().join("server.log");
    let s = |p: &Path| p.display().to_string();
    let (_server, api_port, metrics_port) = start_listening(
        |api_port, metrics_port| {
            vec![
                "--api-addr".into(),
                format!("127.0.0.1:{api_port}"),
                "--metrics-addr".into(),
                format!("127.0.0.1:{metrics_port}"),
                "--api-token-file".into(),
                s(&tokens),
                "--api-tls-cert".into(),
                s(&pki.server),
                "--api-tls-key".into(),
                s(&pki.server_key),
                "--api-tls-client-ca".into(),
                s(&pki.ca),
                "--metrics-tls-cert".into(),
                s(&pki.server),
                "--metrics-tls-key".into(),
                s(&pki.server_key),
                "--metrics-require-token".into(),
            ]
        },
        &log,
    );
    let operator = client(&pki, true);
    let api = format!("https://localhost:{api_port}");
    let metrics = format!("https://localhost:{metrics_port}/metrics");
    wait_until_up(&operator, &format!("{api}/health"), &log).await;

    use reqwest::Method;
    let pipelines = format!("{api}/pipelines");
    // Open routes and roles.
    assert_eq!(
        status(&operator, Method::GET, &format!("{api}/ready"), None).await,
        200
    );
    assert_eq!(status(&operator, Method::GET, &pipelines, None).await, 401);
    assert_eq!(
        status(
            &operator,
            Method::GET,
            &pipelines,
            Some("wrong-token-0123456789abcdefghijklmn")
        )
        .await,
        401
    );
    assert_eq!(
        status(&operator, Method::GET, &pipelines, Some(READ)).await,
        200
    );
    assert_eq!(
        status(&operator, Method::POST, &pipelines, Some(READ)).await,
        403
    );
    assert_eq!(
        status(&operator, Method::GET, &pipelines, Some(ADMIN)).await,
        200
    );
    // `/metrics` is only on the metrics listener.
    assert_eq!(
        status(
            &operator,
            Method::GET,
            &format!("{api}/metrics"),
            Some(ADMIN)
        )
        .await,
        404
    );
    // The metrics listener: HTTPS, a token of either role.
    assert_eq!(status(&operator, Method::GET, &metrics, None).await, 401);
    let body = operator
        .get(&metrics)
        .bearer_auth(READ)
        .send()
        .await
        .unwrap();
    assert_eq!(body.status(), 200);
    assert!(body.text().await.unwrap().contains("deltaforge_build_info"));
    // Mutual TLS: without a client certificate the API refuses the
    // connection; the metrics listener does not ask for one.
    let anonymous = client(&pki, false);
    assert!(
        anonymous.get(format!("{api}/health")).send().await.is_err(),
        "the API accepted a connection without a client certificate"
    );
    assert_eq!(
        status(&anonymous, Method::GET, &metrics, Some(READ)).await,
        200
    );
    // Plaintext to the HTTPS API fails.
    let plaintext =
        reqwest::get(format!("http://127.0.0.1:{api_port}/health")).await;
    assert!(
        !plaintext.is_ok_and(|r| r.status() == 200),
        "the HTTPS API answered plaintext"
    );
}

#[tokio::test]
async fn a_token_added_to_the_file_is_accepted_without_a_restart() {
    let files = Files::new();
    let tokens = files.write("tokens", &format!("read {READ}\n"), 0o600);
    let log = files.dir.path().join("server.log");
    let (_server, port, _) = start_listening(
        |api, metrics| {
            vec![
                "--api-addr".into(),
                format!("127.0.0.1:{api}"),
                "--metrics-addr".into(),
                format!("127.0.0.1:{metrics}"),
                "--api-token-file".into(),
                tokens.display().to_string(),
            ]
        },
        &log,
    );
    let http = reqwest::Client::new();
    let api = format!("http://127.0.0.1:{port}");
    wait_until_up(&http, &format!("{api}/health"), &log).await;
    let pipelines = format!("{api}/pipelines");
    assert_eq!(
        status(&http, reqwest::Method::GET, &pipelines, Some(ADMIN)).await,
        401
    );

    files.write("tokens", &format!("read {READ}\nadmin {ADMIN}\n"), 0o600);
    let deadline = Instant::now() + Duration::from_secs(10);
    while status(&http, reqwest::Method::GET, &pipelines, Some(ADMIN)).await
        != 200
    {
        assert!(Instant::now() < deadline, "the new token was not accepted");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[test]
fn a_public_address_without_a_token_file_fails_startup() {
    let out = bin()
        .args([
            "--storage-backend",
            "memory",
            "--api-addr",
            &format!("0.0.0.0:{}", free_port()),
            "--metrics-addr",
            &format!("127.0.0.1:{}", free_port()),
        ])
        .output()
        .expect("run the server");
    assert!(!out.status.success(), "the server started");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--api-token-file"), "{err}");
    assert!(err.contains("--api-insecure"), "{err}");
}

#[tokio::test]
async fn api_insecure_serves_a_public_address_without_a_token() {
    let files = Files::new();
    let log = files.dir.path().join("server.log");
    let (_server, port, _) = start_listening(
        |api, metrics| {
            vec![
                "--api-addr".into(),
                format!("0.0.0.0:{api}"),
                "--api-insecure".into(),
                "--metrics-addr".into(),
                format!("127.0.0.1:{metrics}"),
            ]
        },
        &log,
    );
    let http = reqwest::Client::new();
    let api = format!("http://127.0.0.1:{port}");
    wait_until_up(&http, &format!("{api}/health"), &log).await;
    assert_eq!(
        status(
            &http,
            reqwest::Method::GET,
            &format!("{api}/pipelines"),
            None
        )
        .await,
        200
    );
    let text = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(text.contains("--api-insecure"), "no warning in:\n{text}");
}

#[test]
fn the_default_api_address_is_loopback() {
    let out = bin().arg("--help").output().unwrap();
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(help.contains("127.0.0.1:8080"), "{help}");
}
