//! The REST API serves while a configured pipeline is still being created:
//! the real binary with an exactly-once Kafka sink whose broker does not
//! answer, so the pipeline start waits on its transactions. `/health` must
//! answer 200 (a liveness probe passes) and `/ready` must be 503 and name the
//! pipeline. No containers: nothing listens on the source or broker port.
//!
//! Run: cargo test -p runner --test startup_api_e2e

use std::process::{Child, Command};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A loopback port with nothing listening on it.
fn closed_port() -> u16 {
    free_port()
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn the_api_answers_while_a_pipeline_start_waits() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("pipeline.yaml");
    std::fs::write(
        &config,
        format!(
            r#"apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: waits, tenant: t}}
spec:
  source:
    type: mysql
    config:
      id: src-waits
      dsn: "mysql://df:df@127.0.0.1:{mysql}/shop?ssl-mode=DISABLED"
      tables: [shop.t]
  processors: []
  sinks:
    - type: kafka
      config:
        id: once
        brokers: "127.0.0.1:{kafka}"
        client_conf: {{security.protocol: plaintext}}
        topic: waits
        exactly_once: true
"#,
            mysql = closed_port(),
            kafka = closed_port(),
        ),
    )
    .unwrap();
    let port = free_port();
    let log = dir.path().join("server.log");
    let out = std::fs::File::create(&log).unwrap();
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_runner"))
            .args(["--storage-backend", "memory", "--config"])
            .arg(&config)
            .args([
                "--api-addr",
                &format!("127.0.0.1:{port}"),
                "--metrics-addr",
                &format!("127.0.0.1:{}", free_port()),
            ])
            .stdout(out.try_clone().unwrap())
            .stderr(out)
            .spawn()
            .expect("start the server"),
    );

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let api = format!("http://127.0.0.1:{port}");
    // Well inside the 30 s initial delay plus 3 x 10 s of the chart's
    // liveness probe.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(r) = http.get(format!("{api}/health")).send().await
            && r.status() == 200
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "/health did not answer within 30 s:\n{}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let ready = http.get(format!("{api}/ready")).send().await.unwrap();
    assert_eq!(ready.status(), 503);
    let body: serde_json::Value = ready.json().await.unwrap();
    assert_eq!(body["pipelines_to_create"], serde_json::json!(["waits"]));

    // Still waiting a while later: the start did not finish and the
    // API keeps answering.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let health = http.get(format!("{api}/health")).send().await.unwrap();
    assert_eq!(health.status(), 200);
    let ready = http.get(format!("{api}/ready")).send().await.unwrap();
    assert_eq!(ready.status(), 503);
}
