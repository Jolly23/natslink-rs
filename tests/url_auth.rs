//! Percent-encoded URL credentials must authenticate against the same server.
//! NATS_TEST_URL must refer to a disposable local test broker.

use natslink::{probe, probe_each, Options, Publisher, PublisherOptions, ReportInterval};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

#[tokio::test]
async fn encoded_credentials_authenticate_for_probe_and_publisher() {
    let Ok(url) = std::env::var("NATS_TEST_URL") else {
        return;
    };
    let (scheme, remainder) = url.split_once("://").expect("test URL needs a scheme");
    let (userinfo, address) = remainder
        .rsplit_once('@')
        .expect("test broker needs credentials");
    let encode = |value: &str| -> String {
        value
            .as_bytes()
            .iter()
            .map(|byte| format!("%{byte:02X}"))
            .collect()
    };
    let userinfo = match userinfo.split_once(':') {
        Some((user, password)) => format!("{}:{}", encode(user), encode(password)),
        None => encode(userinfo),
    };
    let encoded = format!("{scheme}://{userinfo}@{address}");
    probe(&encoded).await.unwrap();
    let publisher = Publisher::new(PublisherOptions {
        options: Options {
            url: encoded,
            topic: "contract.authentication".into(),
            report_interval: ReportInterval::Off,
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap();
    publisher.start().await.unwrap();
    publisher
        .wait_connected(Duration::from_secs(5))
        .await
        .unwrap();
    publisher.stop().await;
}

#[tokio::test]
async fn comma_list_probe_survives_full_dial_timeout_on_first_server() {
    // Server 0 accepts TCP and stalls forever without sending INFO (blackhole);
    // Server 1 completes the NATS handshake immediately. Outer probe timeout must
    // allow per-server failover rather than aborting at the first 5s mark.
    let blackhole = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = blackhole.local_addr().unwrap();
    let _hold = tokio::spawn(async move {
        let (_sock, _) = blackhole.accept().await.unwrap();
        std::future::pending::<()>().await;
    });

    let healthy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live_addr = healthy.local_addr().unwrap();
    let stub = tokio::spawn(async move {
        let (mut sock, _) = healthy.accept().await.unwrap();
        sock.write_all(
            b"INFO {\"server_id\":\"stub\",\"proto\":1,\"auth_required\":true,\"max_payload\":1048576}\r\n",
        )
        .await
        .unwrap();
        let mut reader = BufReader::new(sock);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).await.unwrap() == 0 {
                break;
            }
            if line.starts_with("PING") {
                reader.get_mut().write_all(b"PONG\r\n").await.unwrap();
            }
        }
    });

    let list = format!("nats://tok@{dead_addr},nats://tok@{live_addr}");
    probe_each([list.as_str()]).await.unwrap();
    stub.await.unwrap();

    let err = probe_each(["nats://secret-tok@127.0.0.1:1"])
        .await
        .unwrap_err();
    assert!(!err.to_string().contains("secret-tok"));
}
