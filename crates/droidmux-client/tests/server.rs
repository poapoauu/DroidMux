//! Smart Socket compatibility, isolation, framing, and lifecycle tests.
use droidmux_client::{AdbClient, ConnectionState, server::list_devices};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    task::JoinHandle,
};

struct Server {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<String>>>,
    offline: Arc<AtomicBool>,
    task: JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn request(s: &mut TcpStream) -> String {
    let mut size = [0; 4];
    s.read_exact(&mut size)
        .await
        .expect("mock server operation should succeed");
    let size = usize::from_str_radix(
        std::str::from_utf8(&size).expect("mock server operation should succeed"),
        16,
    )
    .expect("mock server operation should succeed");
    let mut data = vec![0; size];
    s.read_exact(&mut data)
        .await
        .expect("mock server operation should succeed");
    String::from_utf8(data).expect("mock server operation should succeed")
}
async fn response(s: &mut TcpStream, data: &str) {
    // Fragment status and length to exercise exact framing rather than TCP packet boundaries.
    for byte in format!("OKAY{:04x}{data}", data.len()).bytes() {
        s.write_all(&[byte])
            .await
            .expect("mock server operation should succeed");
    }
}
async fn server() -> Server {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock server operation should succeed");
    let address = listener
        .local_addr()
        .expect("mock server operation should succeed");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let log = requests.clone();
    let offline = Arc::new(AtomicBool::new(false));
    let state = offline.clone();
    let task = tokio::spawn(async move {
        loop {
            let (mut s, _) = listener
                .accept()
                .await
                .expect("mock server operation should succeed");
            let log = log.clone();
            let state = state.clone();
            tokio::spawn(async move {
                let first = request(&mut s).await;
                log.lock().await.push(first.clone());
                match first.as_str() {
                    "host:connect:192.0.2.40:7777" => {
                        response(&mut s, "connected to 192.0.2.40:7777").await;
                    }
                    "host:pair:123456:192.0.2.40:37000" => {
                        response(&mut s, "Successfully paired to 192.0.2.40:37000").await;
                    }
                    "host:devices-l" => {
                        response(&mut s, if state.load(Ordering::Relaxed) { "serial-a\toffline transport_id:7\n" } else { "serial-a\tdevice product:test model:Test_Device transport_id:7\nserial-b\tunauthorized transport_id:8\n" }).await;
                    }
                    "host-transport-id:7:features" => {
                        response(
                            &mut s,
                            "shell_v2,stat_v2,sendrecv_v2,unknown_future_feature",
                        )
                        .await;
                    }
                    "host:transport-id:7" => {
                        s.write_all(b"OKAY")
                            .await
                            .expect("mock server operation should succeed");
                        let service = request(&mut s).await;
                        log.lock().await.push(service.clone());
                        if service == "rejected:" {
                            s.write_all(b"FAIL000daccess denied")
                                .await
                                .expect("mock server operation should succeed");
                            return;
                        }
                        s.write_all(b"OKAY")
                            .await
                            .expect("mock server operation should succeed");
                        let mut data = [0; 8192];
                        loop {
                            let n = s
                                .read(&mut data)
                                .await
                                .expect("mock server operation should succeed");
                            if n == 0 {
                                break;
                            }
                            s.write_all(&data[..n])
                                .await
                                .expect("mock server operation should succeed");
                        }
                    }
                    _ => panic!("unexpected request {first}"),
                }
            });
        }
    });
    Server {
        address,
        requests,
        offline,
        task,
    }
}
async fn read_exact_stream(stream: &droidmux_client::AdbStream, expected: &[u8]) {
    let mut data = Vec::new();
    while data.len() < expected.len() {
        data.extend_from_slice(
            &tokio::time::timeout(Duration::from_secs(3), stream.read())
                .await
                .expect("mock server operation should succeed")
                .expect("mock server operation should succeed")
                .expect("mock server operation should succeed"),
        );
    }
    assert_eq!(data, expected);
}
#[tokio::test]
async fn lists_online_and_unauthorized_without_device_connections() {
    let s = server().await;
    let devices = list_devices(s.address)
        .await
        .expect("mock server operation should succeed");
    assert_eq!(devices[0].serial, "serial-a");
    assert_eq!(devices[0].model, "Test Device");
    assert_eq!(devices[0].transport_id, Some(7));
    assert_eq!(devices[1].state, "unauthorized");
    assert_eq!(*s.requests.lock().await, ["host:devices-l"]);
    assert!(
        AdbClient::connect_server(s.address, "serial-b")
            .await
            .expect_err("service should be rejected")
            .to_string()
            .contains("unauthorized")
    );
}
#[tokio::test]
async fn multiplexes_services_and_closes_only_own_channels() {
    let s = server().await;
    let client = AdbClient::connect_server(s.address, "serial-a")
        .await
        .expect("mock server operation should succeed");
    assert!(client.supports_feature("shell_v2"));
    assert!(!client.supports_feature("unknown_future_feature"));
    let (a, b) = tokio::join!(client.open_service("shell,v2,raw:cat"), client.open_sync());
    let a = a.expect("mock server operation should succeed");
    let b = b.expect("mock server operation should succeed");
    let large = vec![42; 300_000];
    let (write, ()) = tokio::join!(a.write(large.clone()), read_exact_stream(&a, &large));
    write.expect("mock server operation should succeed");
    a.close()
        .await
        .expect("mock server operation should succeed");
    b.write("sync-still-alive")
        .await
        .expect("mock server operation should succeed");
    read_exact_stream(&b, b"sync-still-alive").await;
    assert_eq!(client.state(), ConnectionState::Connected);
    client
        .close()
        .await
        .expect("mock server operation should succeed");
    tokio::time::timeout(Duration::from_secs(1), b.read())
        .await
        .expect("mock server operation should succeed")
        .expect("mock server operation should succeed");
    assert_eq!(client.state(), ConnectionState::Closed);
    assert!(client.open_service("sync:").await.is_err());
    let requests = s.requests.lock().await;
    assert!(requests.contains(&"host:transport-id:7".to_owned()));
    assert!(
        !requests
            .iter()
            .any(|r| r.contains("kill") || r.contains("disconnect"))
    );
    drop(requests);
    // The external server and its device transport are still usable after our close.
    assert_eq!(
        list_devices(s.address)
            .await
            .expect("mock server operation should succeed")[0]
            .state,
        "device"
    );
}
#[tokio::test]
async fn reports_service_failure_without_closing_siblings() {
    let s = server().await;
    let client = AdbClient::connect_server(s.address, "serial-a")
        .await
        .expect("mock server operation should succeed");
    assert!(
        client
            .open_service("rejected:")
            .await
            .expect_err("service should be rejected")
            .to_string()
            .contains("access denied")
    );
    assert!(client.open_service("bad\0name").await.is_err());
    assert_eq!(client.state(), ConnectionState::Connected);
    let b = client
        .open_service("localabstract:scrcpy_test")
        .await
        .expect("mock server operation should succeed");
    b.write("video/control")
        .await
        .expect("mock server operation should succeed");
    read_exact_stream(&b, b"video/control").await;
    client
        .close()
        .await
        .expect("mock server operation should succeed");
}
#[tokio::test]
async fn device_loss_closes_idle_services_and_updates_state() {
    let s = server().await;
    let client = AdbClient::connect_server(s.address, "serial-a")
        .await
        .expect("mock server operation should succeed");
    let stream = client
        .open_sync()
        .await
        .expect("mock server operation should succeed");
    s.offline.store(true, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.state() != ConnectionState::Closed {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("mock server operation should succeed");
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.read())
            .await
            .expect("mock server operation should succeed")
            .expect("mock server operation should succeed")
            .is_none()
    );
}
#[tokio::test]
async fn rejects_malformed_server_responses() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock server operation should succeed");
    let address = listener
        .local_addr()
        .expect("mock server operation should succeed");
    tokio::spawn(async move {
        let (mut s, _) = listener
            .accept()
            .await
            .expect("mock server operation should succeed");
        assert_eq!(request(&mut s).await, "host:devices-l");
        s.write_all(b"OKAYzzzz")
            .await
            .expect("mock server operation should succeed");
    });
    assert!(list_devices(address).await.is_err());
}

#[tokio::test]
async fn reconnects_after_device_returns_without_reusing_closed_channels() {
    let s = server().await;
    let client = AdbClient::connect_server(s.address, "serial-a")
        .await
        .expect("initial connection");
    let old_stream = client.open_sync().await.expect("initial stream");
    s.offline.store(true, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.state() != ConnectionState::Closed {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("device loss must close old client");
    assert!(
        AdbClient::connect_server(s.address, "serial-a")
            .await
            .is_err()
    );
    s.offline.store(false, Ordering::Relaxed);
    let recovered = AdbClient::connect_server(s.address, "serial-a")
        .await
        .expect("reconnect returned device");
    let new_stream = recovered.open_sync().await.expect("recovered stream");
    new_stream
        .write("recovered")
        .await
        .expect("write recovered stream");
    read_exact_stream(&new_stream, b"recovered").await;
    assert!(client.open_sync().await.is_err());
    assert!(
        tokio::time::timeout(Duration::from_secs(1), old_stream.read())
            .await
            .expect("old channel must not hang")
            .expect("old stream read")
            .is_none()
    );
    recovered.close().await.expect("close recovered client");
}

#[tokio::test]
async fn official_server_connect_and_pair_use_host_services() {
    let s = server().await;
    assert!(
        droidmux_client::server::connect_device(s.address, "192.0.2.40:7777")
            .await
            .expect("connect request")
            .starts_with("connected")
    );
    assert!(
        droidmux_client::server::pair_device(s.address, "192.0.2.40:37000", "123456")
            .await
            .expect("pair request")
            .starts_with("Successfully paired")
    );
    assert!(
        droidmux_client::server::pair_device(s.address, "192.0.2.40:37000", "bad")
            .await
            .is_err()
    );
    assert_eq!(
        *s.requests.lock().await,
        [
            "host:connect:192.0.2.40:7777",
            "host:pair:123456:192.0.2.40:37000"
        ]
    );
}
