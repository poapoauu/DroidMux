//! Smart Socket access to an already running local ADB server.
use crate::{AdbClientError, AdbStream, AdbStreamError, ConnectionState, stream::Backend};
use bytes::Bytes;
use std::{collections::BTreeSet, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Mutex, mpsc, oneshot, watch},
};
const DEADLINE: Duration = Duration::from_secs(4);

#[allow(clippy::needless_pass_by_value)] // Accepts owned I/O errors directly in map_err.
fn failure(message: impl ToString) -> AdbClientError {
    AdbClientError::ServiceRequestFailed {
        message: message.to_string(),
    }
}
async fn bounded<T>(
    future: impl std::future::Future<Output = Result<T, AdbClientError>>,
) -> Result<T, AdbClientError> {
    tokio::time::timeout(DEADLINE, future)
        .await
        .map_err(|_| failure("ADB Server request timed out"))?
}
async fn socket(address: SocketAddr) -> Result<TcpStream, AdbClientError> {
    if !address.ip().is_loopback() {
        return Err(failure("ADB Server must use a loopback address"));
    }
    TcpStream::connect(address).await.map_err(failure)
}
async fn block(socket: &mut TcpStream) -> Result<Vec<u8>, AdbClientError> {
    let mut size = [0; 4];
    socket.read_exact(&mut size).await.map_err(failure)?;
    let size =
        usize::from_str_radix(std::str::from_utf8(&size).map_err(failure)?, 16).map_err(failure)?;
    let mut data = vec![0; size];
    socket.read_exact(&mut data).await.map_err(failure)?;
    Ok(data)
}
async fn request(socket: &mut TcpStream, service: &str) -> Result<(), AdbClientError> {
    if service.is_empty() || service.len() > 65535 || service.contains('\0') {
        return Err(AdbClientError::InvalidServiceName);
    }
    socket
        .write_all(format!("{:04x}{service}", service.len()).as_bytes())
        .await
        .map_err(failure)?;
    let mut status = [0; 4];
    socket.read_exact(&mut status).await.map_err(failure)?;
    match &status {
        b"OKAY" => Ok(()),
        b"FAIL" => Err(failure(String::from_utf8_lossy(&block(socket).await?))),
        _ => Err(AdbClientError::InvalidServiceResponse),
    }
}
async fn query(address: SocketAddr, service: &str) -> Result<String, AdbClientError> {
    query_with_timeout(address, service, DEADLINE).await
}
async fn query_with_timeout(
    address: SocketAddr,
    service: &str,
    deadline: Duration,
) -> Result<String, AdbClientError> {
    tokio::time::timeout(deadline, async {
        let mut s = socket(address).await?;
        request(&mut s, service).await?;
        String::from_utf8(block(&mut s).await?).map_err(failure)
    })
    .await
    .map_err(|_| failure("ADB Server request timed out"))?
}
/// Asks the existing official server to connect to a TCP device.
///
/// # Errors
/// Returns framing, timeout, or server rejection errors. The text response may
/// describe a device connection failure; callers must check the device list.
pub async fn connect_device(address: SocketAddr, serial: &str) -> Result<String, AdbClientError> {
    query_with_timeout(
        address,
        &format!("host:connect:{serial}"),
        Duration::from_secs(30),
    )
    .await
}

/// Pairs using the official server's wireless pairing implementation.
///
/// # Errors
/// Returns an error for an invalid code, timeout, or server rejection.
pub async fn pair_device(
    address: SocketAddr,
    serial: &str,
    code: &str,
) -> Result<String, AdbClientError> {
    if code.len() != 6 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return Err(failure("配对码应为 6 位数字"));
    }
    // Pairing codes are sent only to the local server and are never logged.
    query_with_timeout(
        address,
        &format!("host:pair:{code}:{serial}"),
        Duration::from_secs(60),
    )
    .await
}

/// One device known to the existing server, including offline/unauthorized entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerDevice {
    /// ADB device serial.
    pub serial: String,
    /// Server transport state, normally `device`, `offline`, or `unauthorized`.
    pub state: String,
    /// Model name, when available.
    pub model: String,
    /// Server-assigned transport identity.
    pub transport_id: Option<u64>,
}
/// Lists devices without connecting to adbd or starting an ADB server.
///
/// # Errors
/// Returns an error for non-loopback addresses, I/O failures, malformed replies,
/// server rejection, or a request exceeding the four-second deadline.
pub async fn list_devices(address: SocketAddr) -> Result<Vec<ServerDevice>, AdbClientError> {
    let response = query(address, "host:devices-l").await?;
    Ok(response
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let serial = fields.next()?.to_owned();
            let state = fields.next()?.to_owned();
            let mut model = serial.clone();
            let mut transport_id = None;
            for field in fields {
                if let Some(value) = field.strip_prefix("model:") {
                    model = value.replace('_', " ");
                }
                if let Some(value) = field.strip_prefix("transport_id:") {
                    transport_id = value.parse().ok();
                }
            }
            Some(ServerDevice {
                serial,
                state,
                model,
                transport_id,
            })
        })
        .collect())
}
#[derive(Debug)]
pub(crate) struct ServerSession {
    address: SocketAddr,
    serial: String,
    transport_id: u64,
    closed: watch::Sender<bool>,
}
impl ServerSession {
    pub async fn connect(
        address: SocketAddr,
        serial: &str,
    ) -> Result<(Arc<Self>, BTreeSet<String>), AdbClientError> {
        let device = list_devices(address)
            .await?
            .into_iter()
            .find(|d| d.serial == serial)
            .ok_or_else(|| failure("Device is not connected to the ADB Server"))?;
        if device.state != "device" {
            return Err(failure(format!("ADB Server device is {}", device.state)));
        }
        let transport_id = device
            .transport_id
            .ok_or_else(|| failure("ADB Server is too old: transport_id support required"))?;
        let features = query(
            address,
            &format!("host-transport-id:{transport_id}:features"),
        )
        .await?
        .split(',')
        .map(str::to_owned)
        .collect();
        let (closed, _) = watch::channel(false);
        let session = Arc::new(Self {
            address,
            serial: serial.to_owned(),
            transport_id,
            closed,
        });
        let weak = Arc::downgrade(&session);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let Some(s) = weak.upgrade() else {
                    break;
                };
                if *s.closed.borrow() {
                    break;
                }
                let alive = list_devices(s.address).await.is_ok_and(|ds| {
                    ds.iter().any(|d| {
                        d.transport_id == Some(s.transport_id)
                            && d.serial == s.serial
                            && d.state == "device"
                    })
                });
                if !alive {
                    s.close();
                    break;
                }
            }
        });
        Ok((session, features))
    }
    pub fn state(&self) -> ConnectionState {
        if *self.closed.borrow() {
            ConnectionState::Closed
        } else {
            ConnectionState::Connected
        }
    }
    pub fn close(&self) {
        self.closed.send_replace(true);
    }
    pub async fn open(&self, service: &str) -> Result<AdbStream, AdbClientError> {
        if *self.closed.borrow() {
            return Err(failure("ADB Server session is closed"));
        }
        let socket = bounded(async {
            let mut socket = socket(self.address).await?;
            request(
                &mut socket,
                &format!("host:transport-id:{}", self.transport_id),
            )
            .await?;
            request(&mut socket, service).await?;
            Ok(socket)
        })
        .await?;
        Ok(AdbStream {
            backend: Backend::Server(ServerStream::new(
                service.to_owned(),
                socket,
                self.closed.subscribe(),
            )),
        })
    }
}
impl Drop for ServerSession {
    fn drop(&mut self) {
        self.close();
    }
}

type WriteRequest = (Bytes, oneshot::Sender<Result<(), AdbStreamError>>);
#[derive(Debug, Clone)]
pub(crate) struct ServerStream {
    pub service: String,
    inner: Arc<ServerStreamInner>,
}
#[derive(Debug)]
struct ServerStreamInner {
    incoming: Mutex<mpsc::Receiver<Result<Bytes, AdbStreamError>>>,
    outgoing: mpsc::Sender<WriteRequest>,
    closed: watch::Sender<bool>,
}
#[allow(clippy::needless_pass_by_value)] // Accepts owned I/O errors directly in map_err.
fn stream_error(error: impl ToString) -> AdbStreamError {
    AdbStreamError::SessionClosed {
        reason: error.to_string(),
    }
}
async fn cancelled(mut parent: watch::Receiver<bool>, mut local: watch::Receiver<bool>) {
    if *parent.borrow() || *local.borrow() {
        return;
    }
    tokio::select! { _ = parent.changed() => {}, _ = local.changed() => {} }
}
impl ServerStream {
    fn new(service: String, socket: TcpStream, parent: watch::Receiver<bool>) -> Self {
        let (mut reader, mut writer) = socket.into_split();
        let (incoming_tx, incoming) = mpsc::channel(4);
        let (outgoing, mut outgoing_rx) = mpsc::channel::<WriteRequest>(4);
        let (closed, _) = watch::channel(false);
        let local = closed.subscribe();
        let read_parent = parent.clone();
        let read_closed = closed.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = cancelled(read_parent, local) => {},
                () = async {
                    loop {
                        let mut data = vec![0; 64 * 1024];
                        match reader.read(&mut data).await {
                            Ok(0) => break,
                            Ok(n) => { data.truncate(n); if incoming_tx.send(Ok(Bytes::from(data))).await.is_err() { break; } },
                            Err(e) => { let _ = incoming_tx.send(Err(stream_error(e))).await; break; }
                        }
                    }
                } => {}
            }
            read_closed.send_replace(true);
        });
        let local = closed.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                () = cancelled(parent, local) => {},
                () = async {
                    while let Some((data, result)) = outgoing_rx.recv().await {
                        let written = writer.write_all(&data).await.map_err(stream_error);
                        let failed = written.is_err(); let _ = result.send(written);
                        if failed { break; }
                    }
                } => {}
            }
            let _ = writer.shutdown().await;
        });
        Self {
            service,
            inner: Arc::new(ServerStreamInner {
                incoming: Mutex::new(incoming),
                outgoing,
                closed,
            }),
        }
    }
    pub async fn read(&self) -> Result<Option<Bytes>, AdbStreamError> {
        self.inner.incoming.lock().await.recv().await.transpose()
    }
    pub async fn write(&self, data: Bytes) -> Result<(), AdbStreamError> {
        if self.is_closed() {
            return Err(AdbStreamError::StreamClosed);
        }
        let (tx, rx) = oneshot::channel();
        self.inner
            .outgoing
            .send((data, tx))
            .await
            .map_err(|_| AdbStreamError::StreamClosed)?;
        rx.await.map_err(|_| AdbStreamError::StreamClosed)?
    }
    pub fn close(&self) {
        self.inner.closed.send_replace(true);
    }
    pub fn is_closed(&self) -> bool {
        *self.inner.closed.borrow()
    }
}
impl Drop for ServerStreamInner {
    fn drop(&mut self) {
        self.closed.send_replace(true);
    }
}
