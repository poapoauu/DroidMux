use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use adb_shell::ShellSession;
use tokio::{
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

use crate::MirrorError;

pub(crate) const STARTUP_TIMEOUT: Duration = Duration::from_secs(45);
const LOG_LIMIT: usize = 8192;

/// Drains both shell channels for the lifetime of the server. Leaving a bounded
/// shell channel unread can block process completion and hide its exit status.
pub(crate) struct ScreenServer {
    session: Arc<ShellSession>,
    output: Arc<Mutex<Vec<u8>>>,
    readers: [JoinHandle<()>; 2],
    socket_error: Mutex<Option<String>>,
}

impl ScreenServer {
    pub(crate) fn new(session: ShellSession) -> Self {
        let session = Arc::new(session);
        let output = Arc::new(Mutex::new(Vec::new()));
        let readers = [false, true].map(|stderr| {
            let session = Arc::clone(&session);
            let output = Arc::clone(&output);
            tokio::spawn(async move {
                loop {
                    let chunk = if stderr {
                        session.read_stderr().await
                    } else {
                        session.read_stdout().await
                    };
                    let Some(chunk) = chunk else {
                        break;
                    };
                    append_log(
                        &mut output
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner),
                        &chunk,
                    );
                }
            })
        });
        Self {
            session,
            output,
            readers,
            socket_error: Mutex::new(None),
        }
    }

    pub(crate) async fn stage<T>(
        &self,
        name: &str,
        started: Instant,
        operation: impl Future<Output = Result<T, MirrorError>>,
    ) -> Result<T, MirrorError> {
        *self
            .socket_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        let exited = async {
            match self.session.wait().await {
                Ok(code) => format!("server exited (status {code:?})"),
                Err(error) => format!("server shell ended: {error}"),
            }
        };
        let result =
            startup_stage(name, started, started + STARTUP_TIMEOUT, operation, exited).await;
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                // Completion is published after the shell reader queued its
                // last output. Give the drain tasks a bounded chance to finish.
                if self.session.is_finished() {
                    let _ = timeout(Duration::from_millis(100), async {
                        while self.readers.iter().any(|reader| !reader.is_finished()) {
                            sleep(Duration::from_millis(1)).await;
                        }
                    })
                    .await;
                }
                let socket_error = self
                    .socket_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let error = match socket_error.as_ref() {
                    Some(last) => {
                        MirrorError::Startup(format!("{error}; last socket error: {last}"))
                    }
                    None => error,
                };
                let output = self
                    .output
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let output = String::from_utf8_lossy(&output);
                if output.trim().is_empty() {
                    Err(error)
                } else {
                    Err(MirrorError::Startup(format!(
                        "{error}; server log: {}",
                        output.trim()
                    )))
                }
            }
        }
    }

    pub(crate) async fn cancel(&self) -> Result<(), MirrorError> {
        timeout(Duration::from_secs(2), self.session.cancel())
            .await
            .map_err(|_| MirrorError::Startup("server cancellation timed out".to_owned()))?
            .map_err(MirrorError::from)
    }

    pub(crate) fn record_socket_error(&self, error: &impl ToString) {
        *self
            .socket_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error.to_string());
    }
}

impl Drop for ScreenServer {
    fn drop(&mut self) {
        for reader in &self.readers {
            reader.abort();
        }
    }
}

fn append_log(output: &mut Vec<u8>, chunk: &[u8]) {
    let chunk = &chunk[chunk.len().saturating_sub(LOG_LIMIT)..];
    let excess = (output.len() + chunk.len()).saturating_sub(LOG_LIMIT);
    output.drain(..excess);
    output.extend_from_slice(chunk);
}

async fn startup_stage<T>(
    name: &str,
    started: Instant,
    deadline: Instant,
    operation: impl Future<Output = Result<T, MirrorError>>,
    exited: impl Future<Output = String>,
) -> Result<T, MirrorError> {
    let reason = tokio::select! {
        biased;
        reason = exited => reason,
        result = timeout_at(deadline, operation) => match result {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => error.to_string(),
            Err(_) => "startup deadline exceeded".to_owned(),
        },
    };
    Err(MirrorError::Startup(format!(
        "stage={name}, elapsed_ms={}: {reason}",
        started.elapsed().as_millis()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adb_client::AdbClient;
    use adb_shell::{ShellOptions, open_shell};
    use std::future::pending;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    // Exercise the actual shell framing and bounded output channels. More than
    // 16 stderr packets would block process completion without active drains.
    async fn shell_fixture(flood_and_exit: bool) -> (AdbClient, ScreenServer, JoinHandle<()>) {
        async fn request(socket: &mut TcpStream) -> String {
            let mut size = [0; 4];
            socket.read_exact(&mut size).await.expect("request length");
            let len = usize::from_str_radix(std::str::from_utf8(&size).expect("hex"), 16)
                .expect("length");
            let mut bytes = vec![0; len];
            socket.read_exact(&mut bytes).await.expect("request");
            String::from_utf8(bytes).expect("UTF-8 request")
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("loopback");
        let address = listener.local_addr().expect("address");
        let task = tokio::spawn(async move {
            for (query, value) in [
                ("host:devices-l", "test\tdevice transport_id:7\n"),
                ("host-transport-id:7:features", "shell_v2"),
            ] {
                let (mut socket, _) = listener.accept().await.expect("query connection");
                assert_eq!(request(&mut socket).await, query);
                socket
                    .write_all(format!("OKAY{:04x}{value}", value.len()).as_bytes())
                    .await
                    .expect("query response");
            }
            let (mut socket, _) = listener.accept().await.expect("shell connection");
            assert_eq!(request(&mut socket).await, "host:transport-id:7");
            socket.write_all(b"OKAY").await.expect("transport response");
            assert!(request(&mut socket).await.starts_with("shell,v2,raw:"));
            socket.write_all(b"OKAY").await.expect("shell response");
            if flood_and_exit {
                for index in 0..64 {
                    let payload = format!("diagnostic {index}\n");
                    let mut frame = vec![if index % 2 == 0 { 1 } else { 2 }];
                    frame.extend_from_slice(
                        &u32::try_from(payload.len())
                            .expect("fixture size")
                            .to_le_bytes(),
                    );
                    frame.extend_from_slice(payload.as_bytes());
                    socket.write_all(&frame).await.expect("shell output");
                }
                socket
                    .write_all(&[3, 1, 0, 0, 0, 1])
                    .await
                    .expect("exit packet");
            }
            let mut byte = [0];
            assert_eq!(socket.read(&mut byte).await.expect("closed stream"), 0);
        });
        let client = AdbClient::connect_server(address, "test")
            .await
            .expect("mock connection");
        let session = open_shell(&client, "test", ShellOptions::default())
            .await
            .expect("mock shell");
        (client, ScreenServer::new(session), task)
    }

    #[tokio::test]
    async fn drains_both_channels_and_reports_exit_with_final_logs() {
        let (_client, server, task) = shell_fixture(true).await;
        let error = timeout(
            Duration::from_secs(2),
            server.stage::<()>("video socket", Instant::now(), pending()),
        )
        .await
        .expect("draining must not deadlock")
        .expect_err("process exits")
        .to_string();
        assert!(
            error.contains("Some(1)")
                && error.contains("diagnostic 62")
                && error.contains("diagnostic 63"),
            "{error}"
        );
        server.cancel().await.expect("cancel exited shell");
        timeout(Duration::from_secs(1), task)
            .await
            .expect("socket closed")
            .expect("fixture");
    }

    #[tokio::test]
    async fn cancel_and_drop_release_shell_socket_and_reader_tasks() {
        let (_client, server, task) = shell_fixture(false).await;
        server.cancel().await.expect("cancel running shell");
        server.cancel().await.expect("cancel is idempotent");
        drop(server);
        timeout(Duration::from_secs(1), task)
            .await
            .expect("socket closed")
            .expect("fixture");
    }

    #[tokio::test]
    async fn dropping_a_pending_startup_releases_its_shell_socket() {
        let (_client, server, task) = shell_fixture(false).await;
        drop(server);
        timeout(Duration::from_secs(1), task)
            .await
            .expect("aborted readers must release their session references")
            .expect("fixture");
    }

    #[tokio::test]
    async fn deadline_covers_an_open_request_that_never_returns() {
        let started = Instant::now();
        let result = startup_stage::<()>(
            "video socket",
            started,
            started + Duration::from_millis(20),
            pending(),
            pending(),
        )
        .await;
        let error = result
            .expect_err("stalled ADB request must time out")
            .to_string();
        assert!(error.contains("stage=video socket") && error.contains("deadline exceeded"));
    }

    #[tokio::test]
    async fn second_stage_uses_the_original_deadline() {
        let started = Instant::now() - Duration::from_secs(1);
        let result = startup_stage::<()>(
            "video header",
            started,
            started + Duration::from_millis(20),
            pending(),
            pending(),
        )
        .await;
        assert!(
            result
                .expect_err("spent budget must not reset")
                .to_string()
                .contains("stage=video header")
        );
    }

    #[tokio::test]
    async fn process_exit_interrupts_a_pending_connection() {
        let started = Instant::now();
        let result = startup_stage::<()>(
            "control socket",
            started,
            started + STARTUP_TIMEOUT,
            pending(),
            async { "server exited (status Some(1))".to_owned() },
        )
        .await;
        let error = result
            .expect_err("early exit must be reported immediately")
            .to_string();
        assert!(error.contains("control socket") && error.contains("Some(1)"));
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn log_tail_is_bounded_even_for_an_oversized_chunk() {
        let mut log = vec![b'a'; LOG_LIMIT];
        append_log(&mut log, &[b'b'; 4]);
        assert_eq!(log.len(), LOG_LIMIT);
        assert_eq!(&log[LOG_LIMIT - 4..], b"bbbb");
        append_log(&mut log, &vec![b'c'; LOG_LIMIT + 20]);
        assert_eq!(log, vec![b'c'; LOG_LIMIT]);
    }
}
