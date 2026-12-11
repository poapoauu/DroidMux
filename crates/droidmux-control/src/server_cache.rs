use std::{sync::LazyLock, time::Duration};

use adb_client::AdbClient;
use adb_shell::{ShellOptions, execute_with_options};
use adb_sync::{TransferOptions, push_bytes_with_options};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use crate::MirrorError;

pub(crate) const SERVER_BYTES: &[u8] = include_bytes!("../resources/scrcpy-server-v4.1");
static SERVER_DIGEST: LazyLock<String> =
    LazyLock::new(|| format!("{:x}", Sha256::digest(SERVER_BYTES)));
static SERVER_PATH: LazyLock<String> = LazyLock::new(|| {
    format!(
        "/data/local/tmp/droidmux-scrcpy-server-v4.1-{}.jar",
        *SERVER_DIGEST
    )
});

pub(crate) fn server_path() -> &'static str {
    &SERVER_PATH
}

pub(crate) fn shell_options(client: &AdbClient) -> ShellOptions {
    ShellOptions {
        use_v2: client.supports_feature("shell_v2"),
        max_output_bytes: Some(SERVER_BYTES.len() + 1024),
        ..ShellOptions::default()
    }
}

// Older Android releases lack sha256sum. Reading back the small JAR keeps
// verification exact on those devices too, without trusting a size marker.
fn cache_matches(stdout: &[u8]) -> bool {
    stdout == SERVER_BYTES
        || std::str::from_utf8(stdout)
            .ok()
            .and_then(|text| text.split_whitespace().next())
            .is_some_and(|digest| digest == *SERVER_DIGEST)
}

pub(crate) async fn ensure_server(client: &AdbClient) -> Result<(), MirrorError> {
    timeout(Duration::from_secs(30), install(client))
        .await
        .map_err(|_| MirrorError::Startup("stage=server cache, deadline exceeded".to_owned()))?
}

async fn install(client: &AdbClient) -> Result<(), MirrorError> {
    let path = server_path();
    let verify = format!(
        "if [ -r {path} ]; then if command -v sha256sum >/dev/null 2>&1; then sha256sum {path}; else cat {path}; fi; fi"
    );
    if let Ok(output) = execute_with_options(client, &verify, shell_options(client)).await {
        if cache_matches(&output.stdout) {
            return Ok(());
        }
    }
    // Concurrent sessions write unique temporary files and publish complete,
    // identical content atomically. No session owns or removes the shared JAR.
    let temporary = format!("{path}.{:016x}.tmp", rand::random::<u64>());
    let result = async {
        push_bytes_with_options(
            client,
            SERVER_BYTES,
            &temporary,
            &TransferOptions {
                file_mode: 0o644,
                ..TransferOptions::default()
            },
            |_| {},
        )
        .await?;
        let output = execute_with_options(
            client,
            &format!("mv -f {temporary} {path} && echo DROIDMUX_INSTALLED"),
            shell_options(client),
        )
        .await?;
        if output.stdout.as_ref() != b"DROIDMUX_INSTALLED\n" {
            return Err(MirrorError::Startup(format!(
                "stage=server cache, publish failed: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )));
        }
        Ok(())
    }
    .await;
    if result.is_err() {
        let _ = timeout(
            Duration::from_secs(1),
            execute_with_options(client, &format!("rm -f {temporary}"), shell_options(client)),
        )
        .await;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_verifies_content_instead_of_size() {
        assert!(cache_matches(SERVER_BYTES));
        assert!(cache_matches(
            format!("{}  {}\n", *SERVER_DIGEST, server_path()).as_bytes()
        ));
        let mut corrupt = SERVER_BYTES.to_vec();
        corrupt[0] ^= 1;
        assert!(!cache_matches(&corrupt));
        assert!(!cache_matches(b""));
        assert!(!cache_matches(b"sha256sum: not found\n"));
    }

    #[test]
    fn path_is_content_addressed_and_shell_safe() {
        assert!(server_path().contains(SERVER_DIGEST.as_str()));
        assert!(
            server_path()
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/.-".contains(&b))
        );
    }
}
