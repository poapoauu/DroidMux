#![cfg(all(feature = "shell", feature = "sync", feature = "screenshot"))]
//! Opt-in read-only smoke test through a device already owned by an ADB server.
use droidmux::{
    client::{AdbClient, server::list_devices},
    screenshot::capture_png,
    shell::execute,
    sync::list_directory,
};
use std::{net::SocketAddr, time::Duration};

#[tokio::test]
#[ignore = "requires DROIDMUX_LIVE_ADB_SERVER_SERIAL and an existing local ADB server"]
async fn shared_server_shell_sync_screenshot_and_external_connection_survive()
-> Result<(), Box<dyn std::error::Error>> {
    let serial = std::env::var("DROIDMUX_LIVE_ADB_SERVER_SERIAL")?;
    let address: SocketAddr = "127.0.0.1:5037".parse()?;
    tokio::time::timeout(Duration::from_secs(30), async {
        let client = AdbClient::connect_server(address, &serial).await?;
        // A second logical client shares the same device transport.
        let sibling = AdbClient::connect_server(address, &serial).await?;
        let (shell, files, png) = tokio::join!(
            execute(&client, "printf droidmux-shared-ok"),
            list_directory(&client, "/system"),
            capture_png(&client)
        );
        let output = shell?;
        assert_eq!(output.stdout.as_ref(), b"droidmux-shared-ok");
        assert_eq!(output.exit_code, Some(0));
        assert!(!files?.is_empty());
        let png = png?;
        assert!(png.starts_with(b"\x89PNG\r\n\x1a\n"));
        println!(
            "Shared Shell v2 + Sync + PNG capture passed ({} PNG bytes)",
            png.len()
        );
        client.close().await?;
        assert_eq!(
            execute(&sibling, "printf sibling-alive")
                .await?
                .stdout
                .as_ref(),
            b"sibling-alive"
        );
        sibling.close().await?;
        assert!(
            list_devices(address)
                .await?
                .iter()
                .any(|d| d.serial == serial && d.state == "device")
        );
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await??;
    Ok(())
}
