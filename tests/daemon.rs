use std::time::Duration;
use tokio::{net::TcpListener, process::Command, time::timeout};

fn daemon(engine: &str, address: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rewindlyd"));
    cmd.args(["--db-type", engine, "--http-addr", address])
        .kill_on_drop(true);
    cmd
}

#[tokio::test]
async fn occupied_http_address_fails_startup() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    for engine in ["mysql", "postgres", "sqlite"] {
        let result = timeout(
            Duration::from_secs(10),
            daemon(engine, &listener.local_addr()?.to_string()).output(),
        )
        .await??;
        assert_eq!(result.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&result.stderr).contains(&format!(
            "Failed to bind HTTP listener at {}",
            listener.local_addr()?
        )));
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_exits_cleanly_on_signals() -> anyhow::Result<()> {
    for signal in ["-INT", "-TERM"] {
        let address = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
        let mut child = daemon("sqlite", &address.to_string()).spawn()?;
        timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(response) = reqwest::get(format!("http://{address}/")).await {
                    assert_eq!(response.status(), 404);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        assert!(Command::new("kill")
            .args([signal, &child.id().unwrap().to_string()])
            .status()
            .await?
            .success());
        assert!(timeout(Duration::from_secs(10), child.wait())
            .await??
            .success());
    }
    Ok(())
}
