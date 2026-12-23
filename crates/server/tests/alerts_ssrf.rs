#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use candlewire_server::alerts::{
    check_webhook_shape, is_public_ip, resolve_public, webhook_client, AlertError,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

#[test]
fn private_and_special_addresses_are_not_public() {
    for s in [
        "127.0.0.1",
        "127.8.8.8",
        "10.0.0.5",
        "172.16.0.1",
        "172.31.255.255",
        "192.168.1.1",
        "169.254.169.254",
        "0.0.0.0",
        "100.64.0.1",
        "100.127.255.255",
        "224.0.0.1",
        "255.255.255.255",
        "198.18.0.1",
        "192.0.2.1",
        "198.51.100.7",
        "203.0.113.9",
        "240.0.0.1",
        "192.0.0.8",
        "::1",
        "::",
        "fe80::1",
        "fc00::1",
        "fd12:3456::1",
        "ff02::1",
        "::ffff:127.0.0.1",
        "::ffff:10.1.2.3",
        "::ffff:169.254.169.254",
        "64:ff9b::7f00:1",
        "2002:7f00:1::1",
        "2001:db8::1",
        "fec0::1",
        "100::1",
        "2001::1",
        "2001:10::1",
        "2001:1ff:ffff::1",
        "3fff::1",
        "::1.2.3.4",
        "::7f00:1",
    ] {
        assert!(!is_public_ip(ip(s)), "{s} must not be reachable");
    }
}

#[test]
fn ordinary_public_addresses_are_allowed() {
    for s in [
        "8.8.8.8",
        "1.1.1.1",
        "93.184.216.34",
        "172.32.0.1",
        "100.128.0.1",
        "2606:4700:4700::1111",
        "2a00:1450:4001::1",
        "2001:4860:4860::8888",
        "::ffff:8.8.8.8",
    ] {
        assert!(is_public_ip(ip(s)), "{s} is public");
    }
}

#[test]
fn webhook_addresses_are_checked_for_shape() {
    for bad in [
        "ftp://example.com/x",
        "file:///etc/passwd",
        "javascript:alert(1)",
        "http://user:pass@example.com/",
        "http://localhost/hook",
        "http://app.localhost/hook",
        "http://printer.local/x",
        "http://metadata.internal/x",
        "http://127.0.0.1:8080/",
        "http://[::1]/",
        "http://10.0.0.1/",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::ffff:192.168.0.1]/",
        "not a url",
        "",
    ] {
        assert!(
            matches!(check_webhook_shape(bad), Err(AlertError::BadUrl(_))),
            "{bad:?} must be refused"
        );
    }
    assert!(check_webhook_shape("https://hooks.example.com/abc?x=1").is_ok());
    assert!(
        check_webhook_shape(&format!("https://example.com/{}", "a".repeat(400))).is_err(),
        "too long"
    );
}

#[tokio::test]
async fn resolving_a_private_literal_is_refused_and_a_public_literal_passes() {
    let private = check_webhook_shape("http://8.8.8.8/").unwrap();
    assert!(resolve_public(&private).await.is_ok());
    // A name that points to a private address is refused at resolve time. `localhost` is already refused by shape,
    // so use the literal forms that bypass the shape check through a decimal or hex spelling.
    for text in [
        "http://2130706433/",
        "http://0x7f.0.0.1/",
        "http://017700000001/",
        "http://127.1/",
    ] {
        match check_webhook_shape(text) {
            Err(_) => {}
            Ok(url) => assert!(
                resolve_public(&url).await.is_err(),
                "{text} must not resolve to a public address"
            ),
        }
    }
}

#[test]
fn a_host_that_is_written_in_a_tricky_way_is_still_checked() {
    for url in [
        "http://localhost./hook",
        "http://LOCALHOST/hook",
        "http://[fec0::1]/hook",
        "http://[::ffff:127.0.0.1]/hook",
        "http://[100::1]/hook",
        "http://2130706433/hook",
        "http://0x7f.0.0.1/hook",
        "http://127.1/hook",
        "https://printer.local./hook",
    ] {
        assert!(check_webhook_shape(url).is_err(), "{url} must be refused");
    }
    assert!(check_webhook_shape("https://[2606:4700:4700::1111]/hook").is_ok());
}

/// Answers every connection with 204 and counts them.
async fn small_server() -> (std::net::SocketAddr, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            seen.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 2048];
            let _ = socket.read(&mut buf).await;
            let _ = socket
                .write_all(b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n")
                .await;
        }
    });
    (addr, calls)
}

/// The proxy variables are read from the environment, so the check runs in a process of its own.
#[tokio::test]
async fn a_proxy_from_the_environment_does_not_get_the_webhook() {
    let (hook, hook_calls) = small_server().await;
    let (proxy, proxy_calls) = small_server().await;
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "webhook_call_for_the_proxy_test"])
        .env("CW_TEST_HOOK", hook.to_string())
        .env("HTTP_PROXY", format!("http://{proxy}"))
        .env("http_proxy", format!("http://{proxy}"))
        .env("ALL_PROXY", format!("http://{proxy}"))
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .status()
        .await
        .unwrap();
    assert!(status.success());
    assert_eq!(proxy_calls.load(Ordering::SeqCst), 0, "the proxy was used");
    assert_eq!(hook_calls.load(Ordering::SeqCst), 1, "the pinned address");
}

/// Does nothing on its own; the test above starts it with the variables set.
#[tokio::test]
async fn webhook_call_for_the_proxy_test() {
    let Ok(hook) = std::env::var("CW_TEST_HOOK") else {
        return;
    };
    let addr: std::net::SocketAddr = hook.parse().unwrap();
    candlewire_server::install_crypto();
    let client = webhook_client(Some("hooks.example.com"), addr).unwrap();
    let url = format!("http://hooks.example.com:{}/hook", addr.port());
    let answer = client.post(url).body("{}").send().await.unwrap();
    assert_eq!(answer.status().as_u16(), 204);
}
