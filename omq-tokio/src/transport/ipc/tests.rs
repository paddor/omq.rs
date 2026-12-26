use super::*;
use crate::transport::Transport;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[cfg(unix)]
fn temp_ipc(name: &str) -> Endpoint {
    let short_name: String = name.chars().take(8).collect();
    let path = std::path::PathBuf::from(format!(
        "/tmp/omq-ipc-{short_name}-{}.sock",
        std::process::id()
    ));

    Endpoint::Ipc(IpcPath::Filesystem(path))
}

#[cfg(target_os = "windows")]
fn temp_ipc(name: &str) -> Endpoint {
    Endpoint::Ipc(IpcPath::NamedPipe(format!(
        "omq-pipe-{name}-{}",
        std::process::id()
    )))
}

/// The peer reads everything and then the end, and can still answer.
#[tokio::test]
async fn each_side_ends_its_output_alone() {
    // More than the buffers hold.
    let body = vec![7; 3 << 20];
    let endpoint = temp_ipc("ends");
    let mut listener = IpcTransport::bind(&endpoint).await.unwrap();
    let dial = tokio::spawn(async move { IpcTransport::connect(&endpoint).await });
    let (mut server, _) = listener.accept().await.unwrap();
    let mut client = dial.await.unwrap().unwrap();

    let exchange = async {
        for direction in 0..2 {
            let (from, to) = if direction == 0 {
                (&mut client, &mut server)
            } else {
                (&mut server, &mut client)
            };
            let send = async {
                from.write_all(&body).await.unwrap();
                from.shutdown().await.unwrap();
            };
            let mut received = Vec::new();
            let ((), end) = tokio::join!(send, to.read_to_end(&mut received));
            end.unwrap();
            assert!(received == body, "direction {direction}");
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), exchange)
        .await
        .expect("a side does not see the end of the other's output");
}

/// Listeners of older versions have pipes that cannot pass on an end.
#[cfg(target_os = "windows")]
#[tokio::test]
async fn a_pipe_without_messages_still_connects() {
    let name = format!("omq-pipe-bytes-{}", std::process::id());
    let path = format!(r"\\.\pipe\{name}");
    let mut pipe = ServerOptions::new().create(&path).unwrap();
    let listen = async {
        // It accepts again after the first try, which does not get far.
        loop {
            let mut data = [0; 5];
            if pipe.connect().await.is_ok() && pipe.read_exact(&mut data).await.is_ok() {
                pipe.write_all(&data).await.unwrap();
                break;
            }
            pipe = ServerOptions::new().create(&path).unwrap();
        }
    };
    let dial = async {
        let endpoint = Endpoint::Ipc(IpcPath::NamedPipe(name));
        let mut client = IpcTransport::connect(&endpoint).await.unwrap();
        client.write_all(b"hello").await.unwrap();
        let mut data = [0; 5];
        client.read_exact(&mut data).await.unwrap();
        data
    };

    let both = async { tokio::join!(dial, listen) };
    let (data, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), both)
        .await
        .expect("no connection to a pipe without messages");

    assert_eq!(&data, b"hello");
}

/// The listener removes its socket file on drop. A relative path must
/// still name that file after the process changes its directory.
#[cfg(unix)]
#[test]
fn socket_file_keeps_an_absolute_path() {
    // One `..` per level of the working directory reaches the root.
    let depth = std::env::current_dir().unwrap().components().count();
    let relative = std::path::PathBuf::from(format!(
        "{}tmp/omq-ipc-relative-{}.sock",
        "../".repeat(depth),
        std::process::id()
    ));
    if relative.as_os_str().len() >= 100 {
        // Too long for a socket address from this directory.
        return;
    }
    let listener = std::os::unix::net::UnixListener::bind(&relative).unwrap();

    let file = SocketFile::new(&relative).unwrap();

    assert!(file.path.is_absolute());
    drop(listener);
    file.remove_if_unchanged();
    assert!(!relative.exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn abstract_connect_to_a_full_backlog_fails_without_blocking() {
    use std::os::unix::ffi::OsStrExt;

    let name = format!("omq-ipc-backlog-{}", std::process::id());
    let mut raw = vec![0];
    raw.extend_from_slice(name.as_bytes());
    let addr = socket2::SockAddr::unix(std::ffi::OsStr::from_bytes(&raw)).unwrap();
    // Backlog 0 holds one pending connection, and nothing accepts.
    let listener =
        socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None).unwrap();
    listener.bind(&addr).unwrap();
    listener.listen(0).unwrap();
    let queued = connect_abstract_unix(&name).unwrap();

    let attempt = tokio::task::spawn_blocking(move || connect_abstract_unix(&name).map(drop));
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), attempt).await;
    // Closing the listener releases a connect still blocked on the backlog.
    drop(listener);
    drop(queued);
    let result = outcome
        .expect("connect blocked on the full backlog")
        .unwrap();
    assert!(result.is_err(), "the backlog had no room");
}

#[cfg(unix)]
#[tokio::test]
async fn bind_connect_accept_roundtrip() {
    let ep = temp_ipc("basic");
    let mut listener = IpcTransport::bind(&ep).await.unwrap();
    let ep2 = ep.clone();
    let connect = tokio::spawn(async move { IpcTransport::connect(&ep2).await });

    let (mut server_side, peer) = listener.accept().await.unwrap();
    let mut client_side = connect.await.unwrap().unwrap();
    assert!(matches!(peer, PeerIdent::Path(_)));

    client_side.write_all(b"hello").await.unwrap();
    let mut buf = [0u8; 5];
    server_side.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hello");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn abstract_bind_connect_roundtrip() {
    // Random suffix avoids cross-test collisions in the abstract namespace.
    let name = format!(
        "omq-ipc-abs-{}-{}",
        std::process::id(),
        rand::random::<u32>()
    );
    let ep = Endpoint::Ipc(IpcPath::Abstract(name));
    let mut listener = IpcTransport::bind(&ep).await.unwrap();
    let ep2 = ep.clone();
    let connect = tokio::spawn(async move { IpcTransport::connect(&ep2).await });

    let (mut server_side, peer) = listener.accept().await.unwrap();
    let mut client_side = connect.await.unwrap().unwrap();

    match peer {
        PeerIdent::Path(p) => assert!(p.starts_with('@')),
        other => panic!("expected abstract peer ident, got {other:?}"),
    }

    client_side.write_all(b"abstract").await.unwrap();
    let mut buf = [0u8; 8];
    server_side.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"abstract");
}

#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn abstract_rejected_off_linux() {
    #[cfg(unix)]
    {
        let ep = Endpoint::Ipc(IpcPath::Abstract("foo".into()));
        assert!(matches!(
            IpcTransport::bind(&ep).await,
            Err(Error::UnsupportedScheme(_))
        ));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn bind_cleans_up_stale_socket() {
    let ep = temp_ipc("stale");
    // First bind creates the socket file.
    {
        let _l = IpcTransport::bind(&ep).await.unwrap();
    }

    // Drop removed the file. Re-bind should still succeed.
    let _l = IpcTransport::bind(&ep).await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn listener_drop_removes_socket_file() {
    let ep = temp_ipc("drop");
    let path = match &ep {
        Endpoint::Ipc(IpcPath::Filesystem(p)) => p.clone(),
        _ => unreachable!(),
    };

    {
        let _l = IpcTransport::bind(&ep).await.unwrap();
        assert!(path.exists());
    }

    assert!(!path.exists(), "drop should have removed the socket file");
}

#[cfg(target_os = "windows")]
#[tokio::test]
async fn windows_named_pipe_bind_connect_roundtrip() {
    let name = format!("omq-pipe-{}-{}", std::process::id(), rand::random::<u32>());
    let ep = Endpoint::Ipc(IpcPath::NamedPipe(name));

    // Bind server
    let mut listener = IpcTransport::bind(&ep).await.unwrap();

    // Connect client in background
    let ep2 = ep.clone();
    let connect = tokio::spawn(async move { IpcTransport::connect(&ep2).await });

    // Accept connection
    let (mut server_side, peer) = listener.accept().await.unwrap();
    let mut client_side = connect.await.unwrap().unwrap();

    // Verify peer identity contains the pipe name
    assert!(matches!(peer, PeerIdent::Path(_)));

    // Roundtrip data
    client_side.write_all(b"windows").await.unwrap();
    let mut buf = [0u8; 7];
    server_side.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"windows");
}

#[cfg(target_os = "windows")]
#[tokio::test]
async fn windows_named_pipe_accepts_concurrent_clients() {
    let name = format!("omq-pipe-{}-{}", std::process::id(), rand::random::<u32>());
    let ep = Endpoint::Ipc(IpcPath::NamedPipe(name));
    let mut listener = IpcTransport::bind(&ep).await.unwrap();

    let ep1 = ep.clone();
    let ep2 = ep.clone();
    let connect1 = tokio::spawn(async move { IpcTransport::connect(&ep1).await });
    let connect2 = tokio::spawn(async move { IpcTransport::connect(&ep2).await });

    let (mut server1, _) = listener.accept().await.unwrap();
    let (mut server2, _) = listener.accept().await.unwrap();
    let mut client1 = connect1.await.unwrap().unwrap();
    let mut client2 = connect2.await.unwrap().unwrap();

    client1.write_all(b"hello").await.unwrap();
    client2.write_all(b"hello").await.unwrap();

    let mut buf1 = [0u8; 5];
    let mut buf2 = [0u8; 5];
    server1.read_exact(&mut buf1).await.unwrap();
    server2.read_exact(&mut buf2).await.unwrap();

    assert_eq!(&buf1, b"hello");
    assert_eq!(&buf2, b"hello");
}

#[cfg(target_os = "windows")]
#[tokio::test]
async fn windows_pipe_name_in_error() {
    // Invalid pipe name should be rejected at parse time
    let result: Result<Endpoint> = "ipc://CON".parse();
    assert!(result.is_err());
}
/// Nonblocking connects to `path` that a listener which never accepts takes
/// before its queue is full, up to 64.
#[cfg(target_os = "linux")]
fn connects_until_the_queue_is_full(path: &Path) -> usize {
    let addr = socket2::SockAddr::unix(path).unwrap();
    let mut held = Vec::new();

    while held.len() < 64 {
        let socket =
            socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None).unwrap();
        socket.set_nonblocking(true).unwrap();
        if socket.connect(&addr).is_err() {
            break;
        }
        held.push(socket);
    }

    held.len()
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn filesystem_listener_queues_its_backlog() {
    let ep = temp_ipc("backlog");
    let Endpoint::Ipc(IpcPath::Filesystem(path)) = &ep else {
        unreachable!("temp_ipc is a filesystem endpoint");
    };
    let _listener = IpcTransport::bind_with_backlog(&ep, 2).await.unwrap();

    // Linux queues one connection past the backlog.
    assert_eq!(connects_until_the_queue_is_full(path), 3);
}
