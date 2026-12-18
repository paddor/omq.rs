use super::*;
use futures::FutureExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn dropping_a_local_session_closes_both_peer_directions() {
    let (client, mut server) = Buffers::default().local_pair(Buffers::default());
    drop(client);
    assert_eq!(server.read(&mut [0; 1]).now_or_never().unwrap().unwrap(), 0);
    assert_eq!(
        server.write(&[1]).await.unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
}

#[tokio::test]
async fn local_buffers_bound_each_direction_and_resume_after_reads() {
    let client_options = omq_proto::Options::default()
        .send_buffer_size(17)
        .recv_buffer_size(23);
    let server_options = omq_proto::Options::default()
        .send_buffer_size(31)
        .recv_buffer_size(11);
    let (mut client, mut server) =
        Buffers::from(&client_options).local_pair(Buffers::from(&server_options));
    assert_eq!(client.write(&[1; 100]).await.unwrap(), 11);
    assert_eq!(server.write(&[2; 100]).await.unwrap(), 23);
    assert!(client.write(&[3]).now_or_never().is_none());
    assert!(server.write(&[4]).now_or_never().is_none());
    let mut received = [0; 23];
    server.read_exact(&mut received[..11]).await.unwrap();
    assert_eq!(&received[..11], &[1; 11]);
    client.read_exact(&mut received).await.unwrap();
    assert_eq!(received, [2; 23]);
    assert_eq!(client.write(&[3; 100]).await.unwrap(), 11);
    assert_eq!(server.write(&[4; 100]).await.unwrap(), 23);
}

#[tokio::test]
async fn zero_and_unset_local_buffers_use_the_bounded_default() {
    for options in [
        omq_proto::Options::default(),
        omq_proto::Options::default()
            .send_buffer_size(0)
            .recv_buffer_size(0),
    ] {
        let buffers = Buffers::from(&options);
        let (mut client, _server) = buffers.local_pair(buffers);
        assert_eq!(client.write(&vec![0; 128 * 1024]).await.unwrap(), 64 * 1024);
        assert!(client.write(&[1]).now_or_never().is_none());
    }
}
