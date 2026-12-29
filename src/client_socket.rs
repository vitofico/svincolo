use std::{
    future::Future,
    io::{self, IoSlice},
    net::Shutdown,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use futures_util::FutureExt;
use socket2::{SockRef, TcpKeepalive};
use tokio::{
    io::{AsyncRead, AsyncWrite, Interest, ReadBuf, Ready},
    net::TcpStream,
    time::{Sleep, sleep},
};

/// How long a client may leave a pending answer unread. Same as the idle
/// limit for provider streams.
pub const WRITE_STALL: Duration = Duration::from_secs(120);
const KEEPALIVE: TcpKeepalive = TcpKeepalive::new()
    .with_time(Duration::from_secs(60))
    .with_interval(Duration::from_secs(10));

// Hyper owns the I/O. Admission can observe the same socket without reading
// into the HTTP stream or duplicating its file descriptor.
#[derive(Clone)]
pub struct ClientSocket(Arc<TcpStream>);

impl ClientSocket {
    pub fn new(stream: TcpStream) -> Self {
        // Notice a peer that vanished without closing the connection.
        let _ = SockRef::from(&stream).set_tcp_keepalive(&KEEPALIVE);
        // Send each streamed piece at once, even while the client has yet to
        // acknowledge the last one.
        let _ = stream.set_nodelay(true);
        Self(Arc::new(stream))
    }

    pub fn is_closed(&self) -> bool {
        self.0
            .ready(Interest::READABLE | Interest::ERROR)
            .now_or_never()
            .is_some_and(closed)
    }

    pub async fn closed(&self) {
        // On Linux priority interest includes read-closed events without
        // waking for ordinary readable bytes.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let interest = Interest::PRIORITY;
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let interest = Interest::READABLE;
        while !closed(self.0.ready(interest | Interest::ERROR).await) {
            // Pending bytes can leave readiness set. Let Hyper consume them
            // or observe a later close without spinning on the readiness flag.
            sleep(Duration::from_millis(20)).await;
        }
    }

    fn poll_write_ready(
        &self,
        cx: &mut Context<'_>,
        write: impl Fn(&TcpStream) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.0.poll_write_ready(cx))?;
            match write(&self.0) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return Poll::Ready(result),
            }
        }
    }
}

fn closed(event: io::Result<Ready>) -> bool {
    event.map_or(true, |ready| ready.is_read_closed() || ready.is_error())
}

/// Hyper's side of the connection. The provider's answer is read only while
/// the client accepts it, so no provider timeout fires for a client that
/// stopped reading. Failing the write frees the slots the request holds.
pub struct ClientStream {
    socket: ClientSocket,
    limit: Duration,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl ClientStream {
    pub fn new(socket: ClientSocket, limit: Duration) -> Self {
        Self {
            socket,
            limit,
            stalled: None,
        }
    }

    fn poll_progress(
        &mut self,
        cx: &mut Context<'_>,
        write: impl Fn(&TcpStream) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        let result = self.socket.poll_write_ready(cx, write);
        if result.is_ready() {
            self.stalled = None;
            return result;
        }
        let limit = self.limit;
        let stalled = self.stalled.get_or_insert_with(|| Box::pin(sleep(limit)));
        ready!(stalled.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl AsyncRead for ClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            ready!(self.socket.0.poll_read_ready(cx))?;
            match self.socket.0.try_read_buf(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return Poll::Ready(result.map(|_| ())),
            }
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_progress(cx, |socket| socket.try_write(buf))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_progress(cx, |socket| socket.try_write_vectored(bufs))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(SockRef::from(self.socket.0.as_ref()).shutdown(Shutdown::Write))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        time::timeout,
    };

    #[tokio::test]
    async fn observes_read_closure_without_consuming_pending_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let socket = ClientSocket::new(stream);
        // Streamed pieces must not wait for the client's acknowledgements.
        assert!(socket.0.nodelay().unwrap());
        let payload = [42; 512];
        peer.write_all(&payload).await.unwrap();
        assert!(
            timeout(Duration::from_millis(50), socket.closed())
                .await
                .is_err()
        );
        drop(peer);
        timeout(Duration::from_secs(2), socket.closed())
            .await
            .unwrap();
        assert!(socket.is_closed());
        let mut remaining = [0; 512];
        ClientStream::new(socket, WRITE_STALL)
            .read_exact(&mut remaining)
            .await
            .unwrap();
        assert_eq!(remaining, payload);
    }

    #[tokio::test]
    async fn drops_the_answer_of_a_client_that_stopped_reading_but_not_of_a_slow_one() {
        use axum::body::{Body, Bytes};
        use hyper::{server::conn::http1, service::service_fn};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;

        const LIMIT: Duration = Duration::from_millis(600);
        for slow in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            // A small buffer makes every read of the slow client visible.
            SockRef::from(&stream)
                .set_send_buffer_size(64 * 1024)
                .unwrap();
            let stream = ClientStream::new(ClientSocket::new(stream), LIMIT);
            let service = service_fn(|_| async {
                let chunk = Bytes::from_static(&[b'x'; 64 * 1024]);
                let endless =
                    futures_util::stream::repeat_with(move || Ok::<_, io::Error>(chunk.clone()));
                Ok::<_, Infallible>(hyper::Response::new(Body::from_stream(endless)))
            });
            // The connection owns the answer and with it every slot.
            let mut connection =
                tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
            client
                .write_all(b"GET / HTTP/1.1\r\nhost: test\r\n\r\n")
                .await
                .unwrap();
            if slow {
                let mut buffer = vec![0; 512 * 1024];
                for _ in 0..10 {
                    client.read_exact(&mut buffer).await.unwrap();
                    assert!(timeout(LIMIT / 3, &mut connection).await.is_err());
                }
            }
            let ended = timeout(LIMIT * 5, connection).await.unwrap().unwrap();
            assert!(ended.is_err());
        }
    }
}
