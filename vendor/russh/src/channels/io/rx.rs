use std::borrow::BorrowMut;
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

use tokio::io::AsyncRead;

use super::{ChannelMsg, ChannelReadHalf};

#[derive(Debug)]
pub struct ChannelRx<R> {
    channel: R,
    buffer: Option<(ChannelMsg, usize)>,

    ext: Option<u32>,
}

impl<R> ChannelRx<R> {
    pub fn new(channel: R, ext: Option<u32>) -> Self {
        Self {
            channel,
            buffer: None,
            ext,
        }
    }
}

impl<R> AsyncRead for ChannelRx<R>
where
    R: BorrowMut<ChannelReadHalf> + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let (msg, mut idx) = match self.buffer.take() {
            Some(msg) => msg,
            None => match ready!(self.channel.borrow_mut().receiver.poll_recv(cx)) {
                Some(msg) => (msg, 0),
                None => return Poll::Ready(Ok(())),
            },
        };

        match (&msg, self.ext) {
            (ChannelMsg::Data { data }, None) => {
                let readable = buf.remaining().min(data.len() - idx);

                // Clamped to maximum `buf.remaining()` and `data.len() - idx` with `.min`
                #[allow(clippy::indexing_slicing)]
                buf.put_slice(&data[idx..idx + readable]);
                idx += readable;

                if idx != data.len() {
                    self.buffer = Some((msg, idx));
                }

                Poll::Ready(Ok(()))
            }
            (ChannelMsg::ExtendedData { data, ext }, Some(target)) if *ext == target => {
                let readable = buf.remaining().min(data.len() - idx);

                // Clamped to maximum `buf.remaining()` and `data.len() - idx` with `.min`
                #[allow(clippy::indexing_slicing)]
                buf.put_slice(&data[idx..idx + readable]);
                idx += readable;

                if idx != data.len() {
                    self.buffer = Some((msg, idx));
                }

                Poll::Ready(Ok(()))
            }
            (ChannelMsg::Eof | ChannelMsg::Close, _) => {
                // Both SSH CHANNEL_EOF and CHANNEL_CLOSE terminate the peer's
                // write side. CHANNEL_CLOSE is not guaranteed to be preceded by
                // CHANNEL_EOF; treating it as an unrelated message would leave
                // readers pending (and repeatedly self-waking) forever.
                self.channel.borrow_mut().receiver.close();

                Poll::Ready(Ok(()))
            }
            _ => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn channel_close_is_reported_as_eof() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let mut reader = ChannelRx::new(ChannelReadHalf { receiver }, None);
        sender.send(ChannelMsg::Close).await.expect("queue close message");

        let mut byte = [0_u8; 1];
        let read = tokio::time::timeout(std::time::Duration::from_millis(100), reader.read(&mut byte))
            .await
            .expect("CHANNEL_CLOSE must not leave the reader pending");
        assert_eq!(read.expect("reading a closed channel must succeed"), 0);
    }

    #[tokio::test]
    async fn channel_close_preserves_data_queued_before_close() {
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let mut reader = ChannelRx::new(ChannelReadHalf { receiver }, None);
        sender
            .send(ChannelMsg::Data {
                data: bytes::Bytes::from_static(b"before-close"),
            })
            .await
            .expect("queue channel data");
        sender.send(ChannelMsg::Close).await.expect("queue close message");

        let mut received = Vec::new();
        tokio::time::timeout(std::time::Duration::from_millis(100), reader.read_to_end(&mut received))
            .await
            .expect("reader must drain queued data and then observe close")
            .expect("reading through close must succeed");
        assert_eq!(received, b"before-close");
    }

    #[tokio::test]
    async fn channel_eof_is_reported_as_eof() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let mut reader = ChannelRx::new(ChannelReadHalf { receiver }, None);
        sender.send(ChannelMsg::Eof).await.expect("queue EOF message");

        let mut byte = [0_u8; 1];
        let read = tokio::time::timeout(std::time::Duration::from_millis(100), reader.read(&mut byte))
            .await
            .expect("CHANNEL_EOF must not leave the reader pending");
        assert_eq!(read.expect("reading EOF must succeed"), 0);
    }
}
