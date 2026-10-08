use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::protocol::Message;

pub struct Connection {
    pub tx: mpsc::Sender<Message>,
    pub rx: mpsc::Receiver<Message>,
}

impl Connection {
    /// Wraps any byte stream (e.g. an SSH channel stream) in length-prefixed
    /// postcard frames, spawning one reader task and one writer task.
    pub fn spawn<S>(stream: S) -> Self
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (mut sink, mut frames) = Framed::new(stream, LengthDelimitedCodec::new()).split();
        let (out_tx, mut out_rx) = mpsc::channel::<Message>(64);
        let (in_tx, in_rx) = mpsc::channel::<Message>(64);

        // Writer: drain outgoing messages onto the stream
        tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                let bytes = match postcard::to_allocvec(&msg) {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        eprintln!("Failed to encode {msg:?}: {e}");
                        continue;
                    }
                };
                if sink.send(bytes.into()).await.is_err() {
                    break;
                }
            }
        });

        // Reader: decode frames and forward them to `rx`
        tokio::spawn(async move {
            while let Some(Ok(frame)) = frames.next().await {
                match postcard::from_bytes::<Message>(&frame) {
                    Ok(msg) => {
                        if in_tx.send(msg).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        eprintln!("Failed to decode frame: {e}");
                        break;
                    }
                }
            }
        });

        Self {
            tx: out_tx,
            rx: in_rx,
        }
    }
}
