use exex_proto::{
    ExExNotification as Frame, SubscribeRequest,
    remote_ex_ex_client::RemoteExExClient,
    remote_ex_ex_server::{RemoteExEx, RemoteExExServer},
};
use reth_tracing::tracing::{error, info, warn};
use reth_tracing::{RethTracer, Tracer};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status};

const RECONNECT: Duration = Duration::from_secs(1);

struct Bridge {
    frames: broadcast::Sender<Vec<u8>>,
}

#[tonic::async_trait]
impl RemoteExEx for Bridge {
    type SubscribeStream = ReceiverStream<Result<Frame, Status>>;
    type SubscribeExecutedStream = ReceiverStream<Result<Frame, Status>>;

    async fn subscribe(
        &self,
        _request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let (tx, rx) = mpsc::channel(1);
        let mut frames = self.frames.subscribe();
        tokio::spawn(async move {
            loop {
                match frames.recv().await {
                    Ok(data) => {
                        if tx.send(Ok(Frame { data })).await.is_err() {
                            info!(target: "rex-bridge", "subscriber left");
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        warn!(target: "rex-bridge", missed, "subscriber lagged, closing its stream");
                        break;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn subscribe_executed(
        &self,
        _request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeExecutedStream>, Status> {
        Err(Status::unimplemented("SubscribeExecuted"))
    }
}

async fn follow(upstream: String, frames: broadcast::Sender<Vec<u8>>) {
    loop {
        let connected = async {
            let channel = Endpoint::from_shared(upstream.clone())?
                .http2_keep_alive_interval(Duration::from_secs(300))
                .keep_alive_timeout(Duration::from_secs(60))
                .connect()
                .await?;
            let mut client = RemoteExExClient::new(channel)
                .max_encoding_message_size(usize::MAX)
                .max_decoding_message_size(usize::MAX);
            eyre::Ok(client.subscribe(SubscribeRequest {}).await?.into_inner())
        };
        let mut stream = match connected.await {
            Ok(stream) => stream,
            Err(error) => {
                error!(target: "rex-bridge", %error, "upstream unreachable");
                tokio::time::sleep(RECONNECT).await;
                continue;
            }
        };
        info!(target: "rex-bridge", %upstream, "following upstream");
        loop {
            match stream.message().await {
                Ok(Some(legacy)) => {
                    let began = Instant::now();
                    match rex_bridge::reframe(&legacy.data) {
                        Ok(frame) => {
                            info!(
                                target: "rex-bridge",
                                legacy_bytes = legacy.data.len(),
                                bytes = frame.len(),
                                micros = began.elapsed().as_micros() as u64,
                                subscribers = frames.receiver_count(),
                                "reframed"
                            );
                            let _ = frames.send(frame);
                        }
                        Err(error) => {
                            error!(target: "rex-bridge", %error, bytes = legacy.data.len(), "notification dropped")
                        }
                    }
                }
                Ok(None) => {
                    warn!(target: "rex-bridge", "upstream closed the stream");
                    break;
                }
                Err(error) => {
                    error!(target: "rex-bridge", %error, "upstream stream failed");
                    break;
                }
            }
        }
        tokio::time::sleep(RECONNECT).await;
    }
}

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let _ = RethTracer::new().init()?;
    let mut args = std::env::args().skip(1);
    let upstream = args
        .next()
        .ok_or_else(|| eyre::eyre!("usage: rex-bridge <upstream> <listen>"))?;
    let listen: SocketAddr = args
        .next()
        .ok_or_else(|| eyre::eyre!("usage: rex-bridge <upstream> <listen>"))?
        .parse()?;
    let frames = broadcast::channel(32).0;
    tokio::spawn(follow(upstream, frames.clone()));
    info!(target: "rex-bridge", %listen, "serving");
    Server::builder()
        .http2_keepalive_interval(Some(Duration::from_secs(300)))
        .http2_keepalive_timeout(Some(Duration::from_secs(60)))
        .add_service(RemoteExExServer::new(Bridge { frames }))
        .serve(listen)
        .await?;
    Ok(())
}
