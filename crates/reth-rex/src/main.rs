mod wire;

use exex_proto::{
    ExExNotification as Frame, SubscribeRequest,
    remote_ex_ex_server::{RemoteExEx, RemoteExExServer},
};
use reth::{
    builder::NodeTypes,
    primitives::EthPrimitives,
    providers::{CanonStateNotification, CanonStateSubscriptions, StateProviderFactory},
};
use reth_chain_state::NewCanonicalChain;
use reth_exex::{ExExContext, ExExHead};
use reth_node_api::{ConsensusEngineEvent, FullNodeComponents};
use reth_node_ethereum::EthereumNode;
use reth_tokio_util::EventStream;
use reth_tracing::tracing::{error, info, warn};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, transport::Server};

const FRAME_BUFFER: usize = 256;
const LISTEN: &str = "REX_LISTEN";

type Outgoing = Result<bytes::Bytes, Status>;
type FrameStream = ReceiverStream<Result<Frame, Status>>;

struct RexService {
    canonical: broadcast::Sender<Outgoing>,
    executed: broadcast::Sender<Outgoing>,
}

fn forward(mut frames: broadcast::Receiver<Outgoing>) -> Response<FrameStream> {
    let (tx, rx) = mpsc::channel(1);
    tokio::spawn(async move {
        loop {
            match frames.recv().await {
                Ok(Ok(data)) => {
                    if tx.send(Ok(Frame { data: data.into() })).await.is_err() {
                        info!(target: "reth-rex", "subscriber left");
                        break;
                    }
                }
                Ok(Err(status)) => {
                    warn!(target: "reth-rex", %status, "closing a subscriber's stream");
                    let _ = tx.send(Err(status)).await;
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(missed)) => {
                    warn!(target: "reth-rex", missed, "subscriber lagged, closing its stream");
                    break;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    Response::new(ReceiverStream::new(rx))
}

#[tonic::async_trait]
impl RemoteExEx for RexService {
    type SubscribeStream = FrameStream;
    type SubscribeExecutedStream = FrameStream;

    async fn subscribe(
        &self,
        _request: Request<SubscribeRequest>,
    ) -> Result<Response<FrameStream>, Status> {
        Ok(forward(self.canonical.subscribe()))
    }

    async fn subscribe_executed(
        &self,
        _request: Request<SubscribeRequest>,
    ) -> Result<Response<FrameStream>, Status> {
        Ok(forward(self.executed.subscribe()))
    }
}

async fn send_executed(
    mut events: EventStream<ConsensusEngineEvent<EthPrimitives>>,
    state: impl StateProviderFactory,
    frames: broadcast::Sender<Outgoing>,
) {
    let mut codes = wire::Codes::default();
    while let Some(event) = events.next().await {
        let ConsensusEngineEvent::CanonicalBlockAdded(block, _) = event else {
            continue;
        };
        if frames.receiver_count() == 0 {
            continue;
        }
        let began = Instant::now();
        let number = block.recovered_block().number;
        match wire::frame(
            &NewCanonicalChain::Commit { new: vec![block] }.to_chain_notification(),
            &state,
            &mut codes,
        ) {
            Ok(frame) => {
                info!(
                    target: "reth-rex",
                    block = number,
                    bytes = frame.len(),
                    looked_up = codes.looked_up,
                    micros = began.elapsed().as_micros() as u64,
                    subscribers = frames.receiver_count(),
                    "framed executed"
                );
                let _ = frames.send(Ok(frame.into()));
            }
            Err(error) => {
                error!(target: "reth-rex", block = number, %error, "executed block dropped");
                let _ = frames.send(Err(Status::data_loss(error.to_string())));
            }
        }
    }
}

async fn remote_exex<Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>>(
    mut ctx: ExExContext<Node>,
    frames: broadcast::Sender<Outgoing>,
) -> eyre::Result<()> {
    let mut canon_stream = ctx.provider().canonical_state_stream();
    let mut last_tip = None;
    let mut codes = wire::Codes::default();

    loop {
        tokio::select! {
            Some(notification) = canon_stream.next() => {
                let first = match &notification {
                    CanonStateNotification::Commit { new } => new.first(),
                    CanonStateNotification::Reorg { old, .. } => old.first(),
                };
                let parent = first.parent_num_hash();
                if let CanonStateNotification::Commit { .. } = &notification
                    && let Some(last_tip) = last_tip
                    && last_tip != parent
                {
                    warn!(target: "reth-rex", ?last_tip, ?parent, "gap between notifications");
                }
                last_tip = Some(notification.tip_checked().map_or(parent, |block| block.num_hash()));
                if frames.receiver_count() == 0 {
                    continue;
                }
                let began = Instant::now();
                let tip = notification.tip_checked().map(|block| block.number);
                match wire::frame(&notification, ctx.provider(), &mut codes) {
                    Ok(frame) => {
                        info!(
                            target: "reth-rex",
                            block = ?tip,
                            bytes = frame.len(),
                            looked_up = codes.looked_up,
                            micros = began.elapsed().as_micros() as u64,
                            subscribers = frames.receiver_count(),
                            "framed"
                        );
                        let _ = frames.send(Ok(frame.into()));
                    }
                    Err(error) => {
                        error!(target: "reth-rex", block = ?tip, %error, "notification dropped");
                        let _ = frames.send(Err(Status::data_loss(error.to_string())));
                    }
                }
            }
            notification = futures_util::TryStreamExt::try_next(&mut ctx.notifications) => {
                let Some(notification) = notification? else {
                    break;
                };
                if let Some(chain) = notification.committed_chain() {
                    ctx.send_finished_height(chain.tip().num_hash())?;
                }
            }
        }
    }

    Ok(())
}

fn main() -> eyre::Result<()> {
    let listen: SocketAddr = std::env::var(LISTEN)
        .unwrap_or_else(|_| "[::]:10000".to_string())
        .parse()?;
    reth::cli::Cli::parse_args().run(async move |builder, _| {
        let canonical = broadcast::channel(FRAME_BUFFER).0;
        let executed = broadcast::channel(FRAME_BUFFER).0;

        let server = Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(300)))
            .http2_keepalive_timeout(Some(Duration::from_secs(60)))
            .add_service(RemoteExExServer::new(RexService {
                canonical: canonical.clone(),
                executed: executed.clone(),
            }))
            .serve(listen);

        let handle = builder
            .node(EthereumNode::default())
            .install_exex("reth-rex-ext", async move |mut ctx| {
                ctx.set_notifications_with_head(ExExHead::new(ctx.head));
                ctx.send_finished_height(ctx.head)?;
                Ok(remote_exex(ctx, canonical))
            })
            .launch_with_debug_capabilities()
            .await?;

        handle.node.task_executor.spawn_critical_task(
            "executed block stream",
            send_executed(
                handle.node.add_ons_handle.engine_events.new_listener(),
                handle.node.provider.clone(),
                executed,
            ),
        );

        handle
            .node
            .task_executor
            .spawn_critical_task("gRPC server", async move {
                server.await.expect("failed to start gRPC server")
            });

        handle.wait_for_node_exit().await
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A block that could not be framed ends the stream, so that a reader reconnects instead of missing it.
    #[tokio::test]
    async fn an_unframed_block_ends_the_stream() {
        let frames = broadcast::channel(FRAME_BUFFER).0;
        let mut stream = forward(frames.subscribe()).into_inner();
        frames
            .send(Ok(bytes::Bytes::from_static(b"first")))
            .unwrap();
        frames.send(Err(Status::data_loss("second"))).unwrap();
        frames
            .send(Ok(bytes::Bytes::from_static(b"third")))
            .unwrap();

        assert_eq!(stream.next().await.unwrap().unwrap().data, b"first");
        assert_eq!(
            stream.next().await.unwrap().unwrap_err().code(),
            tonic::Code::DataLoss
        );
        assert!(stream.next().await.is_none());
    }
}
