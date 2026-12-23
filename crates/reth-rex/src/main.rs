mod wire;

use exex_proto::{
    ExExNotification as Frame, SubscribeRequest,
    remote_ex_ex_server::{RemoteExEx, RemoteExExServer},
};
use reth::{
    builder::NodeTypes,
    primitives::EthPrimitives,
    providers::{CanonStateNotification, CanonStateSubscriptions},
};
use reth_exex::{ExExContext, ExExHead};
use reth_node_api::FullNodeComponents;
use reth_node_ethereum::EthereumNode;
use reth_tracing::tracing::{error, info, warn};
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, transport::Server};

const FRAME_BUFFER: usize = 256;
const LISTEN: &str = "REX_LISTEN";

struct RexService {
    frames: broadcast::Sender<bytes::Bytes>,
}

#[tonic::async_trait]
impl RemoteExEx for RexService {
    type SubscribeStream = ReceiverStream<Result<Frame, Status>>;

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
                        if tx.send(Ok(Frame { data: data.into() })).await.is_err() {
                            info!(target: "reth-rex", "subscriber left");
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        warn!(target: "reth-rex", missed, "subscriber lagged, closing its stream");
                        break;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn remote_exex<Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>>(
    mut ctx: ExExContext<Node>,
    frames: broadcast::Sender<bytes::Bytes>,
) -> eyre::Result<()> {
    let mut canon_stream = ctx.provider().canonical_state_stream();
    let mut last_tip = None;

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
                match wire::frame(&notification, ctx.provider()) {
                    Ok(frame) => {
                        info!(
                            target: "reth-rex",
                            block = ?tip,
                            bytes = frame.len(),
                            micros = began.elapsed().as_micros() as u64,
                            subscribers = frames.receiver_count(),
                            "framed"
                        );
                        let _ = frames.send(frame.into());
                    }
                    Err(error) => {
                        error!(target: "reth-rex", block = ?tip, %error, "notification dropped")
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
        let frames = broadcast::channel(FRAME_BUFFER).0;

        let server = Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(300)))
            .http2_keepalive_timeout(Some(Duration::from_secs(60)))
            .add_service(RemoteExExServer::new(RexService {
                frames: frames.clone(),
            }))
            .serve(listen);

        let handle = builder
            .node(EthereumNode::default())
            .install_exex("reth-rex-ext", async move |mut ctx| {
                ctx.set_notifications_with_head(ExExHead::new(ctx.head));
                ctx.send_finished_height(ctx.head)?;
                Ok(remote_exex(ctx, frames))
            })
            .launch_with_debug_capabilities()
            .await?;

        handle
            .node
            .task_executor
            .spawn_critical_task("gRPC server", async move {
                server.await.expect("failed to start gRPC server")
            });

        handle.wait_for_node_exit().await
    })
}
