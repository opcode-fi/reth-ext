use exex_proto::{SubscribeRequest, remote_ex_ex_client::RemoteExExClient};
use rex_wire::Notification;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tonic::transport::Endpoint;
use tracing::{error, info, warn};

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

pub type CanonStateReceiver = mpsc::Receiver<Notification>;

#[derive(Debug, Clone, Copy)]
enum Feed {
    Head,
    Executed,
}

pub fn subscribe(
    endpoint: impl Into<String>,
    handle: &tokio::runtime::Handle,
) -> CanonStateReceiver {
    follow(NotificationStream::new(endpoint), handle)
}

pub fn subscribe_executed(
    endpoint: impl Into<String>,
    handle: &tokio::runtime::Handle,
) -> CanonStateReceiver {
    follow(NotificationStream::executed(endpoint), handle)
}

fn follow(mut stream: NotificationStream, handle: &tokio::runtime::Handle) -> CanonStateReceiver {
    let (tx, rx) = mpsc::channel(64);
    let handle = handle.clone();

    std::thread::Builder::new()
        .name("rex-cons".into())
        .spawn(move || {
            handle.block_on(async move {
                loop {
                    let notification = stream.next().await;
                    if tx.send(notification).await.is_err() {
                        info!(target: "rex-cons", "Subscriber channel closed, shutting down");
                        break;
                    }
                }
            });
        })
        .expect("Failed to spawn rex-cons thread");

    rx
}

pub struct NotificationStream {
    endpoint: String,
    feed: Feed,
    stream: Option<tonic::Streaming<exex_proto::ExExNotification>>,
    backoff: Duration,
}

impl NotificationStream {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self::of(endpoint, Feed::Head)
    }

    pub fn executed(endpoint: impl Into<String>) -> Self {
        Self::of(endpoint, Feed::Executed)
    }

    fn of(endpoint: impl Into<String>, feed: Feed) -> Self {
        Self {
            endpoint: endpoint.into(),
            feed,
            stream: None,
            backoff: INITIAL_BACKOFF,
        }
    }

    pub async fn next(&mut self) -> Notification {
        loop {
            if self.stream.is_none() {
                self.connect().await;
            }

            if let Some(ref mut stream) = self.stream {
                match stream.message().await {
                    Ok(Some(frame)) => match Notification::decode(&frame.data) {
                        Ok(notification) => {
                            self.backoff = INITIAL_BACKOFF;
                            return notification;
                        }
                        Err(error) => {
                            error!(%error, bytes = frame.data.len(), "notification unreadable, skipped");
                            continue;
                        }
                    },
                    Ok(None) => {
                        warn!("Stream closed by server, reconnecting");
                        self.stream = None;
                    }
                    Err(e) => {
                        error!(%e, "Stream error, reconnecting");
                        self.stream = None;
                    }
                }
            }
        }
    }

    async fn connect(&mut self) {
        loop {
            info!(endpoint = %self.endpoint, "Connecting to reth-rex server");

            match self.try_connect().await {
                Ok(stream) => {
                    info!("Connected and subscribed successfully");
                    self.stream = Some(stream);
                    self.backoff = INITIAL_BACKOFF;
                    return;
                }
                Err(e) => {
                    error!(%e, backoff = ?self.backoff, "Connection failed, retrying");
                    sleep(self.backoff).await;
                    self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    async fn try_connect(
        &self,
    ) -> Result<
        tonic::Streaming<exex_proto::ExExNotification>,
        Box<dyn std::error::Error + Send + Sync>,
    > {
        let endpoint = Endpoint::from_shared(self.endpoint.clone())?
            .http2_keep_alive_interval(Duration::from_secs(300))
            .keep_alive_timeout(Duration::from_secs(60));

        let channel = endpoint.connect().await?;
        let mut client = RemoteExExClient::new(channel)
            .max_encoding_message_size(usize::MAX)
            .max_decoding_message_size(usize::MAX);

        let stream = match self.feed {
            Feed::Head => client.subscribe(SubscribeRequest {}).await?,
            Feed::Executed => client.subscribe_executed(SubscribeRequest {}).await?,
        };
        Ok(stream.into_inner())
    }
}
