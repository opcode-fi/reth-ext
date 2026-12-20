use rex_cons::NotificationStream;
use rex_wire::Notification;
use std::fs;
use std::path::Path;
use tracing::info;

const ARTIFACTS_DIR: &str = "artifacts";

#[tokio::main]
async fn main() -> eyre::Result<()> {
    tracing_subscriber::fmt::init();

    let artifacts_path = Path::new(ARTIFACTS_DIR);
    fs::create_dir_all(artifacts_path)?;

    let endpoint = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:10000".to_string());

    let mut stream = NotificationStream::new(endpoint);

    loop {
        let notification = stream.next().await;

        let filename = match &notification {
            Notification::Committed { new } => {
                format!("commit_{}_{}.wire", new.first().number, new.tip.number)
            }
            Notification::Reorged { old, new } => format!(
                "reorg_{}_{}_to_{}_{}.wire",
                old.first().number,
                old.tip.number,
                new.first().number,
                new.tip.number
            ),
            Notification::Reverted { old } => {
                format!("revert_{}_{}.wire", old.first().number, old.tip.number)
            }
        };

        let filepath = artifacts_path.join(&filename);
        fs::write(&filepath, notification.encode()?)?;
        info!(file = %filepath.display(), "saved notification");
    }
}
